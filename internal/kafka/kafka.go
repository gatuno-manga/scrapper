package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// Publisher is the interface for publishing messages to Kafka.
// Using this interface instead of *Producer makes handlers testable via mocks.
type Publisher interface {
	Publish(ctx context.Context, topic string, message interface{}) error
	// PublishKeyed publishes with an explicit partition key so that
	// entity-scoped events (e.g. all events for one chapterId) land on the
	// same partition and are read back in publish order.
	PublishKeyed(ctx context.Context, topic, key string, message interface{}) error
	// PublishToPartition publishes an already encoded value to one exact
	// partition, for replies that only the consumer of that partition awaits.
	PublishToPartition(ctx context.Context, topic string, partition int, headers map[string][]byte, value []byte) error
	Close() error
}

// MessageConsumer is the interface for consuming messages from Kafka.
// Fetch and Commit are separate to enable at-least-once delivery semantics:
// the offset is only committed after the message has been fully processed.
type MessageConsumer interface {
	Fetch(ctx context.Context) (Message, error)
	Commit(ctx context.Context, msg Message) error
	Close() error
}

// Message wraps a kafka-go message, exposing only the fields needed by handlers.
// This avoids leaking the segmentio/kafka-go type into the application layer.
type Message struct {
	raw       kafka.Message
	Topic     string
	Partition int
	Offset    int64
	Value     []byte
	Headers   map[string][]byte
}

// --- Producer ---

// kafka-go holds a partial batch for 1s by default. Handlers publish one
// message at a time and wait for it, so that delay would be paid per image.
const writerBatchTimeout = 10 * time.Millisecond

type Producer struct {
	writer *kafka.Writer
	client *kafka.Client
}

func NewProducer(brokers []string, writeTimeout int, acks int, allowAutoTopicCreation bool) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr: kafka.TCP(brokers...),
			// Hash routes by Message.Key when present and falls back to
			// round-robin when Key is nil, so unkeyed callers are unaffected.
			Balancer:               &kafka.Hash{},
			BatchTimeout:           writerBatchTimeout,
			WriteTimeout:           time.Duration(writeTimeout) * time.Second,
			RequiredAcks:           kafka.RequiredAcks(acks),
			AllowAutoTopicCreation: allowAutoTopicCreation,
		},
		client: &kafka.Client{
			Addr:    kafka.TCP(brokers...),
			Timeout: time.Duration(writeTimeout) * time.Second,
		},
	}
}

func (p *Producer) Publish(ctx context.Context, topic string, message interface{}) error {
	return p.PublishKeyed(ctx, topic, "", message)
}

// PublishKeyed publishes a message with an explicit partition key. Messages
// sharing a key land on the same partition, which preserves their relative
// order for downstream consumers. An empty key falls back to the writer's
// default (round-robin) partitioning.
func (p *Producer) PublishKeyed(ctx context.Context, topic, key string, message interface{}) error {
	payload, err := json.Marshal(message)
	if err != nil {
		return err
	}

	return p.writer.WriteMessages(ctx, keyedMessage(topic, key, payload))
}

// keyedMessage builds the outgoing kafka.Message, leaving Key nil for an
// empty key so unkeyed publishes keep the writer's default round-robin
// partitioning instead of hashing an empty string.
func keyedMessage(topic, key string, payload []byte) kafka.Message {
	msg := kafka.Message{
		Topic: topic,
		Value: payload,
	}
	if key != "" {
		msg.Key = []byte(key)
	}
	return msg
}

// PublishToPartition goes through the client because the writer always lets
// its balancer choose the partition: kafka-go forbids setting
// Message.Partition on a write.
func (p *Producer) PublishToPartition(ctx context.Context, topic string, partition int, headers map[string][]byte, value []byte) error {
	record := kafka.Record{Value: kafka.NewBytes(value)}
	for key, headerValue := range headers {
		record.Headers = append(record.Headers, kafka.Header{Key: key, Value: headerValue})
	}

	res, err := p.client.Produce(ctx, &kafka.ProduceRequest{
		Topic:        topic,
		Partition:    partition,
		RequiredAcks: p.writer.RequiredAcks,
		Records:      kafka.NewRecordReader(record),
	})
	if err != nil {
		return err
	}
	// With acks=0 the broker sends no response.
	if res == nil {
		return nil
	}
	return res.Error
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

// Ping verifies at least one of the given brokers is reachable, by dialing
// it directly. Used by the /readyz endpoint (OBS-06) to detect a scraper
// that has lost Kafka connectivity without waiting for a publish to fail.
func Ping(ctx context.Context, brokers []string) error {
	if len(brokers) == 0 {
		return fmt.Errorf("no kafka brokers configured")
	}
	conn, err := kafka.DialContext(ctx, "tcp", brokers[0])
	if err != nil {
		return err
	}
	return conn.Close()
}

// --- Consumer ---

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers []string, groupID, topic string, readTimeout int) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     brokers,
			GroupID:     groupID,
			Topic:       topic,
			MaxWait:     time.Duration(readTimeout) * time.Second,
		}),
	}
}

// Fetch reads the next available message WITHOUT committing its offset.
// You MUST call Commit() after the message has been successfully processed
// to avoid reprocessing it on restart (at-least-once guarantee).
func (c *Consumer) Fetch(ctx context.Context) (Message, error) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return Message{}, err
	}
	return newMessage(msg), nil
}

func newMessage(msg kafka.Message) Message {
	headers := make(map[string][]byte, len(msg.Headers))
	for _, header := range msg.Headers {
		headers[header.Key] = header.Value
	}
	return Message{raw: msg, Topic: msg.Topic, Partition: msg.Partition, Offset: msg.Offset, Value: msg.Value, Headers: headers}
}

// Commit acknowledges that a message has been processed by committing its
// offset back to Kafka. Call this only after successful processing.
// Kafka keeps one offset per partition, so it also acknowledges every earlier
// message of the same partition.
func (c *Consumer) Commit(ctx context.Context, msg Message) error {
	return c.reader.CommitMessages(ctx, msg.raw)
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
