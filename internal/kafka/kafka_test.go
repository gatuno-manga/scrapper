package kafka

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	segmentiokafka "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol/metadata"
	"github.com/segmentio/kafka-go/protocol/produce"
)

// TestNewProducer_UsesHashBalancer guards against BUG-03: with the previous
// LeastBytes balancer and no message key, events for the same entity
// (e.g. scraping.chapter.pages_extracted and scraping.chapter.completed for
// the same chapterId) could land on different partitions and be observed
// out of order downstream. Hash routes by Message.Key and falls back to
// round-robin when Key is nil, so switching balancers doesn't break callers
// that don't key their messages.
func TestNewProducer_UsesHashBalancer(t *testing.T) {
	p := NewProducer([]string{"localhost:9092"}, 10, 1, false)
	defer p.writer.Close()

	if _, ok := p.writer.Balancer.(*segmentiokafka.Hash); !ok {
		t.Fatalf("expected Balancer to be *kafka.Hash, got %T", p.writer.Balancer)
	}
}

// TestNewProducer_AllowAutoTopicCreationDefaultsToOperatorChoice guards
// against BUG-03's second defect: AllowAutoTopicCreation must reflect what
// the caller configured (production should default to false so a typo'd
// TOPIC_* env var fails loudly instead of silently creating an unconsumed
// topic), not be hardcoded to true.
func TestNewProducer_AllowAutoTopicCreationDefaultsToOperatorChoice(t *testing.T) {
	off := NewProducer([]string{"localhost:9092"}, 10, 1, false)
	defer off.writer.Close()
	if off.writer.AllowAutoTopicCreation {
		t.Fatal("expected AllowAutoTopicCreation=false to be honoured")
	}

	on := NewProducer([]string{"localhost:9092"}, 10, 1, true)
	defer on.writer.Close()
	if !on.writer.AllowAutoTopicCreation {
		t.Fatal("expected AllowAutoTopicCreation=true to be honoured")
	}
}

func TestKeyedMessage_SetsKeyOnlyWhenNonEmpty(t *testing.T) {
	withKey := keyedMessage("scraping.chapter.completed", "chapter-123", []byte(`{}`))
	if string(withKey.Key) != "chapter-123" {
		t.Fatalf("expected key %q, got %q", "chapter-123", withKey.Key)
	}

	withoutKey := keyedMessage("scraping.chapter.completed", "", []byte(`{}`))
	if withoutKey.Key != nil {
		t.Fatalf("expected nil key for unkeyed publish, got %q", withoutKey.Key)
	}
}

func TestProducer_PublishUsesEmptyKey(t *testing.T) {
	// Publish is PublishKeyed with an empty key; verify at the message-
	// building level since PublishKeyed itself requires a live broker.
	msg := keyedMessage("scraping.chapter.completed", "", []byte(`{"a":1}`))
	if msg.Key != nil {
		t.Fatalf("Publish (unkeyed) must not set a partition key, got %q", msg.Key)
	}
	if msg.Topic != "scraping.chapter.completed" {
		t.Fatalf("unexpected topic: %q", msg.Topic)
	}
}

// produceRecorder answers produce requests in place of a broker.
type produceRecorder struct {
	request   *produce.Request
	errorCode int16
}

func (r *produceRecorder) RoundTrip(_ context.Context, _ net.Addr, req segmentiokafka.Request) (segmentiokafka.Response, error) {
	r.request = req.(*produce.Request)
	return &produce.Response{Topics: []produce.ResponseTopic{{
		Partitions: []produce.ResponsePartition{{ErrorCode: r.errorCode}},
	}}}, nil
}

// A NestJS client only reads the replies of the partition it was assigned, so
// a reply routed by the balancer would never reach it.
func TestProducer_PublishToPartitionUsesTheExactPartition(t *testing.T) {
	broker := &produceRecorder{}
	p := NewProducer([]string{"localhost:9092"}, 10, 1, false)
	defer p.Close()
	p.client.Transport = broker

	err := p.PublishToPartition(context.Background(), "scraping.test.reply", 7, map[string][]byte{"id": []byte("abc")}, []byte(`{"a":1}`))
	if err != nil {
		t.Fatalf("PublishToPartition: %v", err)
	}

	topic := broker.request.Topics[0]
	if topic.Topic != "scraping.test.reply" || topic.Partitions[0].Partition != 7 {
		t.Fatalf("published to %s/%d, want scraping.test.reply/7", topic.Topic, topic.Partitions[0].Partition)
	}
	record, err := topic.Partitions[0].RecordSet.Records.ReadRecord()
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	value, err := segmentiokafka.ReadAll(record.Value)
	if err != nil || string(value) != `{"a":1}` {
		t.Errorf("value = %q (%v)", value, err)
	}
	if len(record.Headers) != 1 || record.Headers[0].Key != "id" || string(record.Headers[0].Value) != "abc" {
		t.Errorf("headers = %v", record.Headers)
	}
}

// The broker reports a rejected record in the response, not as a request error.
func TestProducer_PublishToPartitionReturnsTheBrokerError(t *testing.T) {
	p := NewProducer([]string{"localhost:9092"}, 10, 1, false)
	defer p.Close()
	p.client.Transport = &produceRecorder{errorCode: int16(segmentiokafka.MessageSizeTooLarge)}

	if err := p.PublishToPartition(context.Background(), "scraping.test.reply", 0, nil, nil); err == nil {
		t.Fatal("expected the error of the broker, got nil")
	}
}

func TestNewMessage_ExposesHeaders(t *testing.T) {
	msg := newMessage(segmentiokafka.Message{Headers: []segmentiokafka.Header{{Key: "id", Value: []byte("abc")}}})

	if string(msg.Headers["id"]) != "abc" {
		t.Fatalf("headers = %v", msg.Headers)
	}
}

// instantBroker acknowledges every produce request without delay.
type instantBroker struct{}

func (instantBroker) RoundTrip(_ context.Context, _ net.Addr, req segmentiokafka.Request) (segmentiokafka.Response, error) {
	switch r := req.(type) {
	case *metadata.Request:
		return &metadata.Response{Topics: []metadata.ResponseTopic{{
			Name:       r.TopicNames[0],
			Partitions: []metadata.ResponsePartition{{PartitionIndex: 0}},
		}}}, nil
	case *produce.Request:
		return &produce.Response{Topics: []produce.ResponseTopic{{
			Topic:      r.Topics[0].Topic,
			Partitions: []produce.ResponsePartition{{Partition: r.Topics[0].Partitions[0].Partition}},
		}}}, nil
	default:
		return nil, fmt.Errorf("unexpected request %T", req)
	}
}

// Handlers publish one message per image and wait for each one, so any time the
// writer spends waiting for a batch to fill is paid once per image.
func TestProducer_SequentialPublishesDoNotWaitForABatchToFill(t *testing.T) {
	p := NewProducer([]string{"localhost:9092"}, 10, 1, false)
	defer p.Close()
	p.writer.Transport = instantBroker{}

	const publishes = 5
	start := time.Now()
	for i := 0; i < publishes; i++ {
		if err := p.Publish(context.Background(), "scraping.test", i); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	elapsed := time.Since(start)
	t.Logf("%d sequential publishes took %s", publishes, elapsed)
	if elapsed > time.Second {
		t.Errorf("%d sequential publishes took %s, want under 1s", publishes, elapsed)
	}
}

// Offsets are committed by position, so a lost one would skip messages.
func TestNewMessage_ExposesThePosition(t *testing.T) {
	msg := newMessage(segmentiokafka.Message{Partition: 2, Offset: 7})

	if msg.Partition != 2 || msg.Offset != 7 {
		t.Fatalf("position = %d/%d, want 2/7", msg.Partition, msg.Offset)
	}
}
