package main

import (
	"context"
	"encoding/json"
	"strconv"

	"github.com/gatuno/scraper/internal/kafka"
	"github.com/gatuno/scraper/internal/metrics"
	"github.com/gatuno/scraper/internal/obs"
)

// Headers of the request-reply protocol of the NestJS Kafka client
// (KafkaHeaders in @nestjs/microservices).
const (
	headerCorrelationID  = "kafka_correlationId"
	headerReplyTopic     = "kafka_replyTopic"
	headerReplyPartition = "kafka_replyPartition"
	headerNestErr        = "kafka_nest-err"
	headerNestIsDisposed = "kafka_nest-is-disposed"
)

// replyToTest answers a test request on the topic and partition named in its
// headers. A message without them did not ask for a reply.
func replyToTest(ctx context.Context, producer kafka.Publisher, msg kafka.Message, result interface{}, testErr error) {
	correlationID := msg.Headers[headerCorrelationID]
	topic := string(msg.Headers[headerReplyTopic])
	if len(correlationID) == 0 || topic == "" {
		return
	}
	partition, err := strconv.Atoi(string(msg.Headers[headerReplyPartition]))
	if err != nil {
		obs.From(ctx).Error("invalid reply partition in test message", "error", err)
		return
	}

	headers := map[string][]byte{
		headerCorrelationID: correlationID,
		// The client only completes its observable on a disposed reply, and
		// checks that the header is present, not its value.
		headerNestIsDisposed: {0},
	}
	value, err := json.Marshal(result)
	if testErr == nil {
		// A script can return what JSON cannot represent, such as NaN.
		testErr = err
	}
	if testErr != nil {
		headers[headerNestErr] = []byte(testErr.Error())
		value = nil
	}

	if err := producer.PublishToPartition(ctx, topic, partition, headers, value); err != nil {
		metrics.KafkaPublishFailuresTotal.WithLabelValues(topic).Inc()
		obs.From(ctx).Error("failed to publish", "topic", topic, "error", err)
	}
}
