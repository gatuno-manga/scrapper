package main

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/gatuno/scraper/internal/kafka"
	"github.com/gatuno/scraper/internal/models"
)

func TestHandleTestRequests_Reply(t *testing.T) {
	replyHeaders := map[string][]byte{
		"kafka_correlationId":  []byte("id-1"),
		"kafka_replyTopic":     []byte("scraping.test.reply"),
		"kafka_replyPartition": []byte("3"),
	}
	const request = `{"targetUrl":"https://example.com","script":"1"}`
	tests := []struct {
		name      string
		payload   string
		headers   map[string][]byte
		result    interface{}
		err       error
		wantReply bool
		wantErr   bool
		wantValue string
	}{
		{"result", request, replyHeaders, map[string]interface{}{"title": "x"}, nil, true, false, `{"title":"x"}`},
		{"script error", request, replyHeaders, nil, errors.New("script failed"), true, true, ""},
		{"result that JSON cannot represent", request, replyHeaders, math.NaN(), nil, true, true, ""},
		{"malformed request", `{`, replyHeaders, nil, nil, true, true, ""},
		{"no reply headers", request, nil, "x", nil, false, false, ""},
		{"malformed without reply headers", `{`, nil, nil, nil, false, false, ""},
		{"invalid partition", request, map[string][]byte{
			"kafka_correlationId": []byte("id-1"),
			"kafka_replyTopic":    []byte("scraping.test.reply"),
		}, "x", nil, false, false, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			consumer := &fakeConsumer{messages: []kafka.Message{{Value: []byte(tt.payload), Headers: tt.headers}}, cancel: cancel}
			producer := &fakePublisher{}

			handleTestRequests(ctx, consumer, producer, func(context.Context, models.ScrapingTestRequest) (interface{}, error) {
				return tt.result, tt.err
			})

			if consumer.committed != 1 {
				t.Errorf("commits = %d, want 1", consumer.committed)
			}
			if !tt.wantReply {
				if len(producer.events) != 0 {
					t.Fatalf("published %+v, want nothing", producer.events)
				}
				return
			}
			if len(producer.events) != 1 {
				t.Fatalf("published %d messages, want 1", len(producer.events))
			}
			reply := producer.events[0]
			if reply.topic != "scraping.test.reply" || reply.partition != 3 {
				t.Errorf("replied to %s/%d, want scraping.test.reply/3", reply.topic, reply.partition)
			}
			if got := string(reply.headers["kafka_correlationId"]); got != "id-1" {
				t.Errorf("correlation id = %q, want it unchanged", got)
			}
			// The API waits for the observable to complete.
			if _, ok := reply.headers["kafka_nest-is-disposed"]; !ok {
				t.Error("reply is not marked as disposed")
			}
			errText, isErr := reply.headers["kafka_nest-err"]
			if isErr != tt.wantErr {
				t.Errorf("error header present = %v, want %v", isErr, tt.wantErr)
			}
			if tt.err != nil && string(errText) != tt.err.Error() {
				t.Errorf("error header = %q, want %q", errText, tt.err)
			}
			if string(reply.value) != tt.wantValue {
				t.Errorf("value = %q, want %q", reply.value, tt.wantValue)
			}
		})
	}
}
