package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/internal/events"
)

type Consumer struct {
	client *kgo.Client
}

func NewConsumer(bootstrapServers, topic, groupID string) (*Consumer, error) {
	if bootstrapServers == "" || topic == "" || groupID == "" {
		return nil, errors.New("Kafka bootstrap servers, topic, and group ID must not be empty")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(bootstrapServers),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	return &Consumer{client: client}, nil
}

// Run prints each valid task event and keeps polling until ctx is canceled.
// The default consumer auto-commit behavior is intentionally left visible for
// later offset-management exercises.
func (consumer *Consumer) Run(ctx context.Context) error {
	for {
		fetches := consumer.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			slog.Error("Kafka fetch failed", "topic", topic, "partition", partition, "error", err)
		})
		for _, record := range fetches.Records() {
			envelope, err := events.Decode(record.Value)
			if err != nil {
				slog.Error("discarding malformed Kafka event", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "error", err)
				continue
			}
			slog.Info("consumed Kafka event",
				"topic", record.Topic,
				"partition", record.Partition,
				"offset", record.Offset,
				"key", string(record.Key),
				"event_id", envelope.EventID,
				"event_type", envelope.EventType,
				"schema_version", envelope.SchemaVersion,
				"occurred_at", envelope.OccurredAt,
				"payload", envelope.Payload,
			)
		}
	}
}

func (consumer *Consumer) Close() {
	consumer.client.Close()
}
