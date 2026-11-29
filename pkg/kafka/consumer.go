package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/internal/events"
)

type Consumer struct {
	client          *kgo.Client
	instanceID      string
	processingDelay time.Duration
}

type ConsumerSettings struct {
	BootstrapServers string
	Topic            string
	GroupID          string
	InstanceID       string
	ProcessingDelay  time.Duration
}

func NewConsumer(bootstrapServers, topic, groupID string) (*Consumer, error) {
	return NewConsumerWithSettings(ConsumerSettings{
		BootstrapServers: bootstrapServers,
		Topic:            topic,
		GroupID:          groupID,
		InstanceID:       "task-event-worker",
	})
}

func NewConsumerWithSettings(settings ConsumerSettings) (*Consumer, error) {
	if settings.BootstrapServers == "" || settings.Topic == "" || settings.GroupID == "" || settings.InstanceID == "" {
		return nil, errors.New("Kafka bootstrap servers, topic, group ID, and instance ID must not be empty")
	}
	if settings.ProcessingDelay < 0 {
		return nil, errors.New("consumer processing delay must not be negative")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(settings.BootstrapServers),
		kgo.ClientID(settings.InstanceID),
		kgo.ConsumerGroup(settings.GroupID),
		kgo.ConsumeTopics(settings.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			slog.Info("Kafka partitions assigned", "instance_id", settings.InstanceID, "group_id", settings.GroupID, "partitions", assigned)
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			slog.Info("Kafka partitions revoked", "instance_id", settings.InstanceID, "group_id", settings.GroupID, "partitions", revoked)
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	return &Consumer{client: client, instanceID: settings.InstanceID, processingDelay: settings.ProcessingDelay}, nil
}

// Run polls, handles, and commits each valid event before polling again.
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
				return fmt.Errorf("decode Kafka event at %s[%d] offset %d: %w", record.Topic, record.Partition, record.Offset, err)
			}
			slog.Info("handling Kafka event",
				"topic", record.Topic,
				"partition", record.Partition,
				"offset", record.Offset,
				"instance_id", consumer.instanceID,
			)
			if consumer.processingDelay > 0 {
				timer := time.NewTimer(consumer.processingDelay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil
				case <-timer.C:
				}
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
			commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = consumer.client.CommitRecords(commitCtx, record)
			cancel()
			if err != nil {
				return fmt.Errorf("commit Kafka event at %s[%d] offset %d: %w", record.Topic, record.Partition, record.Offset, err)
			}
			slog.Info("Kafka event offset committed", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
		}
	}
}

func (consumer *Consumer) Close() {
	consumer.client.Close()
}
