package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/internal/events"
)

type Producer struct {
	client *kgo.Client
	topic  string
}

func NewProducer(bootstrapServers, topic string) (*Producer, error) {
	if bootstrapServers == "" {
		return nil, errors.New("Kafka bootstrap servers must not be empty")
	}
	if topic == "" {
		return nil, errors.New("Kafka topic must not be empty")
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(bootstrapServers))
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Producer{client: client, topic: topic}, nil
}

func (producer *Producer) PublishTaskCreated(ctx context.Context, envelope events.Envelope, taskID int64) error {
	value, err := events.Marshal(envelope)
	if err != nil {
		return err
	}
	record := &kgo.Record{
		Topic: producer.topic,
		Key:   []byte(fmt.Sprintf("%d", taskID)),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "content-type", Value: []byte("application/json")},
			{Key: "event-type", Value: []byte(envelope.EventType)},
			{Key: "schema-version", Value: []byte(fmt.Sprintf("%d", envelope.SchemaVersion))},
		},
	}
	if err := producer.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish %s event %s: %w", envelope.EventType, envelope.EventID, err)
	}
	return nil
}

func (producer *Producer) Close() {
	producer.client.Close()
}
