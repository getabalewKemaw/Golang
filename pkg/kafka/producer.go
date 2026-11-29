package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/internal/events"
	"task-manager/pkg/telemetry"
)

type Producer struct {
	client    *kgo.Client
	topic     string
	closeOnce sync.Once
}

// ProducerSettings contains the producer controls used by the Level 2 lab.
// Retries below zero leaves franz-go's default (effectively unlimited retries).
type ProducerSettings struct {
	Acks        string
	Idempotent  bool
	Retries     int
	Linger      time.Duration
	BatchBytes  int32
	Compression string
	DeliveryTTL time.Duration
}

func DefaultProducerSettings() ProducerSettings {
	return ProducerSettings{
		Acks:        "all",
		Idempotent:  true,
		Retries:     -1,
		Linger:      10 * time.Millisecond,
		BatchBytes:  1_000_012,
		Compression: "snappy",
	}
}

func NewProducer(bootstrapServers, topic string) (*Producer, error) {
	return NewProducerWithSettings(bootstrapServers, topic, DefaultProducerSettings())
}

func NewProducerWithSettings(bootstrapServers, topic string, settings ProducerSettings, hooks ...kgo.Hook) (*Producer, error) {
	if bootstrapServers == "" {
		return nil, errors.New("Kafka bootstrap servers must not be empty")
	}
	if topic == "" {
		return nil, errors.New("Kafka topic must not be empty")
	}
	if settings.Retries < -1 {
		return nil, errors.New("producer retries must be -1 (client default) or greater")
	}
	if settings.Linger < 0 || settings.DeliveryTTL < 0 {
		return nil, errors.New("producer linger and delivery timeout must not be negative")
	}
	if settings.BatchBytes < 512 || settings.BatchBytes > 1<<30 {
		return nil, errors.New("producer batch bytes must be between 512 and 1073741824")
	}

	var acknowledgements kgo.Acks
	switch settings.Acks {
	case "0":
		acknowledgements = kgo.NoAck()
	case "1":
		acknowledgements = kgo.LeaderAck()
	case "all":
		acknowledgements = kgo.AllISRAcks()
	default:
		return nil, fmt.Errorf("unsupported producer acks %q; choose 0, 1, or all", settings.Acks)
	}
	if settings.Idempotent && settings.Acks != "all" {
		return nil, errors.New("idempotent production requires acks=all")
	}

	compression, err := producerCompression(settings.Compression)
	if err != nil {
		return nil, err
	}

	options := []kgo.Opt{
		kgo.SeedBrokers(bootstrapServers),
		kgo.RequiredAcks(acknowledgements),
		kgo.ProducerLinger(settings.Linger),
		kgo.ProducerBatchMaxBytes(settings.BatchBytes),
		kgo.ProducerBatchCompression(compression),
	}
	if !settings.Idempotent {
		options = append(options, kgo.DisableIdempotentWrite())
	}
	if settings.Retries >= 0 {
		options = append(options, kgo.RecordRetries(settings.Retries))
	}
	if settings.DeliveryTTL > 0 {
		options = append(options, kgo.RecordDeliveryTimeout(settings.DeliveryTTL))
	}
	if len(hooks) > 0 {
		options = append(options, kgo.WithHooks(hooks...))
	}

	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Producer{client: client, topic: topic}, nil
}

func producerCompression(name string) (kgo.CompressionCodec, error) {
	switch name {
	case "none":
		return kgo.NoCompression(), nil
	case "snappy":
		return kgo.SnappyCompression(), nil
	case "gzip":
		return kgo.GzipCompression(), nil
	case "lz4":
		return kgo.Lz4Compression(), nil
	case "zstd":
		return kgo.ZstdCompression(), nil
	default:
		return kgo.CompressionCodec{}, fmt.Errorf("unsupported compression %q; choose none, snappy, gzip, lz4, or zstd", name)
	}
}

// ProduceAsync queues one record without waiting for its broker response.
func (producer *Producer) ProduceAsync(ctx context.Context, record *kgo.Record, promise func(*kgo.Record, error)) {
	if record.Topic == "" {
		record.Topic = producer.topic
	}
	producer.client.Produce(ctx, record, promise)
}

// Flush waits until records queued through ProduceAsync have completed.
func (producer *Producer) Flush(ctx context.Context) error {
	return producer.client.Flush(ctx)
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
	start := time.Now()
	err = producer.client.ProduceSync(ctx, record).FirstErr()
	duration := time.Since(start).Seconds()
	telemetry.KafkaProducerLatencySeconds.WithLabelValues(producer.topic).Observe(duration)
	if err != nil {
		telemetry.KafkaProducerMessagesTotal.WithLabelValues(producer.topic, "error").Inc()
		return fmt.Errorf("publish %s event %s: %w", envelope.EventType, envelope.EventID, err)
	}
	telemetry.KafkaProducerMessagesTotal.WithLabelValues(producer.topic, "success").Inc()
	return nil
}

// PublishRecord synchronously publishes a complete record, preserving its topic,
// key, value, and headers from the outbox row.
func (producer *Producer) PublishRecord(ctx context.Context, record *kgo.Record) error {
	if record == nil || record.Topic == "" {
		return errors.New("Kafka record and topic must not be empty")
	}
	start := time.Now()
	err := producer.client.ProduceSync(ctx, record).FirstErr()
	duration := time.Since(start).Seconds()
	telemetry.KafkaProducerLatencySeconds.WithLabelValues(record.Topic).Observe(duration)
	if err != nil {
		telemetry.KafkaProducerMessagesTotal.WithLabelValues(record.Topic, "error").Inc()
		return fmt.Errorf("publish outbox event to %s: %w", record.Topic, err)
	}
	telemetry.KafkaProducerMessagesTotal.WithLabelValues(record.Topic, "success").Inc()
	return nil
}

func (producer *Producer) Close() {
	producer.closeOnce.Do(producer.client.Close)
}
