package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/internal/events"
	"task-manager/pkg/telemetry"
)

type Consumer struct {
	client             *kgo.Client
	instanceID         string
	processingDelay    time.Duration
	handleEvent        EventHandler
	afterCommit        func(context.Context, events.Envelope) error
	commitBeforeHandle bool
	retrySettings      *RetrySettings
	concurrency        int
	queueCapacity      int
}

// EventHandler performs the application work for a decoded record. Raw bytes
// are provided so the handler can store the exact consumed event payload.
type EventHandler func(context.Context, events.Envelope, *kgo.Record, int) error

type ConsumerSettings struct {
	BootstrapServers   string
	Topic              string
	GroupID            string
	InstanceID         string
	ProcessingDelay    time.Duration
	HandleEvent        EventHandler
	AfterCommit        func(context.Context, events.Envelope) error
	CommitBeforeHandle bool
	RetrySettings      *RetrySettings
	Concurrency        int
	QueueCapacity      int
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
	if settings.RetrySettings != nil {
		if settings.RetrySettings.RetryTopic == "" || settings.RetrySettings.DLTTopic == "" || settings.RetrySettings.RetryTopic == settings.Topic || settings.RetrySettings.DLTTopic == settings.Topic || settings.RetrySettings.RetryTopic == settings.RetrySettings.DLTTopic {
			return nil, errors.New("retry and DLT topics must be non-empty and distinct from each other and the source topic")
		}
		if settings.RetrySettings.MaxRetries < 0 || settings.RetrySettings.BaseDelay < 0 || settings.RetrySettings.MaxDelay < settings.RetrySettings.BaseDelay {
			return nil, errors.New("retry limits and delays are invalid")
		}
		if settings.CommitBeforeHandle {
			return nil, errors.New("commit-before-handle cannot be combined with retry routing")
		}
	}

	consumeTopics := []string{settings.Topic}
	if settings.RetrySettings != nil {
		consumeTopics = append(consumeTopics, settings.RetrySettings.RetryTopic)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(settings.BootstrapServers),
		kgo.ClientID(settings.InstanceID),
		kgo.ConsumerGroup(settings.GroupID),
		kgo.ConsumeTopics(consumeTopics...),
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
	concurrency := settings.Concurrency
	if concurrency <= 0 {
		concurrency = 1
	}
	queueCapacity := settings.QueueCapacity
	if queueCapacity <= 0 {
		queueCapacity = 100
	}

	return &Consumer{
		client:             client,
		instanceID:         settings.InstanceID,
		processingDelay:    settings.ProcessingDelay,
		handleEvent:        settings.HandleEvent,
		afterCommit:        settings.AfterCommit,
		commitBeforeHandle: settings.CommitBeforeHandle,
		retrySettings:      settings.RetrySettings,
		concurrency:        concurrency,
		queueCapacity:      queueCapacity,
	}, nil
}

// Run polls, handles, and commits events. Uses concurrent worker pool if Concurrency > 1.
func (consumer *Consumer) Run(ctx context.Context) error {
	if consumer.concurrency <= 1 {
		return consumer.runSequential(ctx)
	}
	return consumer.runConcurrent(ctx)
}

func (consumer *Consumer) runSequential(ctx context.Context) error {
	for {
		fetches := consumer.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			slog.Error("Kafka fetch failed", "topic", topic, "partition", partition, "error", err)
		})
		for _, record := range fetches.Records() {
			if err := consumer.processRecord(ctx, record); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
	}
}

// runConcurrent uses a bounded channel to distribute records to a worker pool while applying backpressure.
func (consumer *Consumer) runConcurrent(ctx context.Context) error {
	jobs := make(chan *kgo.Record, consumer.queueCapacity)
	errChan := make(chan error, consumer.concurrency)
	var wg sync.WaitGroup

	for workerID := 1; workerID <= consumer.concurrency; workerID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case record, ok := <-jobs:
					if !ok {
						return
					}
					start := time.Now()
					if err := consumer.processRecord(ctx, record); err != nil {
						if ctx.Err() == nil {
							select {
							case errChan <- err:
							default:
							}
						}
						return
					}
					slog.Debug("concurrent worker processed record",
						"worker_id", id,
						"topic", record.Topic,
						"partition", record.Partition,
						"offset", record.Offset,
						"duration_ms", time.Since(start).Milliseconds(),
					)
				}
			}
		}(workerID)
	}

	defer func() {
		close(jobs)
		wg.Wait()
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-errChan:
			return err
		default:
		}

		fetches := consumer.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			slog.Error("Kafka fetch failed", "topic", topic, "partition", partition, "error", err)
		})

		for _, record := range fetches.Records() {
			// Backpressure: blocks when jobs queue is full, halting PollFetches!
			select {
			case <-ctx.Done():
				return nil
			case err := <-errChan:
				return err
			case jobs <- record:
			}
		}
	}
}

func (consumer *Consumer) processRecord(ctx context.Context, record *kgo.Record) error {
	envelope, err := events.Decode(record.Value)
	if err != nil {
		if consumer.retrySettings != nil {
			failure := fmt.Errorf("decode event envelope: %w", err)
			if routeErr := consumer.routeFailure(ctx, record, events.Envelope{
				EventID:   headerValue(record, "event-id"),
				EventType: headerValue(record, "event-type"),
			}, failure); routeErr != nil {
				return routeErr
			}
			return consumer.commitRecord(ctx, record, events.Envelope{})
		}
		return fmt.Errorf("decode Kafka event at %s[%d] offset %d: %w", record.Topic, record.Partition, record.Offset, err)
	}
	if record.Topic == consumer.retryTopic() {
		if err := waitForRetry(ctx, record); err != nil {
			return fmt.Errorf("read retry schedule for event %q: %w", envelope.EventID, err)
		}
	}
	attempt, err := recordAttempt(record)
	if err != nil {
		return fmt.Errorf("read retry attempt for event %q: %w", envelope.EventID, err)
	}
	if consumer.commitBeforeHandle {
		if err := consumer.commitRecord(ctx, record, envelope); err != nil {
			return err
		}
	}
	slog.Info("handling Kafka event", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "instance_id", consumer.instanceID, "event_id", envelope.EventID)
	if consumer.processingDelay > 0 {
		timer := time.NewTimer(consumer.processingDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	if consumer.handleEvent != nil {
		start := time.Now()
		if err := consumer.handleEvent(ctx, envelope, record, attempt); err != nil {
			telemetry.KafkaConsumerDurationSeconds.WithLabelValues(record.Topic).Observe(time.Since(start).Seconds())
			if consumer.retrySettings == nil {
				telemetry.KafkaConsumerMessagesTotal.WithLabelValues(record.Topic, "error").Inc()
				return fmt.Errorf("handle Kafka event %q: %w", envelope.EventID, err)
			}
			telemetry.KafkaConsumerMessagesTotal.WithLabelValues(record.Topic, "retry").Inc()
			if routeErr := consumer.routeFailure(ctx, record, envelope, err); routeErr != nil {
				return routeErr
			}
			return consumer.commitRecord(ctx, record, envelope)
		}
		telemetry.KafkaConsumerDurationSeconds.WithLabelValues(record.Topic).Observe(time.Since(start).Seconds())
		telemetry.KafkaConsumerMessagesTotal.WithLabelValues(record.Topic, "success").Inc()
	}
	slog.Info("consumed Kafka event", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "key", string(record.Key), "event_id", envelope.EventID, "event_type", envelope.EventType)
	if !consumer.commitBeforeHandle {
		return consumer.commitRecord(ctx, record, envelope)
	}
	return nil
}

func (consumer *Consumer) commitRecord(ctx context.Context, record *kgo.Record, envelope events.Envelope) error {
	commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := consumer.client.CommitRecords(commitCtx, record); err != nil {
		return fmt.Errorf("commit Kafka event at %s[%d] offset %d: %w", record.Topic, record.Partition, record.Offset, err)
	}
	slog.Info("Kafka event offset committed", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
	if consumer.afterCommit != nil {
		if err := consumer.afterCommit(ctx, envelope); err != nil {
			return fmt.Errorf("after-commit hook for Kafka event %q: %w", envelope.EventID, err)
		}
	}
	return nil
}

func (consumer *Consumer) routeFailure(ctx context.Context, record *kgo.Record, envelope events.Envelope, processingErr error) error {
	settings := consumer.retrySettings
	attempt, err := recordAttempt(record)
	if err != nil {
		return fmt.Errorf("read retry attempt for event %q: %w", envelope.EventID, err)
	}
	if IsRetryable(processingErr) && attempt < settings.MaxRetries {
		delay := retryDelay(settings, attempt)
		retryRecord := copyRecord(record, settings.RetryTopic)
		setHeader(&retryRecord.Headers, RetryAttemptHeader, strconv.Itoa(attempt+1))
		setHeader(&retryRecord.Headers, RetryAfterHeader, strconv.FormatInt(time.Now().Add(delay).UnixMilli(), 10))
		ensureSourceHeaders(retryRecord, record)
		if err := consumer.publishFailure(ctx, retryRecord); err != nil {
			return fmt.Errorf("publish retry for event %q: %w", envelope.EventID, err)
		}
		slog.Warn("Kafka event scheduled for retry", "event_id", envelope.EventID, "attempt", attempt+1, "delay", delay, "retry_topic", settings.RetryTopic)
		return nil
	}
	if err := consumer.publishDeadLetter(ctx, record, envelope, processingErr, attempt+1); err != nil {
		return fmt.Errorf("publish event %q to dead-letter topic: %w", envelope.EventID, err)
	}
	telemetry.KafkaDLTMessagesTotal.WithLabelValues(settings.DLTTopic, "processing_failure").Inc()
	slog.Error("Kafka event sent to dead-letter topic", "event_id", envelope.EventID, "attempts", attempt+1, "dlt_topic", settings.DLTTopic, "error", processingErr)
	return nil
}

func (consumer *Consumer) publishFailure(ctx context.Context, record *kgo.Record) error {
	produceCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return consumer.client.ProduceSync(produceCtx, record).FirstErr()
}

func (consumer *Consumer) publishDeadLetter(ctx context.Context, source *kgo.Record, envelope events.Envelope, processingErr error, attempts int) error {
	topic, partition, offset := sourceLocation(source)
	failure := FailureEnvelope{
		SourceTopic:     topic,
		SourcePartition: partition,
		SourceOffset:    offset,
		EventID:         envelope.EventID,
		EventType:       envelope.EventType,
		Attempts:        attempts,
		Error:           processingErr.Error(),
		FailedAt:        time.Now().UTC(),
		OriginalKey:     source.Key,
		OriginalHeaders: source.Headers,
		OriginalValue:   append([]byte(nil), source.Value...),
	}
	value, err := json.Marshal(failure)
	if err != nil {
		return fmt.Errorf("encode failure envelope: %w", err)
	}
	record := &kgo.Record{
		Topic: consumer.retrySettings.DLTTopic,
		Key:   append([]byte(nil), source.Key...),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "content-type", Value: []byte("application/json")},
			{Key: "failure-type", Value: []byte("kafka.dead-letter")},
		},
	}
	return consumer.publishFailure(ctx, record)
}

func (consumer *Consumer) retryTopic() string {
	if consumer.retrySettings == nil {
		return ""
	}
	return consumer.retrySettings.RetryTopic
}

func copyRecord(source *kgo.Record, topic string) *kgo.Record {
	return &kgo.Record{
		Topic:   topic,
		Key:     append([]byte(nil), source.Key...),
		Value:   append([]byte(nil), source.Value...),
		Headers: append([]kgo.RecordHeader(nil), source.Headers...),
	}
}

func setHeader(headers *[]kgo.RecordHeader, key, value string) {
	for index := range *headers {
		if (*headers)[index].Key == key {
			(*headers)[index].Value = []byte(value)
			return
		}
	}
	*headers = append(*headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func recordAttempt(record *kgo.Record) (int, error) {
	for _, header := range record.Headers {
		if header.Key == RetryAttemptHeader {
			attempt, err := strconv.Atoi(string(header.Value))
			if err != nil || attempt < 0 {
				return 0, fmt.Errorf("invalid %s header %q", RetryAttemptHeader, header.Value)
			}
			return attempt, nil
		}
	}
	return 0, nil
}

func waitForRetry(ctx context.Context, record *kgo.Record) error {
	for _, header := range record.Headers {
		if header.Key == RetryAfterHeader {
			unixMillis, err := strconv.ParseInt(string(header.Value), 10, 64)
			if err != nil {
				return fmt.Errorf("invalid %s header %q", RetryAfterHeader, header.Value)
			}
			delay := time.Until(time.UnixMilli(unixMillis))
			if delay <= 0 {
				return nil
			}
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		}
	}
	return nil
}

func retryDelay(settings *RetrySettings, attempt int) time.Duration {
	delay := settings.BaseDelay
	for index := 0; index < attempt && delay < settings.MaxDelay; index++ {
		if delay > settings.MaxDelay/2 {
			delay = settings.MaxDelay
			break
		}
		delay *= 2
	}
	delay = time.Duration(float64(delay) * (0.5 + rand.Float64()))
	if delay > settings.MaxDelay {
		return settings.MaxDelay
	}
	return delay
}

func ensureSourceHeaders(retryRecord, source *kgo.Record) {
	if headerValue(retryRecord, "source-topic") == "" {
		setHeader(&retryRecord.Headers, "source-topic", source.Topic)
		setHeader(&retryRecord.Headers, "source-partition", strconv.Itoa(int(source.Partition)))
		setHeader(&retryRecord.Headers, "source-offset", strconv.FormatInt(source.Offset, 10))
	}
}

func headerValue(record *kgo.Record, name string) string {
	for _, header := range record.Headers {
		if header.Key == name {
			return string(header.Value)
		}
	}
	return ""
}

func sourceLocation(record *kgo.Record) (string, int32, int64) {
	topic := headerValue(record, "source-topic")
	partition, partitionErr := strconv.ParseInt(headerValue(record, "source-partition"), 10, 32)
	offset, offsetErr := strconv.ParseInt(headerValue(record, "source-offset"), 10, 64)
	if topic == "" || partitionErr != nil || offsetErr != nil {
		return record.Topic, record.Partition, record.Offset
	}
	return topic, int32(partition), offset
}

func (consumer *Consumer) Close() {
	consumer.client.Close()
}
