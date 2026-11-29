package workers

import (
	"context"
	"log/slog"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/internal/repositories"
	"task-manager/pkg/telemetry"
)

type OutboxRepository interface {
	ClaimBatch(ctx context.Context, workerID string, limit int, lease time.Duration) ([]repositories.OutboxMessage, error)
	MarkPublished(ctx context.Context, id int64, workerID string) error
	MarkFailed(ctx context.Context, id int64, workerID string, publishErr error, retryDelay time.Duration) error
	PendingStats(ctx context.Context) (count int64, oldestAge time.Duration, err error)
	DeletePublishedBefore(ctx context.Context, retention time.Duration, limit int) (int64, error)
}

type KafkaRecordPublisher interface {
	PublishRecord(ctx context.Context, record *kgo.Record) error
}

type OutboxPublisherSettings struct {
	WorkerID          string
	PollInterval      time.Duration
	Lease             time.Duration
	BatchSize         int
	AfterPublishPause time.Duration
	Retention         time.Duration
	CleanupInterval   time.Duration
}

type OutboxPublisherWorker struct {
	repository        OutboxRepository
	publisher         KafkaRecordPublisher
	workerID          string
	interval          time.Duration
	lease             time.Duration
	batchSize         int
	afterPublishPause time.Duration
	retention         time.Duration
	cleanupInterval   time.Duration
	lastCleanup       time.Time

	startOnce sync.Once
	stopOnce  sync.Once
	started   atomic.Bool
	cancel    context.CancelFunc
	done      chan struct{}
}

func NewOutboxPublisherWorker(repository OutboxRepository, publisher KafkaRecordPublisher, settings OutboxPublisherSettings) *OutboxPublisherWorker {
	if settings.WorkerID == "" {
		settings.WorkerID = uuid.NewString()
	}
	if settings.PollInterval <= 0 {
		settings.PollInterval = time.Second
	}
	if settings.Lease <= 0 {
		settings.Lease = 30 * time.Second
	}
	if settings.BatchSize <= 0 {
		settings.BatchSize = 25
	}
	if settings.CleanupInterval <= 0 {
		settings.CleanupInterval = time.Hour
	}
	return &OutboxPublisherWorker{
		repository:        repository,
		publisher:         publisher,
		workerID:          settings.WorkerID,
		interval:          settings.PollInterval,
		lease:             settings.Lease,
		batchSize:         settings.BatchSize,
		afterPublishPause: settings.AfterPublishPause,
		retention:         settings.Retention,
		cleanupInterval:   settings.CleanupInterval,
		done:              make(chan struct{}),
	}
}

func (worker *OutboxPublisherWorker) Start(parent context.Context) {
	worker.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(parent)
		worker.cancel = cancel
		worker.started.Store(true)
		go func() {
			defer close(worker.done)
			worker.run(ctx)
		}()
	})
}

func (worker *OutboxPublisherWorker) Stop() {
	if !worker.started.Load() {
		return
	}
	worker.stopOnce.Do(worker.cancel)
	<-worker.done
}

func (worker *OutboxPublisherWorker) run(ctx context.Context) {
	if worker.repository == nil || worker.publisher == nil {
		slog.Error("outbox publisher requires a repository and Kafka publisher")
		return
	}
	if worker.interval <= 0 {
		worker.interval = time.Second
	}
	ticker := time.NewTicker(worker.interval)
	defer ticker.Stop()
	for {
		worker.publishPending(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (worker *OutboxPublisherWorker) publishPending(ctx context.Context) {
	claimCtx, cancelClaim := context.WithTimeout(ctx, 5*time.Second)
	messages, err := worker.repository.ClaimBatch(claimCtx, worker.workerID, worker.batchSize, worker.lease)
	cancelClaim()
	if err != nil {
		slog.Error("claim task event outbox rows failed", "worker_id", worker.workerID, "error", err)
		return
	}
	for _, message := range messages {
		if ctx.Err() != nil {
			return
		}
		record := &kgo.Record{Topic: message.Topic, Key: message.Key, Value: message.Value, Headers: message.Headers}
		publishCtx, cancelPublish := context.WithTimeout(ctx, 10*time.Second)
		publishErr := worker.publisher.PublishRecord(publishCtx, record)
		cancelPublish()
		if publishErr != nil {
			worker.releaseFailed(message, publishErr)
			slog.Error("publish outbox event failed", "event_id", message.EventID, "attempt", message.Attempts, "error", publishErr)
			continue
		}
		if worker.afterPublishPause > 0 {
			slog.Info("Kafka publish succeeded; pausing before marking outbox row for failure-window exercise", "event_id", message.EventID, "pause", worker.afterPublishPause)
			timer := time.NewTimer(worker.afterPublishPause)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		markCtx, cancelMark := context.WithTimeout(context.Background(), 5*time.Second)
		markErr := worker.repository.MarkPublished(markCtx, message.ID, worker.workerID)
		cancelMark()
		if markErr != nil {
			slog.Error("Kafka publish succeeded but outbox row could not be marked published; lease recovery may resend it", "event_id", message.EventID, "error", markErr)
			continue
		}
		slog.Info("outbox event published", "event_id", message.EventID, "outbox_id", message.ID, "topic", message.Topic, "attempt", message.Attempts)
	}
	statsCtx, cancelStats := context.WithTimeout(ctx, 5*time.Second)
	count, oldestAge, statsErr := worker.repository.PendingStats(statsCtx)
	cancelStats()
	if statsErr != nil {
		slog.Error("read outbox pending statistics failed", "error", statsErr)
		return
	}
	telemetry.KafkaOutboxPendingTotal.Set(float64(count))
	telemetry.KafkaOutboxOldestAgeSeconds.Set(oldestAge.Seconds())
	slog.Info("task event outbox status", "pending", count, "oldest_pending_age", oldestAge)
	if worker.retention > 0 && time.Since(worker.lastCleanup) >= worker.cleanupInterval {
		cleanupCtx, cancelCleanup := context.WithTimeout(ctx, 5*time.Second)
		deleted, cleanupErr := worker.repository.DeletePublishedBefore(cleanupCtx, worker.retention, 100)
		cancelCleanup()
		if cleanupErr != nil {
			slog.Error("clean retained outbox rows failed", "error", cleanupErr)
			return
		}
		worker.lastCleanup = time.Now()
		slog.Info("outbox retention cleanup completed", "deleted", deleted, "retention", worker.retention)
	}
}

func (worker *OutboxPublisherWorker) releaseFailed(message repositories.OutboxMessage, publishErr error) {
	markCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := worker.repository.MarkFailed(markCtx, message.ID, worker.workerID, publishErr, outboxRetryDelay(message.Attempts)); err != nil {
		slog.Error("release failed outbox claim failed; lease expiry will make it claimable", "event_id", message.EventID, "error", err)
	}
}

func outboxRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	seconds := 1 << min(attempt-1, 5)
	delay := time.Duration(seconds) * time.Second
	return time.Duration(float64(delay) * (0.5 + rand.Float64()))
}
