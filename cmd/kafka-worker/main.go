package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/configs"
	"task-manager/internal/events"
	"task-manager/internal/repositories"
	"task-manager/pkg/database"
	"task-manager/pkg/kafka"
	"task-manager/pkg/telemetry"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("Kafka worker stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	appConfig := configs.Load()
	flags := flag.NewFlagSet("kafka-worker", flag.ContinueOnError)
	groupID := flags.String("group-id", appConfig.Kafka.ConsumerGroupID, "Kafka consumer group ID")
	instanceID := flags.String("instance-id", envOr("KAFKA_WORKER_INSTANCE_ID", "worker-1"), "human-readable identity for this worker process")
	processingDelay := flags.Duration("processing-delay", 0, "artificial delay per event for offset and shutdown experiments")
	concurrency := flags.Int("concurrency", 1, "bounded worker goroutines for concurrent processing")
	queueCapacity := flags.Int("queue-capacity", 100, "bounded queue depth for backpressure between poller and workers")
	metricsAddr := flags.String("metrics-addr", "", "optional HTTP address to expose Prometheus /metrics (e.g. :2112)")
	processDBEffects := flags.Bool("process-db-effects", false, "apply the event-ID-deduplicated PostgreSQL learning effect")
	commitBeforeHandle := flags.Bool("commit-before-handle", false, "unsafe lab mode: commit the Kafka offset before applying the event effect")
	crashPoint := flags.String("crash-point", "none", "inject a worker failure: none, before-effect, after-effect, or after-offset-commit")
	enableRetryDLT := flags.Bool("enable-retry-dlt", false, "route transient failures through a retry topic and permanent/exhausted failures to a DLT")
	maxRetries := flags.Int("max-retries", 3, "retry-topic deliveries allowed after the original attempt")
	retryBaseDelay := flags.Duration("retry-base-delay", time.Second, "base exponential retry delay with jitter")
	retryMaxDelay := flags.Duration("retry-max-delay", 30*time.Second, "maximum retry delay")
	simulateFailure := flags.String("simulate-failure", "none", "handler failure exercise: none, transient, or permanent")
	failuresBeforeSuccess := flags.Int("failures-before-success", 2, "transient simulated failures before handling succeeds")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *crashPoint != "none" && *crashPoint != "before-effect" && *crashPoint != "after-effect" && *crashPoint != "after-offset-commit" {
		return fmt.Errorf("invalid -crash-point %q", *crashPoint)
	}
	if *crashPoint != "none" && !*processDBEffects {
		return errors.New("-crash-point requires -process-db-effects")
	}
	if *commitBeforeHandle && !*processDBEffects {
		return errors.New("-commit-before-handle requires -process-db-effects")
	}
	if *enableRetryDLT && (*commitBeforeHandle || *crashPoint != "none") {
		return errors.New("Level 4 crash and commit-order exercises cannot be combined with retry/DLT routing")
	}
	if *simulateFailure != "none" && *simulateFailure != "transient" && *simulateFailure != "permanent" {
		return fmt.Errorf("invalid -simulate-failure %q", *simulateFailure)
	}
	if *simulateFailure != "none" && !*enableRetryDLT {
		return errors.New("-simulate-failure requires -enable-retry-dlt")
	}
	if *failuresBeforeSuccess < 0 {
		return errors.New("-failures-before-success must not be negative")
	}

	var handleEvent kafka.EventHandler
	var afterCommit func(context.Context, events.Envelope) error
	var eventRepository *repositories.ProcessedEventRepository
	if *processDBEffects {
		databasePool, err := database.ConnectPostgres(appConfig.DB.DSN())
		if err != nil {
			return fmt.Errorf("connect PostgreSQL for event processing: %w", err)
		}
		defer databasePool.Close()
		if err := database.CreateKafkaEventTables(databasePool); err != nil {
			return err
		}
		eventRepository = repositories.NewProcessedEventRepository(databasePool, database.NewPostgresTransactor(databasePool))
	}
	if *processDBEffects || *simulateFailure != "none" {
		handleEvent = func(ctx context.Context, envelope events.Envelope, record *kgo.Record, attempt int) error {
			if *crashPoint == "before-effect" {
				return errors.New("injected failure before PostgreSQL effect")
			}
			if *simulateFailure == "permanent" {
				return fmt.Errorf("simulated poison event %q", envelope.EventID)
			}
			if *simulateFailure == "transient" && attempt < *failuresBeforeSuccess {
				return kafka.Retryable(fmt.Errorf("simulated transient failure %d of %d", attempt+1, *failuresBeforeSuccess))
			}
			if eventRepository != nil {
				applied, err := eventRepository.Apply(ctx, envelope, record.Value)
				if err != nil {
					return err
				}
				slog.Info("PostgreSQL event effect completed", "event_id", envelope.EventID, "applied", applied)
			} else {
				slog.Info("simulated event handler succeeded", "event_id", envelope.EventID, "attempt", attempt)
			}
			if *crashPoint == "after-effect" {
				return errors.New("injected failure after PostgreSQL transaction, before Kafka offset commit")
			}
			return nil
		}
	}
	if *crashPoint == "after-offset-commit" {
		afterCommit = func(_ context.Context, envelope events.Envelope) error {
			return fmt.Errorf("injected failure after Kafka offset commit for event %q", envelope.EventID)
		}
	}
	var retrySettings *kafka.RetrySettings
	if *enableRetryDLT {
		retrySettings = &kafka.RetrySettings{
			RetryTopic: appConfig.Kafka.TaskEventsTopic + ".retry",
			DLTTopic:   appConfig.Kafka.TaskEventsTopic + ".dlt",
			MaxRetries: *maxRetries,
			BaseDelay:  *retryBaseDelay,
			MaxDelay:   *retryMaxDelay,
		}
	}
	consumer, err := kafka.NewConsumerWithSettings(kafka.ConsumerSettings{
		BootstrapServers:   appConfig.Kafka.BootstrapServers,
		Topic:              appConfig.Kafka.TaskEventsTopic,
		GroupID:            *groupID,
		InstanceID:         *instanceID,
		ProcessingDelay:    *processingDelay,
		HandleEvent:        handleEvent,
		AfterCommit:        afterCommit,
		CommitBeforeHandle: *commitBeforeHandle,
		RetrySettings:      retrySettings,
		Concurrency:        *concurrency,
		QueueCapacity:      *queueCapacity,
	})
	if err != nil {
		return fmt.Errorf("initialize Kafka task event consumer: %w", err)
	}
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *metricsAddr != "" {
		go func() {
			mux := http.NewServeMux()
			mux.Handle("/metrics", telemetry.MetricsHandler())
			slog.Info("serving Kafka worker Prometheus metrics", "addr", *metricsAddr)
			server := &http.Server{Addr: *metricsAddr, Handler: mux}
			go func() {
				<-ctx.Done()
				_ = server.Close()
			}()
			if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("metrics HTTP server failed", "error", err)
			}
		}()
	}

	slog.Info("Kafka task event worker started",
		"bootstrap_servers", appConfig.Kafka.BootstrapServers,
		"topic", appConfig.Kafka.TaskEventsTopic,
		"group_id", *groupID,
		"instance_id", *instanceID,
		"concurrency", *concurrency,
		"queue_capacity", *queueCapacity,
		"processing_delay", *processingDelay,
		"process_db_effects", *processDBEffects,
		"commit_before_handle", *commitBeforeHandle,
		"crash_point", *crashPoint,
		"retry_dlt_enabled", *enableRetryDLT,
		"simulate_failure", *simulateFailure,
	)
	return consumer.Run(ctx)
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
