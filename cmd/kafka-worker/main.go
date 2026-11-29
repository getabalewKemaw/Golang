package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"task-manager/configs"
	"task-manager/internal/events"
	"task-manager/internal/repositories"
	"task-manager/pkg/database"
	"task-manager/pkg/kafka"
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
	processDBEffects := flags.Bool("process-db-effects", false, "apply the event-ID-deduplicated PostgreSQL learning effect")
	commitBeforeHandle := flags.Bool("commit-before-handle", false, "unsafe lab mode: commit the Kafka offset before applying the event effect")
	crashPoint := flags.String("crash-point", "none", "inject a worker failure: none, before-effect, after-effect, or after-offset-commit")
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

	var handleEvent kafka.EventHandler
	var afterCommit func(context.Context, events.Envelope) error
	if *processDBEffects {
		databasePool, err := database.ConnectPostgres(appConfig.DB.DSN())
		if err != nil {
			return fmt.Errorf("connect PostgreSQL for event processing: %w", err)
		}
		defer databasePool.Close()
		if err := database.CreateKafkaEventTables(databasePool); err != nil {
			return err
		}
		eventRepository := repositories.NewProcessedEventRepository(databasePool, database.NewPostgresTransactor(databasePool))
		handleEvent = func(ctx context.Context, envelope events.Envelope, rawEvent []byte) error {
			if *crashPoint == "before-effect" {
				return errors.New("injected failure before PostgreSQL effect")
			}
			applied, err := eventRepository.Apply(ctx, envelope, rawEvent)
			if err != nil {
				return err
			}
			slog.Info("PostgreSQL event effect completed", "event_id", envelope.EventID, "applied", applied)
			if *crashPoint == "after-effect" {
				return errors.New("injected failure after PostgreSQL transaction, before Kafka offset commit")
			}
			return nil
		}
		if *crashPoint == "after-offset-commit" {
			afterCommit = func(_ context.Context, envelope events.Envelope) error {
				return fmt.Errorf("injected failure after Kafka offset commit for event %q", envelope.EventID)
			}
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
	})
	if err != nil {
		return fmt.Errorf("initialize Kafka task event consumer: %w", err)
	}
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info("Kafka task event worker started",
		"bootstrap_servers", appConfig.Kafka.BootstrapServers,
		"topic", appConfig.Kafka.TaskEventsTopic,
		"group_id", *groupID,
		"instance_id", *instanceID,
		"process_db_effects", *processDBEffects,
		"commit_before_handle", *commitBeforeHandle,
		"crash_point", *crashPoint,
	)
	return consumer.Run(ctx)
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
