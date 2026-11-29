package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/google/uuid"

	"task-manager/configs"
	"task-manager/internal/repositories"
	"task-manager/internal/workers"
	"task-manager/pkg/database"
	"task-manager/pkg/kafka"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("outbox publisher stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	options, err := parseOptions(args)
	if err != nil {
		return err
	}
	if options.workerID == "" {
		options.workerID = "outbox-" + uuid.NewString()
	}
	appConfig := configs.Load()
	databasePool, err := database.ConnectPostgres(appConfig.DB.DSN())
	if err != nil {
		return fmt.Errorf("connect PostgreSQL for outbox publisher: %w", err)
	}
	defer databasePool.Close()
	if err := database.CreateTaskEventOutboxTable(databasePool); err != nil {
		return err
	}
	producer, err := kafka.NewProducer(appConfig.Kafka.BootstrapServers, appConfig.Kafka.TaskEventsTopic)
	if err != nil {
		return fmt.Errorf("create Kafka outbox publisher: %w", err)
	}
	defer producer.Close()

	repository := repositories.NewPostgresTaskEventOutboxRepository(databasePool, database.NewPostgresTransactor(databasePool))
	worker := workers.NewOutboxPublisherWorker(repository, producer, workers.OutboxPublisherSettings{
		WorkerID:          options.workerID,
		PollInterval:      options.pollInterval,
		Lease:             options.lease,
		BatchSize:         options.batchSize,
		AfterPublishPause: options.afterPublishPause,
		Retention:         options.retention,
		CleanupInterval:   options.cleanupInterval,
	})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	worker.Start(ctx)
	slog.Info("task event outbox publisher started",
		"worker_id", options.workerID,
		"bootstrap_servers", appConfig.Kafka.BootstrapServers,
		"topic", appConfig.Kafka.TaskEventsTopic,
		"poll_interval", options.pollInterval,
		"batch_size", options.batchSize,
		"lease", options.lease,
		"after_publish_pause", options.afterPublishPause,
		"retention", options.retention,
	)
	<-ctx.Done()
	worker.Stop()
	return nil
}
