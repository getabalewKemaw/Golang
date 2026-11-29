package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"task-manager/configs"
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
	if err := flags.Parse(args); err != nil {
		return err
	}
	consumer, err := kafka.NewConsumerWithSettings(kafka.ConsumerSettings{
		BootstrapServers: appConfig.Kafka.BootstrapServers,
		Topic:            appConfig.Kafka.TaskEventsTopic,
		GroupID:          *groupID,
		InstanceID:       *instanceID,
		ProcessingDelay:  *processingDelay,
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
	)
	return consumer.Run(ctx)
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
