package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"task-manager/configs"
	"task-manager/pkg/kafka"
)

func main() {
	if err := run(); err != nil {
		slog.Error("Kafka worker stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	appConfig := configs.Load()
	consumer, err := kafka.NewConsumer(
		appConfig.Kafka.BootstrapServers,
		appConfig.Kafka.TaskEventsTopic,
		appConfig.Kafka.ConsumerGroupID,
	)
	if err != nil {
		return fmt.Errorf("initialize Kafka task event consumer: %w", err)
	}
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info("Kafka task event worker started",
		"bootstrap_servers", appConfig.Kafka.BootstrapServers,
		"topic", appConfig.Kafka.TaskEventsTopic,
		"group_id", appConfig.Kafka.ConsumerGroupID,
	)
	return consumer.Run(ctx)
}
