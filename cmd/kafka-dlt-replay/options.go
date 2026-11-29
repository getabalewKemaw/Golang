package main

import (
	"errors"
	"flag"
	"os"
	"time"
)

type replayOptions struct {
	bootstrap   string
	sourceTopic string
	dltTopic    string
	groupID     string
	count       int
	waitTimeout time.Duration
}

func parseOptions(args []string) (replayOptions, error) {
	flags := flag.NewFlagSet("kafka-dlt-replay", flag.ContinueOnError)
	options := replayOptions{}
	flags.StringVar(&options.bootstrap, "bootstrap", envOr("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"), "comma-separated Kafka bootstrap servers")
	flags.StringVar(&options.sourceTopic, "source-topic", "", "topic to republish failed events to")
	flags.StringVar(&options.dltTopic, "dlt-topic", "", "dead-letter topic to read")
	flags.StringVar(&options.groupID, "group-id", "", "dedicated DLT replay consumer group")
	flags.IntVar(&options.count, "count", 1, "maximum DLT records to replay")
	flags.DurationVar(&options.waitTimeout, "wait-timeout", 30*time.Second, "maximum wait for the requested DLT records")
	if err := flags.Parse(args); err != nil {
		return replayOptions{}, err
	}
	if options.bootstrap == "" || options.sourceTopic == "" || options.dltTopic == "" || options.groupID == "" {
		return replayOptions{}, errors.New("bootstrap, source-topic, dlt-topic, and group-id are required")
	}
	if options.sourceTopic == options.dltTopic {
		return replayOptions{}, errors.New("source-topic and dlt-topic must be different")
	}
	if options.count < 1 || options.waitTimeout <= 0 {
		return replayOptions{}, errors.New("count and wait-timeout must be positive")
	}
	return options, nil
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
