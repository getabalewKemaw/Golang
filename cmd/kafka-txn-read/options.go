package main

import (
	"errors"
	"flag"
	"os"
	"time"

	"github.com/google/uuid"
)

type readOptions struct {
	bootstrap  string
	topic      string
	groupID    string
	isolation  string
	maxRecords int
	timeout    time.Duration
}

func parseOptions(args []string) (readOptions, error) {
	flags := flag.NewFlagSet("kafka-txn-read", flag.ContinueOnError)
	options := readOptions{}
	flags.StringVar(&options.bootstrap, "bootstrap", envOr("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"), "comma-separated Kafka bootstrap servers")
	flags.StringVar(&options.topic, "topic", "task-events-txn-output", "topic to inspect")
	flags.StringVar(&options.groupID, "group-id", "txn-reader-"+uuid.NewString(), "fresh consumer group for this inspection")
	flags.StringVar(&options.isolation, "isolation", "read_committed", "transaction visibility: read_committed or read_uncommitted")
	flags.IntVar(&options.maxRecords, "max-records", 10, "maximum records to print")
	flags.DurationVar(&options.timeout, "timeout", 5*time.Second, "maximum wait for visible records")
	if err := flags.Parse(args); err != nil {
		return readOptions{}, err
	}
	if options.bootstrap == "" || options.topic == "" || options.groupID == "" {
		return readOptions{}, errors.New("bootstrap, topic, and group-id must not be empty")
	}
	if options.isolation != "read_committed" && options.isolation != "read_uncommitted" {
		return readOptions{}, errors.New("isolation must be read_committed or read_uncommitted")
	}
	if options.maxRecords < 1 || options.timeout <= 0 {
		return readOptions{}, errors.New("max-records and timeout must be positive")
	}
	return options, nil
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
