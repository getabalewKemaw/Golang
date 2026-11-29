package main

import (
	"errors"
	"flag"
	"os"
	"time"
)

type runOptions struct {
	bootstrap         string
	inputTopic        string
	outputTopic       string
	groupID           string
	instanceID        string
	transactionalID   string
	maxPollRecords    int
	waitTimeout       time.Duration
	abortAfterProduce bool
}

func parseOptions(args []string) (runOptions, error) {
	flags := flag.NewFlagSet("kafka-txn-worker", flag.ContinueOnError)
	options := runOptions{}
	flags.StringVar(&options.bootstrap, "bootstrap", envOr("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"), "comma-separated Kafka bootstrap servers")
	flags.StringVar(&options.inputTopic, "input-topic", "task-events-txn-input", "input topic to consume")
	flags.StringVar(&options.outputTopic, "output-topic", "task-events-txn-output", "output topic for transformed events")
	flags.StringVar(&options.groupID, "group-id", "task-txn-transformer", "consumer group whose offsets join the transaction")
	flags.StringVar(&options.instanceID, "instance-id", "txn-worker-1", "Kafka client ID for this process")
	flags.StringVar(&options.transactionalID, "transactional-id", "task-txn-transformer-1", "stable transactional producer identity for this worker instance")
	flags.IntVar(&options.maxPollRecords, "max-poll-records", 10, "maximum records to process in this transaction")
	flags.DurationVar(&options.waitTimeout, "wait-timeout", 30*time.Second, "maximum wait for input records")
	flags.BoolVar(&options.abortAfterProduce, "abort-after-produce", false, "learning hook: abort output and input offsets after output records are staged")
	if err := flags.Parse(args); err != nil {
		return runOptions{}, err
	}
	if options.bootstrap == "" || options.inputTopic == "" || options.outputTopic == "" || options.groupID == "" || options.instanceID == "" || options.transactionalID == "" {
		return runOptions{}, errors.New("bootstrap, topics, group-id, instance-id, and transactional-id must not be empty")
	}
	if options.inputTopic == options.outputTopic {
		return runOptions{}, errors.New("input-topic and output-topic must be different")
	}
	if options.maxPollRecords < 1 || options.waitTimeout <= 0 {
		return runOptions{}, errors.New("max-poll-records and wait-timeout must be positive")
	}
	return options, nil
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
