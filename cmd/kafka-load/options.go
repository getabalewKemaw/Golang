package main

import (
	"errors"
	"flag"
	"os"
	"time"

	"task-manager/pkg/kafka"
)

type runOptions struct {
	bootstrap    string
	topic        string
	count        int
	payloadBytes int
	keyMode      string
	acks         string
	idempotent   bool
	retries      int
	linger       time.Duration
	batchBytes   int
	deliveryTTL  time.Duration
	compression  string
	rateLimit    int
	flushTimeout time.Duration
}

func parseOptions(args []string) (runOptions, error) {
	flags := flag.NewFlagSet("kafka-load", flag.ContinueOnError)
	var options runOptions
	flags.StringVar(&options.bootstrap, "bootstrap", envOr("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"), "comma-separated Kafka bootstrap servers")
	flags.StringVar(&options.topic, "topic", "task-events-load", "load-test topic (kept separate from real task events)")
	flags.IntVar(&options.count, "count", 1000, "number of records to publish")
	flags.IntVar(&options.payloadBytes, "payload-bytes", 512, "approximate padding bytes per record to show compression behavior")
	flags.IntVar(&options.rateLimit, "rate-limit", 0, "maximum records to publish per second (0 means unbounded burst)")
	flags.StringVar(&options.keyMode, "key-mode", "tasks", "record keys: tasks (100 keys), same (one hot key), or none")
	flags.StringVar(&options.acks, "acks", "all", "ack mode: 0, 1, or all")
	flags.BoolVar(&options.idempotent, "idempotent", true, "enable idempotent producer retries; requires acks=all")
	flags.IntVar(&options.retries, "retries", -1, "record retry limit; -1 uses franz-go default (effectively unbounded)")
	flags.DurationVar(&options.linger, "linger", 10*time.Millisecond, "maximum producer linger time per partition, e.g. 0ms or 20ms")
	flags.IntVar(&options.batchBytes, "batch-bytes", 1000012, "maximum uncompressed record batch size per partition in bytes")
	flags.DurationVar(&options.deliveryTTL, "delivery-timeout", 15*time.Second, "record delivery timeout for this finite lab run")
	flags.DurationVar(&options.flushTimeout, "flush-timeout", 30*time.Second, "maximum wait for the final producer flush")
	flags.StringVar(&options.compression, "compression", "snappy", "compression: none, snappy, gzip, lz4, or zstd")
	if err := flags.Parse(args); err != nil {
		return runOptions{}, err
	}
	if options.count < 1 || options.payloadBytes < 0 {
		return runOptions{}, errors.New("count must be positive and payload-bytes must not be negative")
	}
	if options.batchBytes < 512 || options.batchBytes > 1<<30 {
		return runOptions{}, errors.New("batch-bytes must be between 512 and 1073741824")
	}
	if options.keyMode != "tasks" && options.keyMode != "same" && options.keyMode != "none" {
		return runOptions{}, errors.New("key-mode must be tasks, same, or none")
	}
	return options, nil
}

func (options runOptions) producerSettings() kafka.ProducerSettings {
	return kafka.ProducerSettings{
		Acks:        options.acks,
		Idempotent:  options.idempotent,
		Retries:     options.retries,
		Linger:      options.linger,
		BatchBytes:  int32(options.batchBytes),
		Compression: options.compression,
		DeliveryTTL: options.deliveryTTL,
	}
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
