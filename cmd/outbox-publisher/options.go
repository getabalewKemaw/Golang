package main

import (
	"errors"
	"flag"
	"time"
)

type publisherOptions struct {
	workerID          string
	pollInterval      time.Duration
	lease             time.Duration
	batchSize         int
	afterPublishPause time.Duration
	retention         time.Duration
	cleanupInterval   time.Duration
}

func parseOptions(args []string) (publisherOptions, error) {
	flags := flag.NewFlagSet("outbox-publisher", flag.ContinueOnError)
	options := publisherOptions{}
	flags.StringVar(&options.workerID, "worker-id", "", "unique identity for this publisher instance (generated if empty)")
	flags.DurationVar(&options.pollInterval, "poll-interval", time.Second, "delay between outbox scans when no rows are immediately available")
	flags.DurationVar(&options.lease, "lease", 30*time.Second, "how long a claimed row stays owned before another publisher can reclaim it")
	flags.IntVar(&options.batchSize, "batch-size", 25, "maximum pending outbox rows claimed per scan")
	flags.DurationVar(&options.afterPublishPause, "after-publish-pause", 0, "learning hook: wait after Kafka acknowledges a record but before marking its outbox row sent")
	flags.DurationVar(&options.retention, "retention", 30*24*time.Hour, "retention for published outbox rows; zero disables cleanup")
	flags.DurationVar(&options.cleanupInterval, "cleanup-interval", time.Hour, "minimum interval between bounded retention cleanup passes")
	if err := flags.Parse(args); err != nil {
		return publisherOptions{}, err
	}
	if options.pollInterval <= 0 || options.lease <= 0 || options.batchSize <= 0 || options.afterPublishPause < 0 || options.retention < 0 || options.cleanupInterval <= 0 {
		return publisherOptions{}, errors.New("poll-interval, lease, batch-size, and cleanup-interval must be positive; pause and retention cannot be negative")
	}
	return options, nil
}
