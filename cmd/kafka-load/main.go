// Command kafka-load publishes synthetic records and summarizes producer behavior.
package main

import (
	"fmt"
	"os"
	"time"

	"task-manager/pkg/kafka"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "kafka-load:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	options, err := parseOptions(args)
	if err != nil {
		return err
	}

	batchMetrics := newBatchMetrics()
	producer, err := kafka.NewProducerWithSettings(
		options.bootstrap,
		options.topic,
		options.producerSettings(),
		batchMetrics,
	)
	if err != nil {
		return err
	}
	defer producer.Close()

	resultMetrics := newResultMetrics()
	started := time.Now()
	flushErr := publishLoad(producer, options, resultMetrics)
	elapsed := time.Since(started)
	results := resultMetrics.snapshot()

	if err := printSummary(options, elapsed, results, batchMetrics.snapshot()); err != nil {
		return err
	}
	if flushErr != nil {
		return fmt.Errorf("flush producer: %w", flushErr)
	}
	if results.Failed > 0 {
		return fmt.Errorf("%d of %d records failed; first error: %s", results.Failed, options.count, results.FirstError)
	}
	return nil
}
