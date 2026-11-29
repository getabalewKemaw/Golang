package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("transactional topic reader stopped", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	options, err := parseOptions(args)
	if err != nil {
		return err
	}
	isolation := kgo.ReadCommitted()
	if options.isolation == "read_uncommitted" {
		isolation = kgo.ReadUncommitted()
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(options.bootstrap),
		kgo.ClientID("kafka-txn-reader"),
		kgo.ConsumerGroup(options.groupID),
		kgo.ConsumeTopics(options.topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(isolation),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return fmt.Errorf("create transaction isolation reader: %w", err)
	}
	defer client.Close()
	return readRecords(client, options)
}

func readRecords(client *kgo.Client, options readOptions) error {
	ctx, cancel := context.WithTimeout(context.Background(), options.timeout)
	defer cancel()
	read := 0
	for read < options.maxRecords {
		fetches := client.PollRecords(ctx, options.maxRecords-read)
		if ctx.Err() != nil {
			break
		}
		var fetchErr error
		fetches.EachError(func(topic string, partition int32, err error) {
			if fetchErr == nil {
				fetchErr = fmt.Errorf("fetch %s[%d]: %w", topic, partition, err)
			}
		})
		if fetchErr != nil {
			return fetchErr
		}
		for _, record := range fetches.Records() {
			encoded, err := json.Marshal(map[string]any{
				"topic": record.Topic, "partition": record.Partition, "offset": record.Offset,
				"key": string(record.Key), "value": string(record.Value),
			})
			if err != nil {
				return fmt.Errorf("encode inspected record: %w", err)
			}
			fmt.Println(string(encoded))
			read++
		}
	}
	fmt.Printf("observed %d record(s) using %s isolation\n", read, options.isolation)
	return nil
}
