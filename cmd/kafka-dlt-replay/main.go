package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/pkg/kafka"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("DLT replay stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	options, err := parseOptions(args)
	if err != nil {
		return err
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(options.bootstrap),
		kgo.ClientID("kafka-dlt-replay"),
		kgo.ConsumerGroup(options.groupID),
		kgo.ConsumeTopics(options.dltTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return fmt.Errorf("create DLT replay client: %w", err)
	}
	defer client.Close()
	return replayRecords(client, options)
}

func replayRecords(client *kgo.Client, options replayOptions) error {
	ctx, cancel := context.WithTimeout(context.Background(), options.waitTimeout)
	defer cancel()
	replayed := 0
	for replayed < options.count {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return fmt.Errorf("waited %s for DLT records; replayed %d of %d", options.waitTimeout, replayed, options.count)
		}
		var firstErr error
		fetches.EachError(func(topic string, partition int32, err error) {
			if firstErr == nil {
				firstErr = fmt.Errorf("fetch DLT %s[%d]: %w", topic, partition, err)
			}
		})
		if firstErr != nil {
			return firstErr
		}
		for _, record := range fetches.Records() {
			if err := replayOne(ctx, client, record, options.sourceTopic); err != nil {
				return err
			}
			replayed++
			if replayed == options.count {
				break
			}
		}
	}
	fmt.Printf("replayed %d DLT record(s) to %s\n", replayed, options.sourceTopic)
	return nil
}

func replayOne(ctx context.Context, client *kgo.Client, deadLetter *kgo.Record, sourceTopic string) error {
	var failure kafka.FailureEnvelope
	if err := json.Unmarshal(deadLetter.Value, &failure); err != nil {
		return fmt.Errorf("decode DLT record at %s[%d] offset %d: %w", deadLetter.Topic, deadLetter.Partition, deadLetter.Offset, err)
	}
	if failure.EventID == "" || len(failure.OriginalValue) == 0 {
		return fmt.Errorf("DLT record at %s[%d] offset %d is missing event_id or original_value", deadLetter.Topic, deadLetter.Partition, deadLetter.Offset)
	}
	replay := &kgo.Record{
		Topic:   sourceTopic,
		Key:     append([]byte(nil), failure.OriginalKey...),
		Value:   append([]byte(nil), failure.OriginalValue...),
		Headers: replayHeaders(failure.OriginalHeaders),
	}
	replay.Headers = append(replay.Headers, kgo.RecordHeader{Key: "replayed-from-dlt", Value: []byte(deadLetter.Topic)})
	if err := client.ProduceSync(ctx, replay).FirstErr(); err != nil {
		return fmt.Errorf("republish DLT event %q to %s: %w", failure.EventID, sourceTopic, err)
	}
	if err := client.CommitRecords(ctx, deadLetter); err != nil {
		return fmt.Errorf("commit replayed DLT record %s[%d] offset %d: %w", deadLetter.Topic, deadLetter.Partition, deadLetter.Offset, err)
	}
	slog.Info("DLT event republished", "event_id", failure.EventID, "source_topic", sourceTopic, "dlt_topic", deadLetter.Topic, "dlt_offset", deadLetter.Offset)
	return nil
}

func replayHeaders(headers []kgo.RecordHeader) []kgo.RecordHeader {
	result := make([]kgo.RecordHeader, 0, len(headers)+1)
	for _, header := range headers {
		switch header.Key {
		case kafka.RetryAttemptHeader, kafka.RetryAfterHeader, "source-topic", "source-partition", "source-offset":
			continue
		default:
			result = append(result, kgo.RecordHeader{Key: header.Key, Value: append([]byte(nil), header.Value...)})
		}
	}
	return result
}
