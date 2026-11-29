package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("transactional Kafka worker stopped", "error", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	options, err := parseOptions(args)
	if err != nil {
		return err
	}
	session, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(options.bootstrap),
		kgo.ClientID(options.instanceID),
		kgo.TransactionalID(options.transactionalID),
		kgo.ConsumerGroup(options.groupID),
		kgo.ConsumeTopics(options.inputTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	if err != nil {
		return fmt.Errorf("create transactional consumer session: %w", err)
	}
	defer session.Close()

	ctx, cancel := context.WithTimeout(context.Background(), options.waitTimeout)
	defer cancel()
	return processTransaction(ctx, session, options)
}

func processTransaction(ctx context.Context, session *kgo.GroupTransactSession, options runOptions) error {
	if err := session.Begin(); err != nil {
		return fmt.Errorf("begin Kafka transaction: %w", err)
	}
	fetches := session.PollRecords(ctx, options.maxPollRecords)
	if ctx.Err() != nil && len(fetches.Records()) == 0 {
		if err := endTransaction(session, kgo.TryAbort); err != nil {
			return fmt.Errorf("abort empty timed-out transaction: %w", err)
		}
		return fmt.Errorf("no input records arrived before timeout %s", options.waitTimeout)
	}
	var fetchErr error
	fetches.EachError(func(topic string, partition int32, err error) {
		if fetchErr == nil {
			fetchErr = fmt.Errorf("fetch %s[%d]: %w", topic, partition, err)
		}
	})
	if fetchErr != nil {
		_ = endTransaction(session, kgo.TryAbort)
		return fetchErr
	}
	records := fetches.Records()
	if len(records) == 0 {
		_ = endTransaction(session, kgo.TryAbort)
		return fmt.Errorf("poll returned no input records")
	}
	for _, input := range records {
		output, err := transformRecord(input, options.outputTopic)
		if err != nil {
			_ = endTransaction(session, kgo.TryAbort)
			return err
		}
		if err := session.ProduceSync(context.Background(), output).FirstErr(); err != nil {
			_ = endTransaction(session, kgo.TryAbort)
			return fmt.Errorf("produce transformed output for input %s[%d] offset %d: %w", input.Topic, input.Partition, input.Offset, err)
		}
		slog.Info("transactional output staged", "key", string(input.Key), "input_topic", input.Topic, "input_partition", input.Partition, "input_offset", input.Offset, "output_topic", options.outputTopic)
	}
	if options.abortAfterProduce {
		if err := endTransaction(session, kgo.TryAbort); err != nil {
			return fmt.Errorf("abort injected transaction: %w", err)
		}
		return fmt.Errorf("injected abort after producing %d output record(s); input offsets were not committed", len(records))
	}
	committed, err := endTransactionResult(session, kgo.TryCommit)
	if err != nil {
		return fmt.Errorf("commit Kafka transaction: %w", err)
	}
	if !committed {
		return fmt.Errorf("Kafka transaction was aborted because group membership changed; rerun the worker to process the input again")
	}
	slog.Info("Kafka transaction committed", "input_records", len(records), "output_topic", options.outputTopic, "group_id", options.groupID, "transactional_id", options.transactionalID)
	return nil
}

func endTransaction(session *kgo.GroupTransactSession, end kgo.TransactionEndTry) error {
	_, err := endTransactionResult(session, end)
	return err
}

func endTransactionResult(session *kgo.GroupTransactSession, end kgo.TransactionEndTry) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return session.End(ctx, end)
}
