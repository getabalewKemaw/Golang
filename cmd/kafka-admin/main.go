// Command kafka-admin provides small, explicit Kafka connectivity and topic
// operations for the local learning cluster.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "kafka-admin:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: go run ./cmd/kafka-admin <check|topic-create|topic-describe|topic-delete> [options]")
	}

	bootstrap := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	if bootstrap == "" {
		bootstrap = "localhost:9094"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := kgo.NewClient(kgo.SeedBrokers(bootstrap))
	if err != nil {
		return fmt.Errorf("create Kafka client: %w", err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	switch args[0] {
	case "check":
		metadata, err := admin.BrokerMetadata(ctx)
		if err != nil {
			return fmt.Errorf("fetch cluster metadata from %q: %w", bootstrap, err)
		}
		return printJSON(metadata)
	case "topic-create":
		flags := flag.NewFlagSet("topic-create", flag.ContinueOnError)
		name := flags.String("name", "task-events", "topic name")
		partitions := flags.Int("partitions", 3, "number of partitions")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *partitions < 1 {
			return fmt.Errorf("partitions must be at least 1")
		}
		response, err := admin.CreateTopic(ctx, int32(*partitions), 1, nil, *name)
		if err != nil {
			return fmt.Errorf("create topic %q: %w", *name, err)
		}
		if response.Err != nil {
			return fmt.Errorf("broker rejected topic creation: %w", response.Err)
		}
		fmt.Printf("created topic %q with %d partitions and replication factor 1\n", *name, *partitions)
		return nil
	case "topic-describe":
		flags := flag.NewFlagSet("topic-describe", flag.ContinueOnError)
		name := flags.String("name", "task-events", "topic name")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		topics, err := admin.ListTopics(ctx, *name)
		if err != nil {
			return fmt.Errorf("describe topic %q: %w", *name, err)
		}
		if topic, ok := topics[*name]; !ok {
			return fmt.Errorf("topic %q was not returned by the broker", *name)
		} else if topic.Err != nil {
			return fmt.Errorf("describe topic %q: %w", *name, topic.Err)
		}
		return printJSON(topics[*name])
	case "topic-delete":
		flags := flag.NewFlagSet("topic-delete", flag.ContinueOnError)
		name := flags.String("name", "task-events", "topic name")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		response, err := admin.DeleteTopic(ctx, *name)
		if err != nil {
			return fmt.Errorf("delete topic %q: %w", *name, err)
		}
		if response.Err != nil {
			return fmt.Errorf("broker rejected topic deletion: %w", response.Err)
		}
		fmt.Printf("deleted topic %q\n", *name)
		return nil
	default:
		return fmt.Errorf("unknown command %q; use check, topic-create, topic-describe, or topic-delete", args[0])
	}
}

func printJSON(value any) error {
	encoded, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("encode output: %w", err)
	}
	fmt.Println(string(encoded))
	return nil
}
