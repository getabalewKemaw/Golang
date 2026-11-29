// Command kafka-admin provides small, explicit Kafka connectivity and topic
// operations for the local learning cluster and multi-broker replication experiments.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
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
		return fmt.Errorf("usage: go run ./cmd/kafka-admin <check|cluster-status|topic-create|topic-describe|topic-delete> [options]")
	}

	bootstrap := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	if bootstrap == "" {
		bootstrap = "localhost:9094"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Parse comma-separated seed brokers if multiple are provided
	seeds := strings.Split(bootstrap, ",")
	client, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		return fmt.Errorf("create Kafka client for %q: %w", bootstrap, err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	switch args[0] {
	case "check", "cluster-status":
		metadata, err := admin.BrokerMetadata(ctx)
		if err != nil {
			return fmt.Errorf("fetch cluster metadata from %q: %w", bootstrap, err)
		}

		fmt.Println("=== Kafka Cluster Metadata ===")
		fmt.Printf("Controller Node ID: %d\n", metadata.Controller)
		fmt.Printf("Active Brokers Count: %d\n\n", len(metadata.Brokers))
		fmt.Printf("%-10s %-25s %-10s\n", "BROKER ID", "HOST:PORT", "RACK")
		fmt.Println(strings.Repeat("-", 50))
		for _, b := range metadata.Brokers {
			rack := "-"
			if b.Rack != nil {
				rack = *b.Rack
			}
			fmt.Printf("%-10d %-25s %-10s\n", b.NodeID, fmt.Sprintf("%s:%d", b.Host, b.Port), rack)
		}
		return nil

	case "topic-create":
		flags := flag.NewFlagSet("topic-create", flag.ContinueOnError)
		name := flags.String("name", "task-events", "topic name")
		partitions := flags.Int("partitions", 3, "number of partitions")
		replicationFactor := flags.Int("replication-factor", 1, "replication factor (e.g. 1 for single-broker, 3 for cluster)")
		minISR := flags.Int("min-isr", 0, "optional min.insync.replicas configuration")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *partitions < 1 {
			return fmt.Errorf("partitions must be at least 1")
		}
		if *replicationFactor < 1 {
			return fmt.Errorf("replication-factor must be at least 1")
		}

		var configs map[string]*string
		if *minISR > 0 {
			minISRStr := fmt.Sprintf("%d", *minISR)
			configs = map[string]*string{
				"min.insync.replicas": &minISRStr,
			}
		}

		response, err := admin.CreateTopic(ctx, int32(*partitions), int16(*replicationFactor), configs, *name)
		if err != nil {
			return fmt.Errorf("create topic %q: %w", *name, err)
		}
		if response.Err != nil {
			return fmt.Errorf("broker rejected topic creation: %w", response.Err)
		}
		configDesc := "default min.insync.replicas"
		if *minISR > 0 {
			configDesc = fmt.Sprintf("min.insync.replicas=%d", *minISR)
		}
		fmt.Printf("created topic %q with %d partitions, replication factor %d, and %s\n",
			*name, *partitions, *replicationFactor, configDesc)
		return nil

	case "topic-describe":
		flags := flag.NewFlagSet("topic-describe", flag.ContinueOnError)
		name := flags.String("name", "task-events", "topic name")
		rawJSON := flags.Bool("json", false, "output raw JSON metadata")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		topics, err := admin.ListTopics(ctx, *name)
		if err != nil {
			return fmt.Errorf("describe topic %q: %w", *name, err)
		}
		topic, ok := topics[*name]
		if !ok {
			return fmt.Errorf("topic %q was not returned by the broker", *name)
		}
		if topic.Err != nil {
			return fmt.Errorf("describe topic %q: %w", *name, topic.Err)
		}

		if *rawJSON {
			return printJSON(topic)
		}

		fmt.Printf("=== Topic: %s (ID: %s) ===\n", topic.Topic, topic.ID)
		fmt.Printf("%-10s %-10s %-20s %-20s\n", "PARTITION", "LEADER", "REPLICAS", "IN-SYNC REPLICAS (ISR)")
		fmt.Println(strings.Repeat("-", 65))
		for _, part := range topic.Partitions {
			replicasStr := fmt.Sprintf("%v", part.Replicas)
			isrStr := fmt.Sprintf("%v", part.ISR)
			leaderStr := fmt.Sprintf("%d", part.Leader)
			if part.Leader < 0 {
				leaderStr = "NONE (No Leader!)"
			}
			fmt.Printf("%-10d %-10s %-20s %-20s\n", part.Partition, leaderStr, replicasStr, isrStr)
		}
		return nil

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

	case "group-lag":
		flags := flag.NewFlagSet("group-lag", flag.ContinueOnError)
		group := flags.String("group", "task-event-workers", "consumer group ID")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		describedLags, err := admin.Lag(ctx, *group)
		if err != nil {
			return fmt.Errorf("fetch lag for group %q: %w", *group, err)
		}
		groupLag, ok := describedLags[*group]
		if !ok {
			return fmt.Errorf("group %q not found in lag response", *group)
		}
		if groupLag.DescribeErr != nil {
			return fmt.Errorf("error describing group: %w", groupLag.DescribeErr)
		}
		if groupLag.FetchErr != nil {
			return fmt.Errorf("error fetching offsets: %w", groupLag.FetchErr)
		}

		fmt.Printf("=== Consumer Group: %s (State: %s) ===\n", groupLag.Group, groupLag.State)
		fmt.Printf("%-25s %-10s %-15s %-15s %-10s %-25s\n", "TOPIC", "PARTITION", "COMMITTED", "LOG END", "LAG", "CLIENT ID")
		fmt.Println(strings.Repeat("-", 100))

		for _, memberLag := range groupLag.Lag.Sorted() {
			clientID := "-"
			if memberLag.Member != nil {
				clientID = memberLag.Member.ClientID
			}
			fmt.Printf("%-25s %-10d %-15d %-15d %-10d %-25s\n",
				memberLag.Topic,
				memberLag.Partition,
				memberLag.Commit.At,
				memberLag.End.Offset,
				memberLag.Lag,
				clientID,
			)
		}
		fmt.Println(strings.Repeat("-", 100))
		fmt.Printf("Total Group Lag: %d records\n", groupLag.Lag.Total())
		return nil

	default:
		return fmt.Errorf("unknown command %q; use check, cluster-status, topic-create, topic-describe, topic-delete, or group-lag", args[0])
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
