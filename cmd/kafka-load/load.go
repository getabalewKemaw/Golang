package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/pkg/kafka"
)

const loadProbeEventType = "kafka.load_probe"

type loadEvent struct {
	EventID       string      `json:"event_id"`
	EventType     string      `json:"event_type"`
	OccurredAt    time.Time   `json:"occurred_at"`
	SchemaVersion int         `json:"schema_version"`
	Payload       loadPayload `json:"payload"`
}

type loadPayload struct {
	Sequence int    `json:"sequence"`
	Padding  string `json:"padding"`
}

// publishLoad queues the burst asynchronously, then waits for every callback.
func publishLoad(producer *kafka.Producer, options runOptions, results *resultMetrics) error {
	var callbacks sync.WaitGroup
	padding := strings.Repeat("x", options.payloadBytes)

	var ticker *time.Ticker
	if options.rateLimit > 0 {
		ticker = time.NewTicker(time.Second / time.Duration(options.rateLimit))
		defer ticker.Stop()
	}

	for sequence := 0; sequence < options.count; sequence++ {
		if ticker != nil {
			<-ticker.C
		}
		record, err := newLoadRecord(options.keyMode, sequence, padding)
		if err != nil {
			producer.Close()
			callbacks.Wait()
			return err
		}
		callbacks.Add(1)
		producer.ProduceAsync(context.Background(), record, func(record *kgo.Record, err error) {
			defer callbacks.Done()
			results.recordCompleted(record, err)
		})
	}

	flushContext, cancel := context.WithTimeout(context.Background(), options.flushTimeout)
	err := producer.Flush(flushContext)
	cancel()
	if err != nil {
		// Closing fails any records that cannot finish so their callbacks can exit.
		producer.Close()
	}
	callbacks.Wait()
	return err
}

func newLoadRecord(keyMode string, sequence int, padding string) (*kgo.Record, error) {
	key, err := loadKey(keyMode, sequence)
	if err != nil {
		return nil, err
	}
	value, err := json.Marshal(loadEvent{
		EventID:       uuid.NewString(),
		EventType:     loadProbeEventType,
		OccurredAt:    time.Now().UTC(),
		SchemaVersion: 1,
		Payload: loadPayload{
			Sequence: sequence,
			Padding:  padding,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("marshal load record %d: %w", sequence, err)
	}
	return &kgo.Record{
		Key:   key,
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "content-type", Value: []byte("application/json")},
			{Key: "event-type", Value: []byte(loadProbeEventType)},
		},
	}, nil
}

func loadKey(mode string, sequence int) ([]byte, error) {
	switch mode {
	case "none":
		return nil, nil
	case "same":
		return []byte("task-42"), nil
	case "tasks":
		return []byte(fmt.Sprintf("task-%02d", sequence%100)), nil
	default:
		return nil, fmt.Errorf("unknown key mode %q", mode)
	}
}
