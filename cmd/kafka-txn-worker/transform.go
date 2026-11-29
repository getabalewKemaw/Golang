package main

import (
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"task-manager/internal/events"
)

type transformedPayload struct {
	SourceEventID   string    `json:"source_event_id"`
	SourceEventType string    `json:"source_event_type"`
	SourceTopic     string    `json:"source_topic"`
	SourcePartition int32     `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
	TransformedAt   time.Time `json:"transformed_at"`
	OriginalPayload any       `json:"original_payload"`
}

func transformRecord(input *kgo.Record, outputTopic string) (*kgo.Record, error) {
	envelope, err := events.Decode(input.Value)
	if err != nil {
		return nil, fmt.Errorf("decode input event at %s[%d] offset %d: %w", input.Topic, input.Partition, input.Offset, err)
	}
	transformedAt := time.Now().UTC()
	transformed := events.Envelope{
		EventID:       envelope.EventID,
		EventType:     "task.transformed",
		OccurredAt:    transformedAt,
		SchemaVersion: envelope.SchemaVersion,
		Payload: transformedPayload{
			SourceEventID:   envelope.EventID,
			SourceEventType: envelope.EventType,
			SourceTopic:     input.Topic,
			SourcePartition: input.Partition,
			SourceOffset:    input.Offset,
			TransformedAt:   transformedAt,
			OriginalPayload: envelope.Payload,
		},
	}
	value, err := events.Marshal(transformed)
	if err != nil {
		return nil, err
	}
	headers := make([]kgo.RecordHeader, 0, len(input.Headers)+4)
	for _, header := range input.Headers {
		if header.Key == "event-type" {
			continue
		}
		headers = append(headers, kgo.RecordHeader{Key: header.Key, Value: append([]byte(nil), header.Value...)})
	}
	headers = append(headers,
		kgo.RecordHeader{Key: "event-type", Value: []byte(transformed.EventType)},
		kgo.RecordHeader{Key: "source-topic", Value: []byte(input.Topic)},
		kgo.RecordHeader{Key: "source-partition", Value: []byte(fmt.Sprintf("%d", input.Partition))},
		kgo.RecordHeader{Key: "source-offset", Value: []byte(fmt.Sprintf("%d", input.Offset))},
	)
	return &kgo.Record{
		Topic:   outputTopic,
		Key:     append([]byte(nil), input.Key...),
		Value:   value,
		Headers: headers,
	}, nil
}
