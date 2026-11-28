package events

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"task-manager/internal/models"
)

const (
	TaskCreatedType   = "task.created"
	TaskEventSchemaV1 = 1
)

// Envelope is the event contract that defines the shared language between producer and consumer.
type Envelope struct {
	EventID       string    `json:"event_id"`
	EventType     string    `json:"event_type"`
	OccurredAt    time.Time `json:"occurred_at"`
	SchemaVersion int       `json:"schema_version"`
	Payload       any       `json:"payload"`
}

type TaskCreatedPayload struct {
	TaskID int64  `json:"task_id"`
	UserID int64  `json:"user_id"`
	Title  string `json:"title"`
	Status string `json:"status"`
}

func NewTaskCreated(task *models.Task) Envelope {
	return Envelope{
		EventID:       uuid.NewString(),
		EventType:     TaskCreatedType,
		OccurredAt:    time.Now().UTC(),
		SchemaVersion: TaskEventSchemaV1,
		Payload: TaskCreatedPayload{
			TaskID: task.ID,
			UserID: task.UserID,
			Title:  task.Title,
			Status: string(task.Status),
		},
	}
}

func Marshal(envelope Envelope) ([]byte, error) {
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("marshal %s event: %w", envelope.EventType, err)
	}
	return encoded, nil
}

func Decode(encoded []byte) (Envelope, error) {
	var envelope Envelope
	if err := json.Unmarshal(encoded, &envelope); err != nil {
		return Envelope{}, fmt.Errorf("decode task event envelope: %w", err)
	}
	if envelope.EventID == "" || envelope.EventType == "" || envelope.SchemaVersion == 0 {
		return Envelope{}, fmt.Errorf("event is missing event_id, event_type, or schema_version")
	}
	return envelope, nil
}
