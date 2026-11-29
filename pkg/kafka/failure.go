package kafka

import (
	"errors"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	RetryAttemptHeader = "retry-attempt"
	RetryAfterHeader   = "retry-after-unix-ms"
)

// RetryableError marks a handler failure as safe to try again later.
type RetryableError struct{ Err error }

func (failure *RetryableError) Error() string { return failure.Err.Error() }
func (failure *RetryableError) Unwrap() error { return failure.Err }

// Retryable wraps err to tell the consumer's failure policy to retry it.
func Retryable(err error) error { return &RetryableError{Err: err} }

// IsRetryable reports whether err was explicitly marked for retry.
func IsRetryable(err error) bool {
	var retryable *RetryableError
	return errors.As(err, &retryable)
}

// RetrySettings controls the topics and delay limits for a consumer retry flow.
type RetrySettings struct {
	RetryTopic string
	DLTTopic   string
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

// FailureEnvelope preserves a failed event and its original Kafka location.
type FailureEnvelope struct {
	SourceTopic     string             `json:"source_topic"`
	SourcePartition int32              `json:"source_partition"`
	SourceOffset    int64              `json:"source_offset"`
	EventID         string             `json:"event_id"`
	EventType       string             `json:"event_type"`
	Attempts        int                `json:"attempts"`
	Error           string             `json:"error"`
	FailedAt        time.Time          `json:"failed_at"`
	OriginalKey     []byte             `json:"original_key,omitempty"`
	OriginalHeaders []kgo.RecordHeader `json:"original_headers,omitempty"`
	OriginalValue   []byte             `json:"original_value"`
}
