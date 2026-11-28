package events

import "context"

type TaskCreatedPublisher interface {
	PublishTaskCreated(ctx context.Context, envelope Envelope, taskID int64) error
}
