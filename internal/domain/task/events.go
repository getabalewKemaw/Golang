package task

import (
	"time"
)

// DomainEvent is the common contract implemented by all business domain events.
type DomainEvent interface {
	EventName() string
	OccurredAt() time.Time
}

// -----------------------------------------------------------------------------
// Concrete Domain Events (Immutable Records of Facts)
// -----------------------------------------------------------------------------

// TaskCreatedEvent records the birth of a new Task aggregate.
type TaskCreatedEvent struct {
	taskID     TaskID
	userID     UserID
	title      TaskTitle
	priority   TaskPriority
	occurredAt time.Time
}

func NewTaskCreatedEvent(taskID TaskID, userID UserID, title TaskTitle, priority TaskPriority) TaskCreatedEvent {
	return TaskCreatedEvent{
		taskID:     taskID,
		userID:     userID,
		title:      title,
		priority:   priority,
		occurredAt: time.Now().UTC(),
	}
}

func (event TaskCreatedEvent) EventName() string      { return "task.created" }
func (event TaskCreatedEvent) OccurredAt() time.Time  { return event.occurredAt }
func (event TaskCreatedEvent) TaskID() TaskID         { return event.taskID }
func (event TaskCreatedEvent) UserID() UserID         { return event.userID }
func (event TaskCreatedEvent) Title() TaskTitle       { return event.title }
func (event TaskCreatedEvent) Priority() TaskPriority { return event.priority }

// TaskCompletedEvent records that a Task successfully satisfied all completion rules.
type TaskCompletedEvent struct {
	taskID     TaskID
	userID     UserID
	version    int64
	occurredAt time.Time
}

func NewTaskCompletedEvent(taskID TaskID, userID UserID, version int64) TaskCompletedEvent {
	return TaskCompletedEvent{
		taskID:     taskID,
		userID:     userID,
		version:    version,
		occurredAt: time.Now().UTC(),
	}
}

func (event TaskCompletedEvent) EventName() string     { return "task.completed" }
func (event TaskCompletedEvent) OccurredAt() time.Time { return event.occurredAt }
func (event TaskCompletedEvent) TaskID() TaskID        { return event.taskID }
func (event TaskCompletedEvent) UserID() UserID        { return event.userID }
func (event TaskCompletedEvent) Version() int64        { return event.version }

// SubtaskCompletedEvent records the completion of a child checklist item within a task.
type SubtaskCompletedEvent struct {
	taskID     TaskID
	subtaskID  SubtaskID
	occurredAt time.Time
}

func NewSubtaskCompletedEvent(taskID TaskID, subtaskID SubtaskID) SubtaskCompletedEvent {
	return SubtaskCompletedEvent{
		taskID:     taskID,
		subtaskID:  subtaskID,
		occurredAt: time.Now().UTC(),
	}
}

func (event SubtaskCompletedEvent) EventName() string     { return "task.subtask_completed" }
func (event SubtaskCompletedEvent) OccurredAt() time.Time { return event.occurredAt }
func (event SubtaskCompletedEvent) TaskID() TaskID        { return event.taskID }
func (event SubtaskCompletedEvent) SubtaskID() SubtaskID  { return event.subtaskID }

// TaskCancelledEvent records that a Task was terminated.
type TaskCancelledEvent struct {
	taskID     TaskID
	userID     UserID
	occurredAt time.Time
}

func NewTaskCancelledEvent(taskID TaskID, userID UserID) TaskCancelledEvent {
	return TaskCancelledEvent{
		taskID:     taskID,
		userID:     userID,
		occurredAt: time.Now().UTC(),
	}
}

func (event TaskCancelledEvent) EventName() string     { return "task.cancelled" }
func (event TaskCancelledEvent) OccurredAt() time.Time { return event.occurredAt }
func (event TaskCancelledEvent) TaskID() TaskID        { return event.taskID }
func (event TaskCancelledEvent) UserID() UserID        { return event.userID }

// TaskAssignedEvent records that a Task was assigned or reassigned to a user.
type TaskAssignedEvent struct {
	taskID         TaskID
	previousUserID UserID
	newUserID      UserID
	occurredAt     time.Time
}

func NewTaskAssignedEvent(taskID TaskID, previousUserID UserID, newUserID UserID) TaskAssignedEvent {
	return TaskAssignedEvent{
		taskID:         taskID,
		previousUserID: previousUserID,
		newUserID:      newUserID,
		occurredAt:     time.Now().UTC(),
	}
}

func (event TaskAssignedEvent) EventName() string      { return "task.assigned" }
func (event TaskAssignedEvent) OccurredAt() time.Time  { return event.occurredAt }
func (event TaskAssignedEvent) TaskID() TaskID         { return event.taskID }
func (event TaskAssignedEvent) PreviousUserID() UserID { return event.previousUserID }
func (event TaskAssignedEvent) NewUserID() UserID      { return event.newUserID }
