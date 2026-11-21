package task

import (
	"strings"
	"unicode/utf8"
)

// -----------------------------------------------------------------------------
// Strongly-Typed Identifiers (Compile-Time Type Safety)
// -----------------------------------------------------------------------------

type TaskID int64
type UserID int64
type SubtaskID int64

func (id TaskID) Int64() int64    { return int64(id) }
func (id UserID) Int64() int64    { return int64(id) }
func (id SubtaskID) Int64() int64 { return int64(id) }

func NewTaskID(rawValue int64) (TaskID, error) {
	if rawValue <= 0 {
		return 0, ErrInvalidID
	}
	return TaskID(rawValue), nil
}

func NewUserID(rawValue int64) (UserID, error) {
	if rawValue <= 0 {
		return 0, ErrInvalidID
	}
	return UserID(rawValue), nil
}

func NewSubtaskID(rawValue int64) (SubtaskID, error) {
	if rawValue <= 0 {
		return 0, ErrInvalidID
	}
	return SubtaskID(rawValue), nil
}

// -----------------------------------------------------------------------------
// TaskTitle (Self-Validating String)
// -----------------------------------------------------------------------------

type TaskTitle string

func NewTaskTitle(rawTitle string) (TaskTitle, error) {
	trimmedTitle := strings.TrimSpace(rawTitle)
	runeCount := utf8.RuneCountInString(trimmedTitle)
	if runeCount == 0 {
		return "", ErrEmptyTitle
	}
	if runeCount > 100 {
		return "", ErrTitleTooLong
	}
	return TaskTitle(trimmedTitle), nil
}

func (title TaskTitle) String() string {
	return string(title)
}

// -----------------------------------------------------------------------------
// TaskDescription (Self-Validating String)
// -----------------------------------------------------------------------------

type TaskDescription string

func NewTaskDescription(rawDescription string) (TaskDescription, error) {
	trimmedDescription := strings.TrimSpace(rawDescription)
	if utf8.RuneCountInString(trimmedDescription) > 1000 {
		return "", ErrDescriptionTooLong
	}
	return TaskDescription(trimmedDescription), nil
}

func (description TaskDescription) String() string {
	return string(description)
}

func (description TaskDescription) IsEmpty() bool {
	return len(description) == 0
}

// -----------------------------------------------------------------------------
// TaskPriority (Value Object with Behavioral Logic)
// -----------------------------------------------------------------------------

type TaskPriority string

const (
	PriorityLow    TaskPriority = "low"
	PriorityMedium TaskPriority = "medium"
	PriorityHigh   TaskPriority = "high"
	PriorityUrgent TaskPriority = "urgent"
)

func ParseTaskPriority(rawPriority string) (TaskPriority, error) {
	switch strings.ToLower(strings.TrimSpace(rawPriority)) {
	case "low":
		return PriorityLow, nil
	case "medium":
		return PriorityMedium, nil
	case "high":
		return PriorityHigh, nil
	case "urgent":
		return PriorityUrgent, nil
	default:
		return "", ErrInvalidPriority
	}
}

func (priority TaskPriority) String() string {
	return string(priority)
}

func (priority TaskPriority) Weight() int {
	switch priority {
	case PriorityLow:
		return 1
	case PriorityMedium:
		return 2
	case PriorityHigh:
		return 3
	case PriorityUrgent:
		return 4
	default:
		return 0
	}
}

func (priority TaskPriority) IsUrgent() bool {
	return priority == PriorityUrgent
}

func (priority TaskPriority) IsHigherThan(otherPriority TaskPriority) bool {
	return priority.Weight() > otherPriority.Weight()
}

// -----------------------------------------------------------------------------
// TaskStatus (Lifecycle State Machine)
// -----------------------------------------------------------------------------

type TaskStatus string

const (
	StatusPending    TaskStatus = "pending"
	StatusInProgress TaskStatus = "in_progress"
	StatusCompleted  TaskStatus = "completed"
	StatusCancelled  TaskStatus = "cancelled"
)

func ParseTaskStatus(rawStatus string) (TaskStatus, error) {
	switch strings.ToLower(strings.TrimSpace(rawStatus)) {
	case "pending":
		return StatusPending, nil
	case "in_progress":
		return StatusInProgress, nil
	case "completed":
		return StatusCompleted, nil
	case "cancelled":
		return StatusCancelled, nil
	default:
		return "", ErrInvalidStatus
	}
}

func (status TaskStatus) String() string {
	return string(status)
}

func (status TaskStatus) IsTerminal() bool {
	return status == StatusCompleted || status == StatusCancelled
}

func (status TaskStatus) IsValid() bool {
	return status == StatusPending || status == StatusInProgress || status == StatusCompleted || status == StatusCancelled
}

// CanTransitionTo enforces the business lifecycle state machine:
// - Zero/invalid values cannot transition.
// - Completed & Cancelled are strictly terminal (non-reentrant).
// - Pending    -> InProgress, Cancelled
// - InProgress -> Completed, Cancelled, Pending (paused)
func (status TaskStatus) CanTransitionTo(targetStatus TaskStatus) bool {
	if !status.IsValid() || !targetStatus.IsValid() {
		return false
	}
	if status.IsTerminal() {
		return false
	}

	switch status {
	case StatusPending:
		return targetStatus == StatusInProgress || targetStatus == StatusCancelled
	case StatusInProgress:
		return targetStatus == StatusCompleted || targetStatus == StatusCancelled || targetStatus == StatusPending
	default:
		return false
	}
}
