package task

import (
	"time"
)

// -----------------------------------------------------------------------------
// Task (Aggregate Root)
// -----------------------------------------------------------------------------

// Task represents the Aggregate Root of the Task Management boundary.
//
// Aggregate Root Responsibilities:
//   - Boundary: Encloses Task identity, Value Objects, and []Subtask child entities.
//   - Invariant Protection: Guarantees business consistency across all sub-components.
//   - Gatekeeper: External code interacts exclusively through Task methods. Subtasks
//     cannot be mutated directly from outside this aggregate.
//   - Concurrency & Versioning: Automatically increments version on every mutation.
//   - Domain Events: Records historical business facts when state transitions succeed.
//   - Domain Events: Records historical business facts when state transitions succeed.
type Task struct {
	id           TaskID
	userID       UserID
	title        TaskTitle
	description  TaskDescription
	status       TaskStatus
	priority     TaskPriority
	subtasks     []*Subtask
	domainEvents []DomainEvent
	version      int64
	createdAt    time.Time
	updatedAt    time.Time
}

// NewTask initializes a brand-new Task aggregate root in pending status with version 1
// and records a TaskCreatedEvent.
func NewTask(
	identifier TaskID,
	ownerIdentifier UserID,
	title TaskTitle,
	description TaskDescription,
	priority TaskPriority,
) *Task {
	now := time.Now().UTC()
	task := &Task{
		id:           identifier,
		userID:       ownerIdentifier,
		title:        title,
		description:  description,
		status:       StatusPending,
		priority:     priority,
		subtasks:     make([]*Subtask, 0),
		domainEvents: make([]DomainEvent, 0),
		version:      1,
		createdAt:    now,
		updatedAt:    now,
	}

	task.recordEvent(NewTaskCreatedEvent(identifier, ownerIdentifier, title, priority))
	return task
}

// ReconstituteTask restores a persisted Task aggregate root from storage without re-triggering creation invariants or events.
func ReconstituteTask(
	identifier TaskID,
	ownerIdentifier UserID,
	title TaskTitle,
	description TaskDescription,
	status TaskStatus,
	priority TaskPriority,
	subtasks []*Subtask,
	version int64,
	createdAt time.Time,
	updatedAt time.Time,
) *Task {
	return &Task{
		id:           identifier,
		userID:       ownerIdentifier,
		title:        title,
		description:  description,
		status:       status,
		priority:     priority,
		subtasks:     subtasks,
		domainEvents: make([]DomainEvent, 0),
		version:      version,
		createdAt:    createdAt,
		updatedAt:    updatedAt,
	}
}

// Read-only getters maintaining encapsulation:

func (task *Task) ID() TaskID {
	return task.id
}

func (task *Task) UserID() UserID {
	return task.userID
}

func (task *Task) Title() TaskTitle {
	return task.title
}

func (task *Task) Description() TaskDescription {
	return task.description
}

func (task *Task) Status() TaskStatus {
	return task.status
}

func (task *Task) Priority() TaskPriority {
	return task.priority
}

func (task *Task) Version() int64 {
	return task.version
}

func (task *Task) CreatedAt() time.Time {
	return task.createdAt
}

func (task *Task) UpdatedAt() time.Time {
	return task.updatedAt
}

// Subtasks returns a slice of VALUE COPIES ([]Subtask) rather than pointer copies ([]*Subtask).
// This eliminates the pointer encapsulation leak: external callers cannot mutate internal
// subtasks by tampering with the returned elements.
func (task *Task) Subtasks() []Subtask {
	subtasksCopy := make([]Subtask, len(task.subtasks))
	for index, child := range task.subtasks {
		subtasksCopy[index] = *child
	}
	return subtasksCopy
}

// TotalSubtaskCount returns the total number of subtasks in the aggregate.
func (task *Task) TotalSubtaskCount() int {
	return len(task.subtasks)
}

// PendingSubtaskCount returns the count of unfinished subtasks.
func (task *Task) PendingSubtaskCount() int {
	count := 0
	for _, child := range task.subtasks {
		if !child.IsDone() {
			count++
		}
	}
	return count
}

// HasPendingSubtasks checks if any subtask remains incomplete.
func (task *Task) HasPendingSubtasks() bool {
	return task.PendingSubtaskCount() > 0
}

// -----------------------------------------------------------------------------
// Domain Events Infrastructure on the Aggregate Root
// -----------------------------------------------------------------------------

// Events returns a defensive copy of all uncommitted domain events recorded by this aggregate.
func (task *Task) Events() []DomainEvent {
	eventsCopy := make([]DomainEvent, len(task.domainEvents))
	copy(eventsCopy, task.domainEvents)
	return eventsCopy
}

// ClearEvents clears the staged domain events queue after persistence/dispatching.
func (task *Task) ClearEvents() {
	task.domainEvents = make([]DomainEvent, 0)
}

func (task *Task) recordEvent(event DomainEvent) {
	task.domainEvents = append(task.domainEvents, event)
}

// -----------------------------------------------------------------------------
// Invariant-Guarded Aggregate Root Methods
// -----------------------------------------------------------------------------

// AddSubtask adds a child checklist item to this aggregate.
// Invariants:
// - Cannot add subtask to a Completed or Cancelled task.
// - Aggregate cannot exceed 20 subtasks.
func (task *Task) AddSubtask(subtaskIdentifier SubtaskID, subtaskTitle TaskTitle) error {
	if task.status == StatusCompleted {
		return ErrTaskAlreadyCompleted
	}
	if task.status == StatusCancelled {
		return ErrTaskAlreadyCancelled
	}
	if len(task.subtasks) >= 20 {
		return ErrMaxSubtasksReached
	}

	newChild := NewSubtask(subtaskIdentifier, subtaskTitle)
	task.subtasks = append(task.subtasks, newChild)
	task.markUpdated()
	return nil
}

// CompleteSubtask marks a specific subtask within the aggregate as completed.
func (task *Task) CompleteSubtask(subtaskIdentifier SubtaskID) error {
	if task.status == StatusCompleted {
		return ErrTaskAlreadyCompleted
	}
	if task.status == StatusCancelled {
		return ErrTaskAlreadyCancelled
	}

	subtask, err := task.findSubtask(subtaskIdentifier)
	if err != nil {
		return err
	}

	subtask.MarkDone()
	task.markUpdated()
	task.recordEvent(NewSubtaskCompletedEvent(task.id, subtaskIdentifier))
	return nil
}

// ReopenSubtask marks a specific subtask within the aggregate back to pending.
func (task *Task) ReopenSubtask(subtaskIdentifier SubtaskID) error {
	if task.status == StatusCompleted {
		return ErrTaskAlreadyCompleted
	}
	if task.status == StatusCancelled {
		return ErrTaskAlreadyCancelled
	}

	subtask, err := task.findSubtask(subtaskIdentifier)
	if err != nil {
		return err
	}

	subtask.MarkPending()
	task.markUpdated()
	return nil
}

// RemoveSubtask removes a child subtask by ID from the aggregate.
// Production safe: shifts elements and zeroes the tail pointer to avoid GC memory leaks.
func (task *Task) RemoveSubtask(subtaskIdentifier SubtaskID) error {
	if task.status == StatusCompleted {
		return ErrTaskAlreadyCompleted
	}
	if task.status == StatusCancelled {
		return ErrTaskAlreadyCancelled
	}

	for index, child := range task.subtasks {
		if child.ID() == subtaskIdentifier {
			copy(task.subtasks[index:], task.subtasks[index+1:])
			task.subtasks[len(task.subtasks)-1] = nil // Zero out tail pointer for GC
			task.subtasks = task.subtasks[:len(task.subtasks)-1]
			task.markUpdated()
			return nil
		}
	}
	return ErrSubtaskNotFound
}

// StartProgress moves the task from Pending to InProgress.
func (task *Task) StartProgress() error {
	if !task.status.CanTransitionTo(StatusInProgress) {
		return ErrInvalidStateTransition
	}
	task.status = StatusInProgress
	task.markUpdated()
	return nil
}

// Complete transitions the task to Completed.
// Invariants:
// - Cannot complete task if state machine disallows it (e.g. from Cancelled or already Completed).
// - Cannot complete task if ANY child subtask is still pending.
// - Successfully completing records a TaskCompletedEvent.
func (task *Task) Complete() error {
	if task.status == StatusCompleted {
		return ErrTaskAlreadyCompleted
	}
	if !task.status.CanTransitionTo(StatusCompleted) {
		return ErrInvalidStateTransition
	}
	if task.HasPendingSubtasks() {
		return ErrPendingSubtasksExist
	}

	task.status = StatusCompleted
	task.markUpdated()
	task.recordEvent(NewTaskCompletedEvent(task.id, task.userID, task.version))
	return nil
}

// Cancel terminates the task lifecycle and records a TaskCancelledEvent.
func (task *Task) Cancel() error {
	if task.status == StatusCancelled {
		return ErrTaskAlreadyCancelled
	}
	if !task.status.CanTransitionTo(StatusCancelled) {
		return ErrInvalidStateTransition
	}

	task.status = StatusCancelled
	task.markUpdated()
	task.recordEvent(NewTaskCancelledEvent(task.id, task.userID))
	return nil
}

// UpdateContent updates the title and description of the task.
func (task *Task) UpdateContent(newTitle TaskTitle, newDescription TaskDescription) error {
	if task.status.IsTerminal() {
		if task.status == StatusCompleted {
			return ErrTaskAlreadyCompleted
		}
		return ErrTaskAlreadyCancelled
	}

	task.title = newTitle
	task.description = newDescription
	task.markUpdated()
	return nil
}

// ChangePriority updates the task priority.
func (task *Task) ChangePriority(newPriority TaskPriority) error {
	if task.status.IsTerminal() {
		if task.status == StatusCompleted {
			return ErrTaskAlreadyCompleted
		}
		return ErrTaskAlreadyCancelled
	}

	task.priority = newPriority
	task.markUpdated()
	return nil
}

// AssignTo reassigns the task aggregate to a new user owner.
// Invariants:
// - Cannot reassign a completed or cancelled task.
// - Reassigning to the same user is a no-op.
// - Records a TaskAssignedEvent upon successful reassignment.
func (task *Task) AssignTo(newUserID UserID) error {
	if task.status.IsTerminal() {
		if task.status == StatusCompleted {
			return ErrTaskAlreadyCompleted
		}
		return ErrTaskAlreadyCancelled
	}

	if task.userID == newUserID {
		return nil
	}

	previousUser := task.userID
	task.userID = newUserID
	task.markUpdated()
	task.recordEvent(NewTaskAssignedEvent(task.id, previousUser, newUserID))
	return nil
}

// markUpdated bumps the optimistic locking version and refreshes the modification timestamp.
func (task *Task) markUpdated() {
	task.version++
	task.updatedAt = time.Now().UTC()
}

func (task *Task) findSubtask(identifier SubtaskID) (*Subtask, error) {
	for _, child := range task.subtasks {
		if child.ID() == identifier {
			return child, nil
		}
	}
	return nil, ErrSubtaskNotFound
}
