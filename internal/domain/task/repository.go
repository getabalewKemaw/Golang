package task

import (
	"context"
)

// Repository is the domain contract for persisting, retrieving, and removing Task aggregate roots.
// Under the Dependency Inversion Principle, this interface is owned by the domain layer.
// Implementations (e.g. PostgreSQL, Redis, In-Memory) reside in infrastructure layers or test harnesses.
type Repository interface {
	// FindByID retrieves a Task aggregate by its identifier and owner identifier.
	// Returns ErrNotFound if no task matches.
	FindByID(ctx context.Context, taskID TaskID, userID UserID) (*Task, error)

	// FindAllByUserID retrieves all Task aggregates owned by the specified user,
	// ordered by creation timestamp descending.
	FindAllByUserID(ctx context.Context, userID UserID) ([]*Task, error)

	// Save persists the complete Task aggregate root and its child Subtasks.
	// Performs an insert if new, or an optimistic concurrency update if existing.
	// Returns ErrOptimisticLockConflict if concurrent modification is detected.
	Save(ctx context.Context, aggregate *Task) error

	// Delete removes the Task aggregate and all its associated child subtasks.
	// Returns ErrNotFound if the task does not exist.
	Delete(ctx context.Context, taskID TaskID, userID UserID) error
}
