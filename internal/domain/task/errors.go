package task

import "errors"

// Pure domain errors for value object validation and business constraints.
// These errors have zero dependencies on HTTP transport or database drivers.
var (
	ErrInvalidID                 = errors.New("identifier must be a positive integer greater than zero")
	ErrEmptyTitle                = errors.New("task title cannot be empty or contain only whitespace")
	ErrTitleTooLong              = errors.New("task title cannot exceed 100 characters")
	ErrDescriptionTooLong        = errors.New("task description cannot exceed 1000 characters")
	ErrInvalidPriority           = errors.New("invalid task priority: must be low, medium, high, or urgent")
	ErrInvalidStatus             = errors.New("invalid task status: must be pending, in_progress, completed, or cancelled")
	ErrInvalidStateTransition    = errors.New("invalid state transition: operation violates the task lifecycle state machine")
	ErrTaskAlreadyCompleted      = errors.New("cannot modify or transition a task that is already completed")
	ErrTaskAlreadyCancelled      = errors.New("cannot modify or transition a task that is already cancelled")
	ErrPendingSubtasksExist      = errors.New("cannot complete task while incomplete subtasks remain")
	ErrSubtaskNotFound           = errors.New("subtask with specified identifier was not found in aggregate")
	ErrMaxSubtasksReached        = errors.New("cannot add subtask: aggregate has reached the maximum limit of 20 subtasks")
	ErrUrgentRequiresNearDue     = errors.New("urgent tasks must have a due date within 48 hours")
	ErrUrgentRequiresExplanation = errors.New("urgent tasks must provide a non-empty description justification")
	ErrInvalidTemplate           = errors.New("invalid task template: must be general, bug_report, or feature_release")
	ErrUserWorkloadCapExceeded   = errors.New("user has reached maximum concurrent high-priority task capacity")
	ErrNotFound                  = errors.New("task not found in repository")
	ErrOptimisticLockConflict    = errors.New("task was modified by another transaction; reload and try again")
)
