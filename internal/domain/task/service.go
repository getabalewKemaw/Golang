package task

// Constants defining domain-level business policies:
const (
	// MaxConcurrentHighPriorityTasks is the maximum number of high or urgent priority tasks
	// a user may have concurrently in non-terminal (Pending / InProgress) status.
	MaxConcurrentHighPriorityTasks = 5
)

// TaskAssignmentPolicy is a stateless domain service that enforces cross-aggregate business rules
// for assigning tasks to users and preventing workload exhaustion.
//
// Unlike an Application Service, this service contains ZERO infrastructure dependencies (no SQL, HTTP, or logging).
// It acts as a pure domain rule calculator across multiple Task aggregates.
type TaskAssignmentPolicy struct{}

// NewTaskAssignmentPolicy creates a new TaskAssignmentPolicy domain service.
func NewTaskAssignmentPolicy() *TaskAssignmentPolicy {
	return &TaskAssignmentPolicy{}
}

// CanAssign checks if targetTask can legally be assigned to a user, given their existing workload.
//
// Invariants:
//   - Low and Medium priority tasks do not impact or exceed high-priority capacity limits.
//   - High and Urgent priority tasks require that the user has fewer than 5 active (non-terminal)
//     high or urgent tasks.
//   - Completed or Cancelled tasks do not count towards the workload cap.
func (policy *TaskAssignmentPolicy) CanAssign(targetTask *Task, existingUserTasks []*Task) error {
	if targetTask == nil {
		return ErrInvalidID
	}
	// Low and Medium priority tasks are never blocked by high-priority capacity caps.
	if targetTask.Priority() != PriorityHigh && targetTask.Priority() != PriorityUrgent {
		return nil
	}
	activeHighPriorityCount := 0
	for _, existing := range existingUserTasks {
		if existing == nil {
			continue
		}
		// If it's the exact same task being re-evaluated, skip it to avoid double-counting
		if existing.ID() == targetTask.ID() {
			continue
		}
		// Completed and Cancelled tasks are terminal and do not consume active cognitive capacity
		if existing.Status().IsTerminal() {
			continue
		}
		// Count existing high or urgent tasks
		if existing.Priority() == PriorityHigh || existing.Priority() == PriorityUrgent {
			activeHighPriorityCount++
		}
	}

	if activeHighPriorityCount >= MaxConcurrentHighPriorityTasks {
		return ErrUserWorkloadCapExceeded
	}

	return nil
}

// AssignTask evaluates the capacity policy and, if permitted, mutates the target task aggregate.
func (policy *TaskAssignmentPolicy) AssignTask(
	targetTask *Task,
	newUserID UserID,
	existingUserTasks []*Task,
) error {
	if err := policy.CanAssign(targetTask, existingUserTasks); err != nil {
		return err
	}
	return targetTask.AssignTo(newUserID)
}
