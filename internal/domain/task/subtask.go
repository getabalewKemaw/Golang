package task

// -----------------------------------------------------------------------------
// Subtask (Child Entity)
// -----------------------------------------------------------------------------

// Subtask represents a discrete, actionable checklist item within a Task aggregate.
//
// Entity characteristics:
// - Identity: Distinctly identified by SubtaskID.
// - Lifecycle: Created as pending, can be marked done/pending, or renamed.
// - Equality: Two Subtasks with identical titles are DIFFERENT if their IDs differ.
// - Mutability: State can mutate over time while its SubtaskID remains constant.
type Subtask struct {
	id     SubtaskID
	title  TaskTitle
	isDone bool
}

// NewSubtask constructs a new Subtask entity with pending (isDone = false) status.
func NewSubtask(identifier SubtaskID, title TaskTitle) *Subtask {
	return &Subtask{
		id:     identifier,
		title:  title,
		isDone: false,
	}
}

// ReconstituteSubtask restores an existing Subtask entity from persistence storage.
func ReconstituteSubtask(identifier SubtaskID, title TaskTitle, isDone bool) *Subtask {
	return &Subtask{
		id:     identifier,
		title:  title,
		isDone: isDone,
	}
}

// ID returns the unique, immutable identity of the Subtask.
func (subtask *Subtask) ID() SubtaskID {
	return subtask.id
}

// Title returns the current TaskTitle value object of the Subtask.
func (subtask *Subtask) Title() TaskTitle {
	return subtask.title
}

// IsDone checks if the Subtask has been completed.
func (subtask *Subtask) IsDone() bool {
	return subtask.isDone
}

// MarkDone transitions the subtask state to completed.
func (subtask *Subtask) MarkDone() {
	subtask.isDone = true
}

// MarkPending transitions the subtask state back to pending.
func (subtask *Subtask) MarkPending() {
	subtask.isDone = false
}

// Rename updates the subtask title while preserving its identity.
func (subtask *Subtask) Rename(newTitle TaskTitle) {
	subtask.title = newTitle
}

// Equals checks identity-based equality according to DDD entity semantics.
// Two entities are equal if and only if they share the same unique identity.
func (subtask *Subtask) Equals(otherSubtask *Subtask) bool {
	if subtask == nil || otherSubtask == nil {
		return false
	}
	return subtask.id == otherSubtask.id
}
