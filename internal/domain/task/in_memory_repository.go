package task

import (
	"context"
	"sync"
	"time"
)

// InMemoryTaskRepository is a thread-safe in-memory implementation of task.Repository.
// It stores deep-copied aggregate snapshots to accurately mimic relational persistence,
// including optimistic concurrency locking and aggregate reconstitution without false event emission.
type InMemoryTaskRepository struct {
	mutex sync.RWMutex
	tasks map[int64]*TaskSnapshot
}

// TaskSnapshot stores raw persisted data to ensure aggregate state isolation.
type TaskSnapshot struct {
	id          int64
	userID      int64
	title       string
	description string
	status      string
	priority    string
	subtasks    []SubtaskSnapshot
	version     int64
}

type SubtaskSnapshot struct {
	id     int64
	title  string
	isDone bool
}

// NewInMemoryTaskRepository creates an initialized InMemoryTaskRepository.
func NewInMemoryTaskRepository() *InMemoryTaskRepository {
	return &InMemoryTaskRepository{
		tasks: make(map[int64]*TaskSnapshot),
	}
}

var _ Repository = (*InMemoryTaskRepository)(nil)

func (repo *InMemoryTaskRepository) FindByID(_ context.Context, taskID TaskID, userID UserID) (*Task, error) {
	repo.mutex.RLock()
	defer repo.mutex.RUnlock()

	snapshot, exists := repo.tasks[taskID.Int64()]
	if !exists || snapshot.userID != userID.Int64() {
		return nil, ErrNotFound
	}

	return repo.reconstituteFromSnapshot(snapshot)
}

func (repo *InMemoryTaskRepository) FindAllByUserID(_ context.Context, userID UserID) ([]*Task, error) {
	repo.mutex.RLock()
	defer repo.mutex.RUnlock()

	var result []*Task
	for _, snapshot := range repo.tasks {
		if snapshot.userID == userID.Int64() {
			aggregate, err := repo.reconstituteFromSnapshot(snapshot)
			if err != nil {
				return nil, err
			}
			result = append(result, aggregate)
		}
	}
	return result, nil
}

func (repo *InMemoryTaskRepository) Save(_ context.Context, aggregate *Task) error {
	repo.mutex.Lock()
	defer repo.mutex.Unlock()

	existing, exists := repo.tasks[aggregate.ID().Int64()]
	if exists {
		// Optimistic concurrency control check:
		// Stored version must equal aggregate version - 1 (or current version before mutation)
		if existing.version >= aggregate.Version() {
			return ErrOptimisticLockConflict
		}
	}

	// Capture deep snapshot of aggregate state
	subtaskSnapshots := make([]SubtaskSnapshot, 0, len(aggregate.subtasks))
	for _, child := range aggregate.subtasks {
		subtaskSnapshots = append(subtaskSnapshots, SubtaskSnapshot{
			id:     child.ID().Int64(),
			title:  child.Title().String(),
			isDone: child.IsDone(),
		})
	}

	repo.tasks[aggregate.ID().Int64()] = &TaskSnapshot{
		id:          aggregate.ID().Int64(),
		userID:      aggregate.UserID().Int64(),
		title:       aggregate.Title().String(),
		description: aggregate.Description().String(),
		status:      aggregate.Status().String(),
		priority:    aggregate.Priority().String(),
		subtasks:    subtaskSnapshots,
		version:     aggregate.Version(),
	}

	return nil
}

func (repo *InMemoryTaskRepository) Delete(_ context.Context, taskID TaskID, userID UserID) error {
	repo.mutex.Lock()
	defer repo.mutex.Unlock()

	snapshot, exists := repo.tasks[taskID.Int64()]
	if !exists || snapshot.userID != userID.Int64() {
		return ErrNotFound
	}

	delete(repo.tasks, taskID.Int64())
	return nil
}

func (repo *InMemoryTaskRepository) reconstituteFromSnapshot(snapshot *TaskSnapshot) (*Task, error) {
	taskID, err := NewTaskID(snapshot.id)
	if err != nil {
		return nil, err
	}
	userID, err := NewUserID(snapshot.userID)
	if err != nil {
		return nil, err
	}
	title, err := NewTaskTitle(snapshot.title)
	if err != nil {
		return nil, err
	}
	desc, err := NewTaskDescription(snapshot.description)
	if err != nil {
		return nil, err
	}
	status, err := ParseTaskStatus(snapshot.status)
	if err != nil {
		return nil, err
	}
	priority, err := ParseTaskPriority(snapshot.priority)
	if err != nil {
		return nil, err
	}

	reconstitutedSubtasks := make([]*Subtask, 0, len(snapshot.subtasks))
	for _, childSnapshot := range snapshot.subtasks {
		subID, subErr := NewSubtaskID(childSnapshot.id)
		if subErr != nil {
			return nil, subErr
		}
		subTitle, titleErr := NewTaskTitle(childSnapshot.title)
		if titleErr != nil {
			return nil, titleErr
		}
		reconstitutedSubtasks = append(reconstitutedSubtasks, ReconstituteSubtask(subID, subTitle, childSnapshot.isDone))
	}

	// ReconstituteTask restores the aggregate with zero staged events
	return ReconstituteTask(
		taskID,
		userID,
		title,
		desc,
		status,
		priority,
		reconstitutedSubtasks,
		snapshot.version,
		time.Time{},
		time.Time{},
	), nil
}
