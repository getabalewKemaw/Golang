package services

import (
	"context"
	"fmt"
	"time"

	"task-manager/internal/domain/task"
	"task-manager/pkg/cache"
)

// EventDispatcher is an application interface for publishing staged domain events
// to message brokers, worker pools, or telemetry consumers.
type EventDispatcher interface {
	Dispatch(ctx context.Context, events []task.DomainEvent) error
}

// NoOpEventDispatcher is a default fallback event dispatcher.
type NoOpEventDispatcher struct{}

func (NoOpEventDispatcher) Dispatch(_ context.Context, _ []task.DomainEvent) error {
	return nil
}

// -----------------------------------------------------------------------------
// Application Commands & Response DTOs
// -----------------------------------------------------------------------------

type CreateTaskCommand struct {
	TaskID      int64
	UserID      int64
	Title       string
	Description string
	Priority    string
	Template    string
}

type CompleteTaskCommand struct {
	TaskID int64
	UserID int64
}

type AddSubtaskCommand struct {
	TaskID       int64
	UserID       int64
	SubtaskID    int64
	SubtaskTitle string
}

type CompleteSubtaskCommand struct {
	TaskID    int64
	UserID    int64
	SubtaskID int64
}

type AssignTaskCommand struct {
	TaskID        int64
	CurrentUserID int64
	TargetUserID  int64
}

type SubtaskDTO struct {
	ID     int64  `json:"id"`
	Title  string `json:"title"`
	IsDone bool   `json:"is_done"`
}

type TaskAggregateDTO struct {
	ID          int64        `json:"id"`
	UserID      int64        `json:"user_id"`
	Title       string       `json:"title"`
	Description string       `json:"description"`
	Status      string       `json:"status"`
	Priority    string       `json:"priority"`
	Subtasks    []SubtaskDTO `json:"subtasks"`
	Version     int64        `json:"version"`
	CreatedAt   time.Time    `json:"created_at"`
	UpdatedAt   time.Time    `json:"updated_at"`
}

// -----------------------------------------------------------------------------
// TaskApplicationService Interface & Implementation
// -----------------------------------------------------------------------------

type TaskApplicationService interface {
	CreateTask(ctx context.Context, cmd CreateTaskCommand) (*TaskAggregateDTO, error)
	GetTask(ctx context.Context, taskID, userID int64) (*TaskAggregateDTO, error)
	AddSubtask(ctx context.Context, cmd AddSubtaskCommand) (*TaskAggregateDTO, error)
	CompleteSubtask(ctx context.Context, cmd CompleteSubtaskCommand) (*TaskAggregateDTO, error)
	CompleteTask(ctx context.Context, cmd CompleteTaskCommand) (*TaskAggregateDTO, error)
	AssignTask(ctx context.Context, cmd AssignTaskCommand) (*TaskAggregateDTO, error)
}

type taskApplicationService struct {
	repository       task.Repository
	factory          *task.TaskFactory
	assignmentPolicy *task.TaskAssignmentPolicy
	dispatcher       EventDispatcher
	cacheService     cache.CacheService
}

var _ TaskApplicationService = (*taskApplicationService)(nil)

func NewTaskApplicationService(
	repository task.Repository,
	factory *task.TaskFactory,
	assignmentPolicy *task.TaskAssignmentPolicy,
	dispatcher EventDispatcher,
	cacheService cache.CacheService,
) TaskApplicationService {
	if factory == nil {
		factory = task.NewTaskFactory()
	}
	if assignmentPolicy == nil {
		assignmentPolicy = task.NewTaskAssignmentPolicy()
	}
	if dispatcher == nil {
		dispatcher = NoOpEventDispatcher{}
	}
	if cacheService == nil {
		cacheService = cache.NewNoOpCache()
	}

	return &taskApplicationService{
		repository:       repository,
		factory:          factory,
		assignmentPolicy: assignmentPolicy,
		dispatcher:       dispatcher,
		cacheService:     cacheService,
	}
}

// CreateTask orchestrates domain factory assembly, capacity policy checks,
// persistence, and staged event dispatching.
func (service *taskApplicationService) CreateTask(
	ctx context.Context,
	cmd CreateTaskCommand,
) (*TaskAggregateDTO, error) {
	taskID, err := task.NewTaskID(cmd.TaskID)
	if err != nil {
		return nil, err
	}
	userID, err := task.NewUserID(cmd.UserID)
	if err != nil {
		return nil, err
	}
	title, err := task.NewTaskTitle(cmd.Title)
	if err != nil {
		return nil, err
	}
	description, err := task.NewTaskDescription(cmd.Description)
	if err != nil {
		return nil, err
	}
	priority, err := task.ParseTaskPriority(cmd.Priority)
	if err != nil {
		return nil, err
	}
	template, err := task.ParseTaskTemplate(cmd.Template)
	if err != nil {
		return nil, err
	}

	// 1. Factory assembly (enforces creation invariants + checklist population)
	aggregate, err := service.factory.CreateWithTemplate(
		taskID,
		userID,
		title,
		description,
		priority,
		template,
		1,
	)
	if err != nil {
		return nil, err
	}

	// 2. Cross-aggregate Domain Service check (Capacity Policy)
	existingTasks, err := service.repository.FindAllByUserID(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("failed to check existing user tasks: %w", err)
	}
	if policyErr := service.assignmentPolicy.CanAssign(aggregate, existingTasks); policyErr != nil {
		return nil, policyErr
	}

	// 3. Persist Aggregate Root and its children
	if saveErr := service.repository.Save(ctx, aggregate); saveErr != nil {
		return nil, fmt.Errorf("failed to save aggregate: %w", saveErr)
	}

	// 4. Dispatch staged domain events, then clear them
	events := aggregate.Events()
	if dispatchErr := service.dispatcher.Dispatch(ctx, events); dispatchErr != nil {
		// Log dispatch failure without aborting already-committed aggregate save
		_ = dispatchErr
	}
	aggregate.ClearEvents()

	// 5. Invalidate caches
	_ = service.cacheService.Delete(ctx, fmt.Sprintf("tasks:user:%d", cmd.UserID))

	return toTaskAggregateDTO(aggregate), nil
}

func (service *taskApplicationService) GetTask(
	ctx context.Context,
	taskID, userID int64,
) (*TaskAggregateDTO, error) {
	parsedTaskID, err := task.NewTaskID(taskID)
	if err != nil {
		return nil, err
	}
	parsedUserID, err := task.NewUserID(userID)
	if err != nil {
		return nil, err
	}

	aggregate, err := service.repository.FindByID(ctx, parsedTaskID, parsedUserID)
	if err != nil {
		return nil, err
	}

	return toTaskAggregateDTO(aggregate), nil
}

func (service *taskApplicationService) AddSubtask(
	ctx context.Context,
	cmd AddSubtaskCommand,
) (*TaskAggregateDTO, error) {
	parsedTaskID, err := task.NewTaskID(cmd.TaskID)
	if err != nil {
		return nil, err
	}
	parsedUserID, err := task.NewUserID(cmd.UserID)
	if err != nil {
		return nil, err
	}
	subtaskID, err := task.NewSubtaskID(cmd.SubtaskID)
	if err != nil {
		return nil, err
	}
	subtaskTitle, err := task.NewTaskTitle(cmd.SubtaskTitle)
	if err != nil {
		return nil, err
	}

	aggregate, err := service.repository.FindByID(ctx, parsedTaskID, parsedUserID)
	if err != nil {
		return nil, err
	}

	// Mutate aggregate through gatekeeper
	if addErr := aggregate.AddSubtask(subtaskID, subtaskTitle); addErr != nil {
		return nil, addErr
	}

	if saveErr := service.repository.Save(ctx, aggregate); saveErr != nil {
		return nil, saveErr
	}

	return toTaskAggregateDTO(aggregate), nil
}

func (service *taskApplicationService) CompleteSubtask(
	ctx context.Context,
	cmd CompleteSubtaskCommand,
) (*TaskAggregateDTO, error) {
	parsedTaskID, err := task.NewTaskID(cmd.TaskID)
	if err != nil {
		return nil, err
	}
	parsedUserID, err := task.NewUserID(cmd.UserID)
	if err != nil {
		return nil, err
	}
	subtaskID, err := task.NewSubtaskID(cmd.SubtaskID)
	if err != nil {
		return nil, err
	}

	aggregate, err := service.repository.FindByID(ctx, parsedTaskID, parsedUserID)
	if err != nil {
		return nil, err
	}

	if completeErr := aggregate.CompleteSubtask(subtaskID); completeErr != nil {
		return nil, completeErr
	}

	if saveErr := service.repository.Save(ctx, aggregate); saveErr != nil {
		return nil, saveErr
	}

	_ = service.dispatcher.Dispatch(ctx, aggregate.Events())
	aggregate.ClearEvents()

	return toTaskAggregateDTO(aggregate), nil
}

func (service *taskApplicationService) CompleteTask(
	ctx context.Context,
	cmd CompleteTaskCommand,
) (*TaskAggregateDTO, error) {
	parsedTaskID, err := task.NewTaskID(cmd.TaskID)
	if err != nil {
		return nil, err
	}
	parsedUserID, err := task.NewUserID(cmd.UserID)
	if err != nil {
		return nil, err
	}

	aggregate, err := service.repository.FindByID(ctx, parsedTaskID, parsedUserID)
	if err != nil {
		return nil, err
	}

	// Advance state machine to InProgress if currently Pending
	if aggregate.Status() == task.StatusPending {
		if startErr := aggregate.StartProgress(); startErr != nil {
			return nil, startErr
		}
	}

	// Enforce invariant: cannot complete if pending subtasks exist
	if completeErr := aggregate.Complete(); completeErr != nil {
		return nil, completeErr
	}

	if saveErr := service.repository.Save(ctx, aggregate); saveErr != nil {
		return nil, saveErr
	}

	_ = service.dispatcher.Dispatch(ctx, aggregate.Events())
	aggregate.ClearEvents()

	_ = service.cacheService.Delete(ctx, fmt.Sprintf("tasks:user:%d", cmd.UserID))

	return toTaskAggregateDTO(aggregate), nil
}

func (service *taskApplicationService) AssignTask(
	ctx context.Context,
	cmd AssignTaskCommand,
) (*TaskAggregateDTO, error) {
	parsedTaskID, err := task.NewTaskID(cmd.TaskID)
	if err != nil {
		return nil, err
	}
	currentUserID, err := task.NewUserID(cmd.CurrentUserID)
	if err != nil {
		return nil, err
	}
	targetUserID, err := task.NewUserID(cmd.TargetUserID)
	if err != nil {
		return nil, err
	}

	aggregate, err := service.repository.FindByID(ctx, parsedTaskID, currentUserID)
	if err != nil {
		return nil, err
	}

	// Query target user's existing tasks for capacity policy evaluation
	targetUserTasks, err := service.repository.FindAllByUserID(ctx, targetUserID)
	if err != nil {
		return nil, fmt.Errorf("failed to load target user tasks: %w", err)
	}

	// Domain Service evaluates capacity rule and executes assignment
	if assignErr := service.assignmentPolicy.AssignTask(aggregate, targetUserID, targetUserTasks); assignErr != nil {
		return nil, assignErr
	}

	if saveErr := service.repository.Save(ctx, aggregate); saveErr != nil {
		return nil, saveErr
	}

	_ = service.dispatcher.Dispatch(ctx, aggregate.Events())
	aggregate.ClearEvents()

	_ = service.cacheService.Delete(ctx, fmt.Sprintf("tasks:user:%d", cmd.CurrentUserID))
	_ = service.cacheService.Delete(ctx, fmt.Sprintf("tasks:user:%d", cmd.TargetUserID))

	return toTaskAggregateDTO(aggregate), nil
}

func toTaskAggregateDTO(aggregate *task.Task) *TaskAggregateDTO {
	subtaskDTOs := make([]SubtaskDTO, 0, aggregate.TotalSubtaskCount())
	for _, child := range aggregate.Subtasks() {
		subtaskDTOs = append(subtaskDTOs, SubtaskDTO{
			ID:     child.ID().Int64(),
			Title:  child.Title().String(),
			IsDone: child.IsDone(),
		})
	}

	return &TaskAggregateDTO{
		ID:          aggregate.ID().Int64(),
		UserID:      aggregate.UserID().Int64(),
		Title:       aggregate.Title().String(),
		Description: aggregate.Description().String(),
		Status:      aggregate.Status().String(),
		Priority:    aggregate.Priority().String(),
		Subtasks:    subtaskDTOs,
		Version:     aggregate.Version(),
		CreatedAt:   aggregate.CreatedAt(),
		UpdatedAt:   aggregate.UpdatedAt(),
	}
}
