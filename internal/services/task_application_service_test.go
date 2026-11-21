package services_test

import (
	"context"
	"errors"
	"testing"

	"task-manager/internal/domain/task"
	"task-manager/internal/services"
	"task-manager/pkg/cache"
)

type recordingEventDispatcher struct {
	dispatchedEvents []task.DomainEvent
}

func (recorder *recordingEventDispatcher) Dispatch(_ context.Context, events []task.DomainEvent) error {
	recorder.dispatchedEvents = append(recorder.dispatchedEvents, events...)
	return nil
}

func TestTaskApplicationService(t *testing.T) {
	ctx := context.Background()
	inMemoryRepo := task.NewInMemoryTaskRepository()
	dispatcher := &recordingEventDispatcher{}
	appService := services.NewTaskApplicationService(
		inMemoryRepo,
		task.NewTaskFactory(),
		task.NewTaskAssignmentPolicy(),
		dispatcher,
		cache.NewNoOpCache(),
	)

	t.Run("CreateTask with BugReport template populates subtasks and dispatches TaskCreatedEvent", func(t *testing.T) {
		cmd := services.CreateTaskCommand{
			TaskID:      101,
			UserID:      1,
			Title:       "Memory leak in order processing",
			Description: "Spikes CPU to 100% after 10,000 requests",
			Priority:    "urgent",
			Template:    "bug_report",
		}

		result, err := appService.CreateTask(ctx, cmd)
		if err != nil {
			t.Fatalf("unexpected CreateTask error: %v", err)
		}

		if result.ID != 101 || result.UserID != 1 {
			t.Errorf("unexpected IDs: %v", result)
		}
		if result.Status != "pending" || result.Priority != "urgent" {
			t.Errorf("unexpected status/priority: %s / %s", result.Status, result.Priority)
		}
		if len(result.Subtasks) != 3 {
			t.Fatalf("expected 3 template subtasks, got %d", len(result.Subtasks))
		}

		// Verify event was dispatched through dispatcher
		if len(dispatcher.dispatchedEvents) == 0 {
			t.Fatal("expected TaskCreatedEvent to be dispatched")
		}
		lastEvent := dispatcher.dispatchedEvents[len(dispatcher.dispatchedEvents)-1]
		if lastEvent.EventName() != "task.created" {
			t.Errorf("expected task.created event, got %s", lastEvent.EventName())
		}
	})

	t.Run("CreateTask invariant: urgent task without description is rejected", func(t *testing.T) {
		cmd := services.CreateTaskCommand{
			TaskID:      102,
			UserID:      1,
			Title:       "Critical outage",
			Description: "", // Empty description violates creation-time invariant
			Priority:    "urgent",
			Template:    "general",
		}

		_, err := appService.CreateTask(ctx, cmd)
		if !errors.Is(err, task.ErrUrgentRequiresExplanation) {
			t.Errorf("expected ErrUrgentRequiresExplanation, got %v", err)
		}
	})

	t.Run("CompleteTask invariant: cannot complete task while subtasks remain incomplete", func(t *testing.T) {
		// Task 101 has 3 pending subtasks from previous test
		cmd := services.CompleteTaskCommand{
			TaskID: 101,
			UserID: 1,
		}

		_, err := appService.CompleteTask(ctx, cmd)
		if !errors.Is(err, task.ErrPendingSubtasksExist) {
			t.Fatalf("expected ErrPendingSubtasksExist, got %v", err)
		}

		// Mark each subtask complete
		for subtaskID := int64(1); subtaskID <= 3; subtaskID++ {
			_, err = appService.CompleteSubtask(ctx, services.CompleteSubtaskCommand{
				TaskID:    101,
				UserID:    1,
				SubtaskID: subtaskID,
			})
			if err != nil {
				t.Fatalf("unexpected CompleteSubtask error for %d: %v", subtaskID, err)
			}
		}

		// Now completing the task must succeed!
		completedDTO, err := appService.CompleteTask(ctx, cmd)
		if err != nil {
			t.Fatalf("unexpected CompleteTask error after completing all subtasks: %v", err)
		}
		if completedDTO.Status != "completed" {
			t.Errorf("expected status 'completed', got %s", completedDTO.Status)
		}

		// Verify TaskCompletedEvent was dispatched
		lastEvent := dispatcher.dispatchedEvents[len(dispatcher.dispatchedEvents)-1]
		if lastEvent.EventName() != "task.completed" {
			t.Errorf("expected task.completed event, got %s", lastEvent.EventName())
		}
	})

	t.Run("AssignTask enforces Domain Service capacity policy", func(t *testing.T) {
		// Target user 2 already has 4 active high-priority tasks
		targetUserID := int64(2)
		for id := int64(201); id <= 204; id++ {
			_, err := appService.CreateTask(ctx, services.CreateTaskCommand{
				TaskID:      id,
				UserID:      targetUserID,
				Title:       "High priority system task",
				Description: "Critical security patch",
				Priority:    "high",
				Template:    "general",
			})
			if err != nil {
				t.Fatalf("failed to seed target user task: %v", err)
			}
		}

		// User 2 creates 1 more -> now at 5 (max capacity)
		_, err := appService.CreateTask(ctx, services.CreateTaskCommand{
			TaskID:      205,
			UserID:      targetUserID,
			Title:       "Fifth urgent task",
			Description: "Reaches max capacity",
			Priority:    "urgent",
			Template:    "general",
		})
		if err != nil {
			t.Fatalf("failed to create 5th task: %v", err)
		}

		// User 1 creates task 206 (urgent)
		_, err = appService.CreateTask(ctx, services.CreateTaskCommand{
			TaskID:      206,
			UserID:      1,
			Title:       "Another urgent task to reassign",
			Description: "Cannot be assigned to user 2 because user 2 is at capacity",
			Priority:    "urgent",
			Template:    "general",
		})
		if err != nil {
			t.Fatalf("failed to create task 206: %v", err)
		}

		// Try assigning task 206 to user 2 -> MUST be rejected by Domain Service policy!
		assignCmd := services.AssignTaskCommand{
			TaskID:        206,
			CurrentUserID: 1,
			TargetUserID:  targetUserID,
		}
		_, err = appService.AssignTask(ctx, assignCmd)
		if !errors.Is(err, task.ErrUserWorkloadCapExceeded) {
			t.Fatalf("expected ErrUserWorkloadCapExceeded from domain service, got: %v", err)
		}
	})
}
