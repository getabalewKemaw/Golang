package repositories

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"task-manager/internal/domain/task"
	"task-manager/pkg/database"
)

// PostgresTaskDomainRepository is the infrastructure PostgreSQL adapter implementing task.Repository.
// It bridges SQL rows and pure Domain Aggregates using reconstitution.
type PostgresTaskDomainRepository struct {
	databasePool *sql.DB
}

var _ task.Repository = (*PostgresTaskDomainRepository)(nil)

// NewPostgresTaskDomainRepository creates a new PostgresTaskDomainRepository.
func NewPostgresTaskDomainRepository(databasePool *sql.DB) *PostgresTaskDomainRepository {
	return &PostgresTaskDomainRepository{
		databasePool: databasePool,
	}
}

// FindByID retrieves a Task aggregate and its child subtasks from PostgreSQL.
// Reconstitutes the domain aggregate without recording any domain events.
func (repo *PostgresTaskDomainRepository) FindByID(
	ctx context.Context,
	taskID task.TaskID,
	userID task.UserID,
) (*task.Task, error) {
	executor := database.GetExecutor(ctx, repo.databasePool)

	taskQuery := `
		SELECT id, user_id, title, description, status, priority, version, created_at, updated_at
		FROM tasks
		WHERE id = $1 AND user_id = $2;`

	var (
		rawID          int64
		rawUserID      int64
		rawTitle       string
		rawDescription string
		rawStatus      string
		rawPriority    string
		rawVersion     int64
		createdAt      time.Time
		updatedAt      time.Time
	)

	err := executor.QueryRowContext(ctx, taskQuery, taskID.Int64(), userID.Int64()).Scan(
		&rawID,
		&rawUserID,
		&rawTitle,
		&rawDescription,
		&rawStatus,
		&rawPriority,
		&rawVersion,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, task.ErrNotFound
		}
		return nil, fmt.Errorf("failed to query task aggregate: %w", err)
	}

	// Fetch child subtask entities
	subtasksQuery := `
		SELECT id, title, is_done
		FROM subtasks
		WHERE task_id = $1
		ORDER BY id ASC;`

	rows, err := executor.QueryContext(ctx, subtasksQuery, taskID.Int64())
	if err != nil {
		return nil, fmt.Errorf("failed to query subtask checklist: %w", err)
	}
	defer rows.Close()

	var reconstitutedSubtasks []*task.Subtask
	for rows.Next() {
		var (
			subID     int64
			subTitle  string
			subIsDone bool
		)
		if scanErr := rows.Scan(&subID, &subTitle, &subIsDone); scanErr != nil {
			return nil, fmt.Errorf("failed to scan subtask row: %w", scanErr)
		}

		childID, idErr := task.NewSubtaskID(subID)
		if idErr != nil {
			return nil, idErr
		}
		childTitle, titleErr := task.NewTaskTitle(subTitle)
		if titleErr != nil {
			return nil, titleErr
		}

		reconstitutedSubtasks = append(
			reconstitutedSubtasks,
			task.ReconstituteSubtask(childID, childTitle, subIsDone),
		)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error during subtasks iteration: %w", err)
	}

	parsedTaskID, err := task.NewTaskID(rawID)
	if err != nil {
		return nil, err
	}
	parsedUserID, err := task.NewUserID(rawUserID)
	if err != nil {
		return nil, err
	}
	parsedTitle, err := task.NewTaskTitle(rawTitle)
	if err != nil {
		return nil, err
	}
	parsedDesc, err := task.NewTaskDescription(rawDescription)
	if err != nil {
		return nil, err
	}
	parsedStatus, err := task.ParseTaskStatus(rawStatus)
	if err != nil {
		return nil, err
	}
	parsedPriority, err := task.ParseTaskPriority(rawPriority)
	if err != nil {
		return nil, err
	}

	return task.ReconstituteTask(
		parsedTaskID,
		parsedUserID,
		parsedTitle,
		parsedDesc,
		parsedStatus,
		parsedPriority,
		reconstitutedSubtasks,
		rawVersion,
		createdAt,
		updatedAt,
	), nil
}

// FindAllByUserID retrieves all Task aggregates for a user with their subtasks.
func (repo *PostgresTaskDomainRepository) FindAllByUserID(
	ctx context.Context,
	userID task.UserID,
) ([]*task.Task, error) {
	executor := database.GetExecutor(ctx, repo.databasePool)

	query := `
		SELECT id, user_id, title, description, status, priority, version, created_at, updated_at
		FROM tasks
		WHERE user_id = $1
		ORDER BY created_at DESC;`

	rows, err := executor.QueryContext(ctx, query, userID.Int64())
	if err != nil {
		return nil, fmt.Errorf("failed to query tasks for user: %w", err)
	}
	defer rows.Close()

	var aggregates []*task.Task
	for rows.Next() {
		var (
			rawID          int64
			rawUserID      int64
			rawTitle       string
			rawDescription string
			rawStatus      string
			rawPriority    string
			rawVersion     int64
			createdAt      time.Time
			updatedAt      time.Time
		)

		scanErr := rows.Scan(
			&rawID,
			&rawUserID,
			&rawTitle,
			&rawDescription,
			&rawStatus,
			&rawPriority,
			&rawVersion,
			&createdAt,
			&updatedAt,
		)
		if scanErr != nil {
			return nil, fmt.Errorf("failed to scan task aggregate: %w", scanErr)
		}

		parsedTaskID, _ := task.NewTaskID(rawID)
		parsedUserID, _ := task.NewUserID(rawUserID)
		parsedTitle, _ := task.NewTaskTitle(rawTitle)
		parsedDesc, _ := task.NewTaskDescription(rawDescription)
		parsedStatus, _ := task.ParseTaskStatus(rawStatus)
		parsedPriority, _ := task.ParseTaskPriority(rawPriority)

		aggregates = append(aggregates, task.ReconstituteTask(
			parsedTaskID,
			parsedUserID,
			parsedTitle,
			parsedDesc,
			parsedStatus,
			parsedPriority,
			nil, // subtasks loaded on single get for performance
			rawVersion,
			createdAt,
			updatedAt,
		))
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error during tasks iteration: %w", err)
	}

	return aggregates, nil
}

// Save persists the Task aggregate root and its child subtasks atomically.
// Supports both initial insert and optimistic concurrency updates.
func (repo *PostgresTaskDomainRepository) Save(ctx context.Context, aggregate *task.Task) error {
	executor := database.GetExecutor(ctx, repo.databasePool)

	var exists bool
	checkQuery := `SELECT EXISTS(SELECT 1 FROM tasks WHERE id = $1);`
	_ = executor.QueryRowContext(ctx, checkQuery, aggregate.ID().Int64()).Scan(&exists)

	if !exists {
		// INSERT new aggregate root
		insertQuery := `
			INSERT INTO tasks (id, user_id, title, description, status, priority, version, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9);`

		_, err := executor.ExecContext(
			ctx,
			insertQuery,
			aggregate.ID().Int64(),
			aggregate.UserID().Int64(),
			aggregate.Title().String(),
			aggregate.Description().String(),
			aggregate.Status().String(),
			aggregate.Priority().String(),
			aggregate.Version(),
			aggregate.CreatedAt(),
			aggregate.UpdatedAt(),
		)
		if err != nil {
			return fmt.Errorf("failed to insert task aggregate: %w", err)
		}
	} else {
		// UPDATE with optimistic concurrency check
		// The incoming aggregate.Version() has already been incremented by the aggregate mutator.
		// Therefore, the database version must match aggregate.Version() - 1.
		expectedPreviousVersion := aggregate.Version() - 1

		updateQuery := `
			UPDATE tasks
			SET title = $1, description = $2, status = $3, priority = $4, version = $5, updated_at = $6
			WHERE id = $7 AND user_id = $8 AND version = $9;`

		result, err := executor.ExecContext(
			ctx,
			updateQuery,
			aggregate.Title().String(),
			aggregate.Description().String(),
			aggregate.Status().String(),
			aggregate.Priority().String(),
			aggregate.Version(),
			aggregate.UpdatedAt(),
			aggregate.ID().Int64(),
			aggregate.UserID().Int64(),
			expectedPreviousVersion,
		)
		if err != nil {
			return fmt.Errorf("failed to update task aggregate: %w", err)
		}

		rowsAffected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("failed to check rows affected: %w", err)
		}
		if rowsAffected == 0 {
			return task.ErrOptimisticLockConflict
		}
	}

	// Persist child subtask entities within aggregate boundary:
	// Replace existing subtasks with current aggregate snapshot
	deleteSubtasksQuery := `DELETE FROM subtasks WHERE task_id = $1;`
	if _, err := executor.ExecContext(ctx, deleteSubtasksQuery, aggregate.ID().Int64()); err != nil {
		return fmt.Errorf("failed to sync subtasks checklist: %w", err)
	}

	if aggregate.TotalSubtaskCount() > 0 {
		insertSubtaskQuery := `INSERT INTO subtasks (id, task_id, title, is_done) VALUES ($1, $2, $3, $4);`
		for _, subtask := range aggregate.Subtasks() {
			_, err := executor.ExecContext(
				ctx,
				insertSubtaskQuery,
				subtask.ID().Int64(),
				aggregate.ID().Int64(),
				subtask.Title().String(),
				subtask.IsDone(),
			)
			if err != nil {
				return fmt.Errorf("failed to insert subtask item: %w", err)
			}
		}
	}

	return nil
}

// Delete removes the aggregate root and its cascade-linked subtasks.
func (repo *PostgresTaskDomainRepository) Delete(
	ctx context.Context,
	taskID task.TaskID,
	userID task.UserID,
) error {
	executor := database.GetExecutor(ctx, repo.databasePool)

	deleteQuery := `DELETE FROM tasks WHERE id = $1 AND user_id = $2;`
	result, err := executor.ExecContext(ctx, deleteQuery, taskID.Int64(), userID.Int64())
	if err != nil {
		return fmt.Errorf("failed to delete task aggregate: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to check delete rows affected: %w", err)
	}
	if rowsAffected == 0 {
		return task.ErrNotFound
	}

	return nil
}
