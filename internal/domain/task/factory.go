package task

import (
	"strings"
)

// TaskTemplate defines standard archetypes of tasks with predefined checklists.
type TaskTemplate string

const (
	TemplateGeneral        TaskTemplate = "general"
	TemplateBugReport      TaskTemplate = "bug_report"
	TemplateFeatureRelease TaskTemplate = "feature_release"
)

// ParseTaskTemplate parses and validates an input string into a TaskTemplate.
func ParseTaskTemplate(rawTemplate string) (TaskTemplate, error) {
	switch strings.ToLower(strings.TrimSpace(rawTemplate)) {
	case "general", "":
		return TemplateGeneral, nil
	case "bug_report":
		return TemplateBugReport, nil
	case "feature_release":
		return TemplateFeatureRelease, nil
	default:
		return "", ErrInvalidTemplate
	}
}

// TaskFactory encapsulates the construction of valid, fully-initialized Task aggregates.
// It handles creation-time policies and multi-entity template assembly.
type TaskFactory struct{}

// NewTaskFactory creates a new TaskFactory instance.
func NewTaskFactory() *TaskFactory {
	return &TaskFactory{}
}

// Create constructs a standard Task aggregate, enforcing creation-time invariants.
func (factory *TaskFactory) Create(
	taskID TaskID,
	userID UserID,
	title TaskTitle,
	description TaskDescription,
	priority TaskPriority,
) (*Task, error) {
	return factory.CreateWithTemplate(taskID, userID, title, description, priority, TemplateGeneral, 0)
}

// CreateWithTemplate constructs a Task aggregate assembled from a standard template checklist.
//
// Invariants:
// - If priority is Urgent, description must not be empty (justification required).
// - Assembles required initial subtasks based on template.
func (factory *TaskFactory) CreateWithTemplate(
	taskID TaskID,
	userID UserID,
	title TaskTitle,
	description TaskDescription,
	priority TaskPriority,
	template TaskTemplate,
	startingSubtaskID int64,
) (*Task, error) {
	// Creation-time invariant: urgent tasks require non-empty explanation description
	if priority.IsUrgent() && description.IsEmpty() {
		return nil, ErrUrgentRequiresExplanation
	}

	task := NewTask(taskID, userID, title, description, priority)

	// Populate template subtasks
	var initialTitles []string
	switch template {
	case TemplateBugReport:
		initialTitles = []string{
			"1. Reproduce issue and record steps",
			"2. Root cause analysis",
			"3. Implement fix and regression test",
		}
	case TemplateFeatureRelease:
		initialTitles = []string{
			"1. Technical specification review",
			"2. Core implementation",
			"3. Security and performance review",
			"4. Integration verification",
		}
	case TemplateGeneral:
		initialTitles = nil
	default:
		return nil, ErrInvalidTemplate
	}

	currentSubtaskID := startingSubtaskID
	if currentSubtaskID <= 0 {
		currentSubtaskID = 1
	}

	for _, rawTitle := range initialTitles {
		subTitle, err := NewTaskTitle(rawTitle)
		if err != nil {
			return nil, err
		}
		subID, err := NewSubtaskID(currentSubtaskID)
		if err != nil {
			return nil, err
		}
		if err := task.AddSubtask(subID, subTitle); err != nil {
			return nil, err
		}
		currentSubtaskID++
	}
	return task, nil
}
