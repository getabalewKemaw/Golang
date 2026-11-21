# Tactical Domain-Driven Design (DDD) Execution Flow Guide

This document maps out the complete execution flow of the Task Management system. It explains how requests travel from the **Application Service**, down through **Domain Services**, **Domain Factories**, **Aggregate Roots**, **Entities**, and **Value Objects**, into **Repositories**, and finally dispatch **Domain Events**.

Every step includes the exact **file path** and **function/method name** so you can trace the code directly.

---

## 1. High-Level Architectural Flow

```mermaid
sequenceDiagram
    autonumber
    actor Client as Caller (HTTP Handler / Test)
    participant AppService as TaskApplicationService<br/>(internal/services)
    participant Factory as TaskFactory<br/>(internal/domain/task)
    participant Policy as TaskAssignmentPolicy<br/>(internal/domain/task)
    participant Aggregate as Task Aggregate Root<br/>(internal/domain/task)
    participant Repo as task.Repository<br/>(internal/domain/task & internal/repositories)
    participant Dispatcher as EventDispatcher<br/>(internal/services)

    Client->>AppService: CreateTask(ctx, cmd)
    AppService->>Factory: CreateWithTemplate(taskID, userID, title, desc, priority, template, startingSubtaskID)
    Note over Factory: Validates creation invariants &<br/>populates child subtasks
    Factory-->>AppService: *Task Aggregate (staged TaskCreatedEvent)
    
    AppService->>Repo: FindAllByUserID(ctx, userID)
    Repo-->>AppService: []*Task (user's existing tasks)
    
    AppService->>Policy: CanAssign(aggregate, existingTasks)
    Note over Policy: Checks active workload cap (< 5)
    Policy-->>AppService: nil (Allowed)
    
    AppService->>Repo: Save(ctx, aggregate)
    Note over Repo: Persists Aggregate Root + Subtasks
    
    AppService->>Dispatcher: Dispatch(ctx, aggregate.Events())
    AppService->>Aggregate: ClearEvents()
    AppService-->>Client: *TaskAggregateDTO
```

---

## 2. Core Execution Flows

### Flow A: Creating a New Task with Checklist Template

This flow demonstrates: **Value Object Validation $\rightarrow$ Factory Assembly $\rightarrow$ Domain Service Policy Check $\rightarrow$ Repository Persistence $\rightarrow$ Domain Event Dispatching**.

#### Step 1: Entry Point (Application Service)
* **File:** [internal/services/task_application_service.go](file:///d:/golang/internal/services/task_application_service.go)
* **Function:** `(service *taskApplicationService) CreateTask(ctx context.Context, cmd CreateTaskCommand) (*TaskAggregateDTO, error)`
* **What happens:**
  1. The Application Service receives raw primitives in `CreateTaskCommand` (e.g. `cmd.Title`, `cmd.Priority`, `cmd.Template`).
  2. It validates and parses them into strongly-typed **Value Objects**:
     * `task.NewTaskID(cmd.TaskID)` in [value_objects.go](file:///d:/golang/internal/domain/task/value_objects.go)
     * `task.NewUserID(cmd.UserID)` in [value_objects.go](file:///d:/golang/internal/domain/task/value_objects.go)
     * `task.NewTaskTitle(cmd.Title)` in [value_objects.go](file:///d:/golang/internal/domain/task/value_objects.go) (enforces 1–100 runes & trims whitespace)
     * `task.NewTaskDescription(cmd.Description)` in [value_objects.go](file:///d:/golang/internal/domain/task/value_objects.go) (caps at 1000 runes)
     * `task.ParseTaskPriority(cmd.Priority)` in [value_objects.go](file:///d:/golang/internal/domain/task/value_objects.go)
     * `task.ParseTaskTemplate(cmd.Template)` in [factory.go](file:///d:/golang/internal/domain/task/factory.go)

#### Step 2: Multi-Entity Construction (Domain Factory)
* **File:** [internal/domain/task/factory.go](file:///d:/golang/internal/domain/task/factory.go)
* **Method:** `(factory *TaskFactory) CreateWithTemplate(...) (*Task, error)`
* **What happens:**
  1. **Enforces Creation-Time Invariant:** If `priority.IsUrgent()` and `description.IsEmpty()`, construction is halted with `ErrUrgentRequiresExplanation`.
  2. **Instantiates the Root:** Calls `NewTask(taskID, userID, title, description, priority)` in [task.go](file:///d:/golang/internal/domain/task/task.go).
  3. **Stages Creation Event:** `NewTask` records a `TaskCreatedEvent` inside `task.domainEvents`.
  4. **Populates Child Checklist Items:** Depending on the template (e.g., `TemplateBugReport` or `TemplateFeatureRelease`), the factory creates child `Subtask` entities via `task.AddSubtask(childID, childTitle)` in [task.go](file:///d:/golang/internal/domain/task/task.go).

#### Step 3: Cross-Aggregate Policy Check (Domain Service)
* **File:** [internal/domain/task/service.go](file:///d:/golang/internal/domain/task/service.go)
* **Method:** `(policy *TaskAssignmentPolicy) CanAssign(targetTask *Task, existingUserTasks []*Task) error`
* **What happens:**
  1. The Application Service fetches the user's active tasks using `repo.FindAllByUserID(ctx, userID)`.
  2. It passes the new task and existing tasks into the Domain Service.
  3. If `targetTask` is High or Urgent priority, the policy calculates how many active (non-terminal) high-priority tasks the user currently holds.
  4. If `activeCount >= 5`, it rejects creation with `ErrUserWorkloadCapExceeded`.

#### Step 4: Aggregate Persistence (Repository Infrastructure Adapter)
* **File:** [internal/repositories/task_domain_repository.go](file:///d:/golang/internal/repositories/task_domain_repository.go)
* **Method:** `(repo *PostgresTaskDomainRepository) Save(ctx context.Context, aggregate *task.Task) error`
* **What happens:**
  1. Extracts domain values using aggregate getters (`aggregate.ID().Int64()`, `aggregate.Title().String()`, `aggregate.Priority().String()`, `aggregate.Version()`).
  2. Inserts the root row into PostgreSQL `tasks` table.
  3. Inserts all child `subtasks` within the aggregate consistency boundary into the `subtasks` table.

#### Step 5: Domain Event Publishing & DTO Return
* **File:** [internal/services/task_application_service.go](file:///d:/golang/internal/services/task_application_service.go)
* **What happens:**
  1. Extracts staged domain events: `events := aggregate.Events()`.
  2. Dispatches events to asynchronous handlers: `service.dispatcher.Dispatch(ctx, events)`.
  3. Clears staged events: `aggregate.ClearEvents()`.
  4. Invalidates Redis cache: `service.cacheService.Delete(ctx, cacheKey)`.
  5. Maps the aggregate to a clean read DTO via `toTaskAggregateDTO(aggregate)` and returns it to the client.

---

### Flow B: Completing a Subtask

This flow demonstrates: **Encapsulated Mutation via the Aggregate Gatekeeper**.

#### Step 1: Application Service Lookup
* **File:** [internal/services/task_application_service.go](file:///d:/golang/internal/services/task_application_service.go)
* **Method:** `(service *taskApplicationService) CompleteSubtask(ctx context.Context, cmd CompleteSubtaskCommand) (*TaskAggregateDTO, error)`
* **What happens:**
  1. Calls `service.repository.FindByID(ctx, parsedTaskID, parsedUserID)` to load the full `*Task` aggregate.

#### Step 2: Aggregate Root Mutator
* **File:** [internal/domain/task/task.go](file:///d:/golang/internal/domain/task/task.go)
* **Method:** `(task *Task) CompleteSubtask(subtaskIdentifier SubtaskID) error`
* **What happens:**
  1. **Guards:** Checks if `task.status == StatusCompleted` or `StatusCancelled`. If so, rejects modification.
  2. **Locates Child Entity:** Calls `task.findSubtask(subtaskIdentifier)`.
  3. **Mutates Child State:** Calls `subtask.MarkDone()` in [subtask.go](file:///d:/golang/internal/domain/task/subtask.go).
  4. **Bumps Aggregate Version:** Calls `task.markUpdated()` (increments `task.version++` and refreshes `updatedAt`).
  5. **Records Event:** Stages a `SubtaskCompletedEvent` on the aggregate root.

#### Step 3: Save & Dispatch
* The Application Service calls `repo.Save(ctx, aggregate)` (which verifies optimistic concurrency and updates the database) and then dispatches the `SubtaskCompletedEvent`.

---

### Flow C: Completing a Task

This flow demonstrates: **Aggregate Invariant Enforcement (No Open Subtasks Rule)**.

#### Step 1: Application Service Trigger
* **File:** [internal/services/task_application_service.go](file:///d:/golang/internal/services/task_application_service.go)
* **Method:** `(service *taskApplicationService) CompleteTask(ctx context.Context, cmd CompleteTaskCommand) (*TaskAggregateDTO, error)`

#### Step 2: Lifecycle State Transition & Invariant Check
* **File:** [internal/domain/task/task.go](file:///d:/golang/internal/domain/task/task.go)
* **Method:** `(task *Task) Complete() error`
* **What happens:**
  1. **State Machine Verification:** Checks `task.status.CanTransitionTo(StatusCompleted)` in [value_objects.go](file:///d:/golang/internal/domain/task/value_objects.go). A task cannot jump directly from `Pending` to `Completed` without entering `InProgress` first.
  2. **Core Domain Invariant:** Calls `task.HasPendingSubtasks()`. If even one child subtask has `!subtask.IsDone()`, execution halts immediately returning `ErrPendingSubtasksExist`.
  3. **Transition:** Sets `task.status = StatusCompleted`.
  4. **Optimistic Versioning:** Increments `task.version++`.
  5. **Stages Event:** Records `NewTaskCompletedEvent(task.id, task.userID, task.version)` in [events.go](file:///d:/golang/internal/domain/task/events.go).

#### Step 3: Persistence & Notification
* The Application Service saves the completed aggregate via `repo.Save` and dispatches `TaskCompletedEvent` (e.g. alerting telemetry or sending an email).

---

### Flow D: Reassigning a Task to Another User

This flow demonstrates: **Domain Service Coordination across Two Users**.

#### Step 1: Application Service Lookup
* **File:** [internal/services/task_application_service.go](file:///d:/golang/internal/services/task_application_service.go)
* **Method:** `(service *taskApplicationService) AssignTask(ctx context.Context, cmd AssignTaskCommand) (*TaskAggregateDTO, error)`
* **What happens:**
  1. Loads the source task: `repo.FindByID(ctx, taskID, currentUserID)`.
  2. Loads the target user's active tasks: `repo.FindAllByUserID(ctx, targetUserID)`.

#### Step 2: Domain Service Policy & Aggregate Mutation
* **File:** [internal/domain/task/service.go](file:///d:/golang/internal/domain/task/service.go)
* **Method:** `(policy *TaskAssignmentPolicy) AssignTask(targetTask *Task, newUserID UserID, existingUserTasks []*Task) error`
* **What happens:**
  1. Evaluates `policy.CanAssign(targetTask, existingUserTasks)`. If the target user already has 5 active high-priority tasks, returns `ErrUserWorkloadCapExceeded`.
  2. Invokes `targetTask.AssignTo(newUserID)` in [task.go](file:///d:/golang/internal/domain/task/task.go).
  3. Inside `AssignTo`:
     * Checks terminal status (completed/cancelled tasks cannot be reassigned).
     * Updates `task.userID = newUserID`.
     * Calls `task.markUpdated()` (version bump).
     * Records `TaskAssignedEvent` with `previousUserID` and `newUserID`.

---

### Flow E: Loading Aggregates from Storage (Reconstitution)

This flow demonstrates: **Restoring Domain Objects Without Firing False Events**.

#### Step 1: Infrastructure Query
* **File:** [internal/repositories/task_domain_repository.go](file:///d:/golang/internal/repositories/task_domain_repository.go)
* **Method:** `(repo *PostgresTaskDomainRepository) FindByID(...) (*task.Task, error)`
* **What happens:**
  1. Queries PostgreSQL for the row in `tasks` and all related rows in `subtasks`.
  2. Scans raw primitive columns (`rawID`, `rawTitle`, `rawStatus`, `rawVersion`, etc.).

#### Step 2: Dual Constructor (Reconstitution)
* **Files:**
  * Subtask: `task.ReconstituteSubtask(childID, childTitle, subIsDone)` in [subtask.go](file:///d:/golang/internal/domain/task/subtask.go)
  * Root: `task.ReconstituteTask(...)` in [task.go](file:///d:/golang/internal/domain/task/task.go)
* **Why Reconstitution is Critical:**
  * Unlike `NewTask()`, `ReconstituteTask()` **does not record any domain events**.
  * Restoring historical data from the database is not a new business occurrence; it must not trigger side effects like re-sending welcome emails or notifications.
  * Preserves the exact database `version`, `createdAt`, and `updatedAt`.

---

## 3. Directory & File Reference Map

```text
internal/
├── domain/task/                           <-- Pure Domain Layer (Zero External I/O)
│   ├── errors.go                          <-- Domain validation & invariant errors
│   ├── value_objects.go                   <-- TaskID, UserID, Title, Description, Priority, Status
│   ├── subtask.go                         <-- Child Entity (Subtask)
│   ├── task.go                            <-- Aggregate Root (Task gatekeeper)
│   ├── events.go                          <-- DomainEvent interface & concrete event records
│   ├── factory.go                         <-- TaskFactory & TaskTemplate
│   ├── service.go                         <-- TaskAssignmentPolicy (Domain Service)
│   ├── repository.go                      <-- Repository interface (Contract)
│   └── in_memory_repository.go            <-- In-memory snapshot engine (Implements Repository)
│
├── repositories/                          <-- Infrastructure Layer
│   └── task_domain_repository.go          <-- PostgresTaskDomainRepository (Implements task.Repository)
│
└── services/                              <-- Application Service Layer
    ├── task_application_service.go        <-- Orchestrates use cases & EventDispatcher
    └── task_application_service_test.go   <-- End-to-end orchestration unit tests
```
