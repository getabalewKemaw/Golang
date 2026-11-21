# Domain-Driven Design (DDD) — Tactical Architecture & Layered Implementation Plan

## 1. Overview & Architectural Goal

The objective is to master and apply **Tactical Domain-Driven Design** to this Go codebase. We transition from an anemic data model to a rich domain architecture where business invariants, state transitions, and domain events are strictly protected by domain models.

---

## 2. Tactical Concepts Mapping (Task Domain)

Every concept from the Tactical DDD Cheat Sheet is mapped to a concrete, working component:

| Concept | Domain Component | Identity & Responsibility | Go Implementation Details |
| :--- | :--- | :--- | :--- |
| **1. Entity** | `Subtask` | Has `SubtaskID`. Mutable lifecycle within a Task. Owns state (`Title`, `IsDone`). | Child entity inside the Task aggregate. Cannot exist or mutate outside of `Task`. |
| **2. Value Object** | `TaskTitle`, `TaskDescription`, `TaskStatus`, `TaskPriority`, `TaskID` | No identity. Defined by attributes. Immutable. Self-validating upon construction. | Defined as custom Go types with constructor validation (e.g. `NewTaskTitle(string)`). |
| **3. Aggregate** | `Task Aggregate` | Consistency boundary encompassing `Task` (root), `[]Subtask` (entities), and Value Objects. | Enforces business rules: e.g., task cannot be completed if subtasks are pending; max 20 subtasks. |
| **4. Aggregate Root** | `Task` | The sole entry point for the aggregate. Guards all invariants. | Unexported struct fields. External code mutates state only through methods like `task.AddSubtask()`. |
| **5. Repository** | `TaskRepository` (interface) | Collection-oriented contract for retrieving and persisting the Aggregate Root. | Pure Go interface in domain package. Implemented in infrastructure layer with SQL/pgx. |
| **6. Domain Service** | `TaskAssignmentPolicy` | Pure business rules that don't belong to a single entity (e.g. workload capacity checks). | Stateless service operating on domain models without database or HTTP transport knowledge. |
| **7. Domain Event** | `TaskCreatedEvent`, `TaskCompletedEvent` | Immutable record of an important business fact that has occurred. | Recorded inside the Aggregate Root during state mutations; published upon aggregate persistence. |
| **8. Factory** | `TaskFactory` | Encapsulates complex creation of a new Aggregate with initial state and default subtasks. | Validates complex creation constraints (e.g. urgent tasks require due date within 48h). |

---

## 3. The 7-Step Architecture Mental Model

Before writing any code, we answer the 7 architectural questions in order:

1. **What has identity?**
   * `Task`: Unique identity (`TaskID`). Lifelong entity that transitions through statuses.
   * `Subtask`: Unique identity (`SubtaskID`). Exists as a child entity within a `Task`.
2. **What is defined by its value?**
   * `TaskTitle`: Validated string (1–100 chars, trimmed, non-empty).
   * `TaskDescription`: Optional text (max 1,000 chars).
   * `TaskStatus`: State machine (`Pending`, `InProgress`, `Completed`, `Cancelled`).
   * `TaskPriority`: Ordered levels (`Low`, `Medium`, `High`, `Urgent`).
   * `TaskID`, `UserID`, `SubtaskID`: Strongly-typed identifiers.
3. **Which objects must remain consistent together?**
   * A `Task` and its `[]Subtask` collection form the consistency boundary (**Aggregate**).
   * Invariant: A `Task` cannot be marked `Completed` if any `Subtask` is still pending.
   * Invariant: No subtasks can be added or modified if the `Task` is `Completed` or `Cancelled`.
4. **How will Aggregates be loaded and saved?**
   * Through `TaskRepository.FindByID(ctx, id)` and `TaskRepository.Save(ctx, task)`.
   * Subtasks are never saved or queried directly through an independent subtask repository.
5. **Where does domain behavior belong?**
   * Invariant state changes belong on the Aggregate Root (`task.Complete()`, `task.AddSubtask()`).
   * Transition validation belongs in Value Objects (`status.CanTransitionTo()`).
   * Multi-entity policies belong in Domain Services (`assignmentPolicy.CanAssignToUser()`).
6. **What important business facts occur?**
   * `TaskCreatedEvent`: Emitted when a new task is initialized.
   * `TaskCompletedEvent`: Emitted when all requirements are met and status turns to Completed.
   * `SubtaskCompletedEvent`: Emitted when an individual subtask is finished.
7. **Is object creation complex?**
   * Yes, when creating a task with templates, default subtasks, and urgent priority deadline rules. Encapsulated in `TaskFactory`.

---

## 4. Layer-by-Layer Implementation Plan

We execute this plan **one layer at a time**, verifying each layer with isolated unit tests before progressing to the next:

```
┌────────────────────────────────────────────────────────────────────────┐
│ Phase 1: Value Objects (TaskTitle, TaskStatus, TaskPriority, TaskID)   │
│   - Self-validating constructors                                       │
│   - State machine transition rules on TaskStatus                       │
│   - Unit test suite: pkg/domain/task/value_objects_test.go             │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│ Phase 2: Child Entity (Subtask)                                        │
│   - Identity (SubtaskID), Title, IsDone state                          │
│   - Methods: MarkDone(), MarkPending(), Rename()                       │
│   - Unit test suite: pkg/domain/task/entity_test.go                    │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│ Phase 3: Aggregate Root (Task)                                         │
│   - Encapsulation (unexported fields, getters)                         │
│   - Invariants: Complete(), AddSubtask(), Cancel(), ChangePriority()   │
│   - Invariant rule: Cannot complete task if subtasks are pending       │
│   - Unit test suite: pkg/domain/task/aggregate_test.go                 │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│ Phase 4: Domain Events                                                 │
│   - TaskCreatedEvent, TaskCompletedEvent, SubtaskCompletedEvent        │
│   - Aggregate event recording: RecordEvent(), CollectEvents()          │
│   - Unit test suite: pkg/domain/task/events_test.go                    │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│ Phase 5: Factory (TaskFactory)                                         │
│   - NewTaskWithChecklist(...)                                          │
│   - Urgent task deadline verification rules                            │
│   - Unit test suite: pkg/domain/task/factory_test.go                   │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│ Phase 6: Domain Service (TaskAssignmentPolicy)                         │
│   - Cross-aggregate / user workload business rules                     │
│   - Pure domain calculation with zero infrastructure I/O               │
│   - Unit test suite: pkg/domain/task/service_test.go                   │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│ Phase 7: Repository Domain Contract & Infrastructure Adapter           │
│   - Domain interface: TaskRepository                                   │
│   - Postgres adapter: Reconstitutes pure domain aggregate from SQL     │
│   - Transaction & optimistic locking version preservation              │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼────────────────────────────────────┐
│ Phase 8: Application Service Wiring & End-to-End Verification          │
│   - Connect TaskService to Aggregate Root and Event Dispatcher         │
│   - Verify all unit and integration tests across the whole system      │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 5. Coding Standards & Idiomatic Go Principles

1. **Zero External Dependencies in Domain:** The domain package (`internal/domain/...`) must import ONLY the Go standard library. No SQL drivers, no JSON HTTP tags, no web frameworks.
2. **Explicit Descriptive Names:** Pointer receivers and parameters must be clear and descriptive (`task`, `subtask`, `taskRepository`, `assignmentPolicy`), avoiding single-letter names.
3. **Compile-Time Safety:** Strongly-typed IDs prevent ID mixing bugs at compile time.
4. **Immutability First:** Value objects cannot be mutated in place; methods return a new Value Object.
