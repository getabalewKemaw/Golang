# OrderFlow — Hexagonal & Clean Architecture

This directory is an isolated Go module (`module orderflow`) demonstrating **Hexagonal Architecture (Ports & Adapters)** and **Clean Architecture** without creating a separate Git repository.

## Dependency Rule

Dependencies strictly point **inward**:

```text
cmd/api (Composition Root)
   ├──▶ internal/adapters/inbound/*   (HTTP, CLI)
   ├──▶ internal/adapters/outbound/*  (PostgreSQL, Payment API, Broker, Memory)
   └──▶ internal/core/application     (Use Cases)
              │
              ▼
        internal/core/ports           (Inbound & Outbound Interfaces)
              │
              ▼
        internal/core/domain          (Entities, Value Objects, Invariants, Errors)
```

### Hard Rules

1. `internal/core/domain` imports **only Go standard library packages** (no HTTP, SQL, JSON tags, or logging frameworks).
2. `internal/core/application` imports only `domain`, `ports`, and Go standard library.
3. Adapters implement `ports` implicitly and convert transport/DB models to and from domain types.
4. `cmd/` is the sole Composition Root where concrete adapters are wired into use cases.
