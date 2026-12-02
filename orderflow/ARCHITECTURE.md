# OrderFlow — Hexagonal & Clean Architecture

This directory is an isolated Go module (`module orderflow`) demonstrating **Hexagonal Architecture (Ports & Adapters)** and **Clean Architecture** inside the same repository without mixing with `task-manager`.

---

## 1. End-to-End Request Flow (`POST /orders`)

Tracing one real request shows exactly how each layer interacts without breaking dependency direction:

1. **HTTP Middleware ([`internal/adapters/inbound/http/middleware.go`](internal/adapters/inbound/http/middleware.go))**
   - `ObservabilityMiddleware` attaches/preserves `X-Request-ID`, records latency, and passes control to the router.
2. **Inbound Adapter ([`internal/adapters/inbound/http/order_handler.go`](internal/adapters/inbound/http/order_handler.go))**
   - `OrderHandler.createOrder` decodes HTTP JSON (`createOrderRequest`) into a transport-free `ports.CreateOrderInput`.
   - Calls `handler.orderUseCases.CreateOrder(ctx, input)` via the **Inbound Port** ([`internal/core/ports/inbound.go`](internal/core/ports/inbound.go)).
3. **Application Layer ([`internal/core/application/order_service.go`](internal/core/application/order_service.go))**
   - `OrderService.CreateOrder` converts inputs into `domain.OrderItem` slices.
   - Calls `domain.NewOrder(...)` to validate invariants and compute `TotalCents`.
   - Calls `transactionManager.WithinTransaction(...)` (**Outbound Port** in [`internal/core/ports/outbound.go`](internal/core/ports/outbound.go)).
4. **Domain Layer ([`internal/core/domain/order.go`](internal/core/domain/order.go) & [`inventory.go`](internal/core/domain/inventory.go))**
   - `inventoryItem.Reserve(qty)` protects `Available >= qty`.
   - `order.Confirm(now)` checks `CanTransitionTo(StatusConfirmed)`.
5. **Outbound Adapters (`postgres` / `memory` / `payment` / `broker`)**
   - `PostgresTransactionManager.WithinTransaction` ([`internal/adapters/outbound/postgres/transaction_manager.go`](internal/adapters/outbound/postgres/transaction_manager.go)) opens `pgx.Tx` and hides it inside `context.Context`.
   - `InventoryRepository.FindBySKU` / `Save` ([`inventory_repository.go`](internal/adapters/outbound/postgres/inventory_repository.go)) lock & persist `orderflow.inventory`.
   - `OrderRepository.Save` ([`order_repository.go`](internal/adapters/outbound/postgres/order_repository.go)) persists `orderflow.orders` and `orderflow.order_items` via separate persistence structs (`orderRow`).
   - `StructuredEventPublisher.PublishOrderEvent` ([`internal/adapters/outbound/broker/event_publisher.go`](internal/adapters/outbound/broker/event_publisher.go)) emits the JSON `OrderConfirmed` event.
6. **Centralized HTTP Error & Response Mapping ([`internal/adapters/inbound/http/errors.go`](internal/adapters/inbound/http/errors.go))**
   - If `CreateOrder` returned an error, `writeError` maps domain/port errors cleanly (`400`, `404`, `409`, `402`) and hides unexpected SQL/network errors behind `500` while logging details via `slog`.

---

## 2. Composition Root & Entrypoints

- [`internal/config/config.go`](internal/config/config.go): Fail-fast startup configuration (`LoadFromEnv`, `Validate`).
- [`internal/app/bootstrap.go`](internal/app/bootstrap.go): `BuildApplication` wires adapters $\rightarrow$ `OrderService` $\rightarrow$ `OrderHandler` $\rightarrow$ `ObservabilityMiddleware`.
- [`cmd/api/main.go`](cmd/api/main.go): HTTP API entrypoint with graceful shutdown.
- [`cmd/cli/main.go`](cmd/cli/main.go): Second inbound adapter proving the exact same core runs without HTTP.

---

## 3. Dependency Boundary Rule

Verified automatically by [`tests/architecture_test.go`](tests/architecture_test.go):
- `internal/core/domain` imports **only Go stdlib** (`errors`, `fmt`, `strings`, `time`).
- `internal/core/application` and `internal/core/ports` never import `internal/adapters`, `internal/config`, `internal/app`, `net/http`, `encoding/json`, or `github.com/jackc/pgx`.
