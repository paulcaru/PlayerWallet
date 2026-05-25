# Player Wallet Microservice — Architecture

## 1. Executive Summary

A co-hosted .NET 10 microservice that manages player wallet balances using Microsoft Orleans for
actor-model per-player isolation, PostgreSQL for durable grain state and audit transactions, and
Kafka for downstream event streaming. Exposed via a Minimal API surface (MediatR CQRS, FluentValidation,
Swagger). Targeted at ~20 K reads/s and ~15 K writes/s at sub-100 ms p95.

Authentication, multi-tenancy, and multi-currency are explicitly **out of scope**.

---

## 2. System Context

```mermaid
C4Context
    title System Context — Player Wallet Service

    Person(operator, "Operator / PAM System", "Calls wallet APIs over HTTP")
    System(wallet, "Player Wallet Service", ".NET 10 Aspire + Orleans + Kafka")
    SystemDb(postgres, "PostgreSQL", "Grain state + transaction audit log")
    System(kafka, "Apache Kafka", "Event streaming broker")
    System(consumers, "Downstream Consumers", "Reporting, bonuses, fraud detection")

    Rel(operator, wallet, "HTTP REST — deposit / withdraw / balance")
    Rel(wallet, postgres, "Grain state reads/writes + transaction inserts")
    Rel(wallet, kafka, "Publishes wallet domain events")
    Rel(kafka, consumers, "Subscribes to wallet-events topic")
```

---

## 3. Solution Structure

```
ElantilTask/
├── src/
│   ├── ElantilTask.AppHost/           # .NET Aspire orchestrator — composes all resources
│   ├── ElantilTask.ServiceDefaults/   # Shared Aspire defaults: OTEL, health checks, resilience
│   ├── ElantilTask.Api/               # Minimal API endpoints, middleware, Swagger, Program.cs
│   ├── ElantilTask.Application/       # MediatR commands, queries, handlers, DTOs, validators
│   ├── ElantilTask.Domain/            # Grain interfaces, domain events, exceptions, value objects
│   ├── ElantilTask.Grains/            # Orleans grain implementations
│   └── ElantilTask.Infrastructure/    # Dapper repos, Kafka producer, EF migrations, Orleans wiring
└── tests/
    ├── ElantilTask.ComponentTests/    # xUnit + Orleans TestCluster component tests
    └── ElantilTask.Benchmarks/        # NBomber sustained-load benchmarks
```

### Dependency Rules (Clean Architecture)

```
Domain  ←  Application  ←  Infrastructure
Domain  ←  Application  ←  Api
Domain  ←  Grains       ←  Infrastructure
AppHost → (all src projects)
```

- **Domain** has zero outward dependencies.
- **Application** depends only on Domain (interfaces, not concrete types).
- **Infrastructure** implements Application interfaces and owns all I/O.
- **Grains** implements Domain grain interfaces; injects Infrastructure services.
- **Api** depends on Application (MediatR pipeline); never references Infrastructure directly.

---

## 4. Component Architecture

```mermaid
graph TB
    subgraph API ["API Layer (ElantilTask.Api)"]
        EP[Minimal API Endpoints]
        MW[Exception Middleware\nCorrelation Middleware]
        SW[Swagger / OpenAPI]
    end

    subgraph Application ["Application Layer (ElantilTask.Application)"]
        CMD[Commands\nAddFundsCommand\nDeductFundsCommand]
        QRY[Queries\nGetBalanceQuery]
        HDL[MediatR Handlers]
        VAL[FluentValidation\nPipeline Behaviour]
    end

    subgraph Domain ["Domain Layer (ElantilTask.Domain)"]
        IGR[IPlayerWalletGrain]
        EVT[Domain Events\nFundsAdded / FundsDeducted\nDeductionRejected]
        EXC[Domain Exceptions\nInsufficientFundsException\nWalletNotFoundException]
    end

    subgraph Grains ["Grains (ElantilTask.Grains)"]
        GRN[PlayerWalletGrain\nOrleans Actor — one per playerId]
        STA[PlayerWalletState\nBalance · Version · LastTxId]
    end

    subgraph Infrastructure ["Infrastructure (ElantilTask.Infrastructure)"]
        REP[TransactionRepository\nDapper]
        PUB[KafkaEventPublisher\nConfluentKafka]
        ORL[Orleans AdoNet Storage\nNpgsql]
        MIG[EF Core Migrations\nschema-only, not used at runtime]
    end

    subgraph External ["External Resources"]
        PG[(PostgreSQL\nOrleansStorage tables\nwallet_transactions)]
        KF([Kafka\nwallet-events topic])
    end

    EP --> MW --> HDL
    HDL --> VAL
    HDL --> IGR
    GRN -.implements.-> IGR
    GRN --> STA
    GRN --> REP
    GRN --> PUB
    ORL --> PG
    REP --> PG
    MIG -.migrations only.-> PG
    PUB --> KF
```

---

## 5. .NET Aspire Wiring

Aspire's `AppHost` is the composition root. At development time it launches Postgres and Kafka in Docker
containers and injects typed connection strings into dependent services via environment variables.

### AppHost Composition (conceptual)

```
// AppHost/Program.cs
var postgres = builder.AddPostgres("postgres")
                      .AddDatabase("walletdb");

var kafka = builder.AddKafka("kafka");

builder.AddProject<Projects.ElantilTask_Api>("wallet-api")
       .WithReference(walletdb)
       .WithReference(kafka);
```

### API / Silo Host Composition (conceptual)

The API project is simultaneously the Orleans silo host (co-hosted model — one process). Orleans is
configured in the API `Program.cs`:

```
// API/Program.cs
builder.AddNpgsqlDataSource("walletdb");           // Aspire injects connection string
builder.AddKafkaProducer<string, string>("kafka");  // Aspire Confluent integration

builder.UseOrleans(silo => {
    silo.UseAdoNetClustering(opts => { opts.Invariant = "Npgsql"; });
    silo.AddAdoNetGrainStorage("wallet-storage", opts => { opts.Invariant = "Npgsql"; });
});
```

The `ServiceDefaults` extension configures:
- OpenTelemetry traces + metrics + logs → OTEL Collector
- ASP.NET health check endpoints (`/health`, `/alive`)
- Default Polly resilience pipelines on HttpClient

### Resource Lifecycle

| Resource         | Dev (Aspire)           | Production target             |
|------------------|------------------------|-------------------------------|
| PostgreSQL        | Docker container       | Managed (RDS / Azure DB)      |
| Kafka             | Docker container       | Managed (MSK / Confluent)     |
| Orleans Clustering | Postgres AdoNet       | Same                          |
| Grain Storage     | Postgres AdoNet        | Same                          |

---

## 6. Orleans Grain Design

### Grain Identity

```
IPlayerWalletGrain : IGrainWithGuidKey
Grain key = PlayerId (Guid)
```

One grain instance per player. Orleans ensures only one activation exists cluster-wide. All calls for
a given player are dispatched to that single activation, which is single-threaded — this eliminates
balance race conditions without explicit locks.

### Grain State

```
PlayerWalletState {
    Balance               : decimal          // current balance; invariant: >= 0
    Version               : long             // monotonically increasing; used as persistence ETag
    LastTransactionId     : Guid?            // idempotency key for last accepted command
    LastTransactionResult : TransactionSnapshot?  // cached result for idempotency replay
    UpdatedAt             : DateTimeOffset
}

TransactionSnapshot {
    TransactionId  : Guid
    Amount         : decimal
    NewBalance     : decimal
    Status         : string   // "Completed" | "Rejected"
    ProcessedAt    : DateTimeOffset
}
```

### Grain Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Dormant : grain not yet activated
    Dormant --> Active : first request → state loaded from Postgres (one DB read)
    Active --> Active : mutation processed → WriteStateAsync() (one DB write)
    Active --> Deactivating : idle timeout (default 2 min, configurable)
    Deactivating --> Dormant : final state flushed to Postgres
```

Balance reads hit the in-memory grain — zero DB round-trips after first activation.

### Grain Interface

```
IPlayerWalletGrain {
    Task<BalanceResult>     GetBalance    (CancellationToken ct)
    Task<TransactionResult> AddFunds      (AddFundsGrainRequest  req, CancellationToken ct)
    Task<TransactionResult> DeductFunds   (DeductFundsGrainRequest req, CancellationToken ct)
}
```

### Mutating Method Execution Order

```
1. Check idempotency  →  if TransactionId matches LastTransactionId, return cached result
2. Validate domain    →  amount > 0; sufficient balance for DeductFunds
3. Compute new state  →  update balance, increment version
4. WriteStateAsync()  →  persist grain state to Postgres (throws on failure → caller gets 503)
5. InsertTransaction  →  append to wallet_transactions via ITransactionRepository
6. PublishEvent       →  send to Kafka via IEventPublisher (fire-and-observe)
7. Return result
```

Steps 5–6 failing after step 4 is a known partial-failure risk (see §14).

---

## 7. Database Schema

### Grain State Tables (Orleans-managed)

AdoNet scripts (shipped with `Orleans.Persistence.AdoNet`) create `OrleansStorage` and Orleans
clustering tables. These are applied once at startup via `ExecuteSqlScriptAtStartup` or a migration
task. **Do not modify these tables manually.**

### Application-managed Tables

```sql
CREATE TABLE wallet_transactions (
    id              UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    player_id       UUID            NOT NULL,
    transaction_id  UUID            NOT NULL,            -- caller-supplied idempotency key
    type            VARCHAR(20)     NOT NULL,            -- 'ADD_FUNDS' | 'DEDUCT_FUNDS'
    amount          NUMERIC(18,4)   NOT NULL CHECK (amount > 0),
    balance_before  NUMERIC(18,4)   NOT NULL CHECK (balance_before >= 0),
    balance_after   NUMERIC(18,4)   NOT NULL CHECK (balance_after >= 0),
    status          VARCHAR(20)     NOT NULL,            -- 'COMPLETED' | 'REJECTED'
    correlation_id  UUID,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- Prevents double-insertion for the same transaction
CREATE UNIQUE INDEX uix_wallet_transactions_txid
    ON wallet_transactions(transaction_id);

-- Supports per-player history queries
CREATE INDEX ix_wallet_transactions_player_created
    ON wallet_transactions(player_id, created_at DESC);
```

**Rejected deductions** are recorded with `status = 'REJECTED'` and `balance_after = balance_before`
to maintain a complete audit trail.

### Schema Management Strategy

EF Core is used **exclusively for migrations** (`dotnet ef migrations add`). No `DbContext` is
referenced at runtime. All runtime SQL is issued via Dapper through `ITransactionRepository`.
This is the "EF for DDL, Dapper for DML" pattern — see Decision 2.

---

## 8. Kafka Event Schema

### Topic Configuration

| Property         | Value                                      |
|------------------|--------------------------------------------|
| Topic name       | `wallet-events`                            |
| Partitions       | 12                                         |
| Partition key    | `playerId` (string) — guarantees per-player ordering |
| Value format     | JSON (UTF-8, System.Text.Json)             |
| Retention        | 7 days                                     |
| Replication      | 3 (production)                             |

### Event Envelope (all event types share this schema)

```json
{
  "eventId":        "3f2504e0-4f89-11d3-9a0c-0305e82c3301",
  "eventType":      "FundsAdded",
  "schemaVersion":  1,
  "occurredAt":     "2026-05-23T12:00:00.000Z",
  "correlationId":  "uuid",
  "playerId":       "uuid",
  "transactionId":  "uuid",
  "amount":         100.00,
  "balanceBefore":  500.00,
  "balanceAfter":   600.00,
  "rejectionReason": null
}
```

| `eventType`         | `balanceAfter`             | `rejectionReason`    |
|---------------------|----------------------------|----------------------|
| `FundsAdded`        | `balanceBefore + amount`   | `null`               |
| `FundsDeducted`     | `balanceBefore - amount`   | `null`               |
| `DeductionRejected` | `balanceBefore` (unchanged)| `"InsufficientFunds"`|

### Producer Configuration (Confluent.Kafka)

```
acks                = all          (leader + ISR replicas confirm)
enable.idempotence  = true         (producer-level dedup on retries)
retries             = 3
retry.backoff.ms    = 100
linger.ms           = 5            (micro-batching; negligible latency impact)
```

Delivery reports are awaited asynchronously; failures are logged as structured errors and a dead-letter
metric is incremented. The caller still receives a success response because the balance was already
committed to Postgres.

---

## 9. API Contract

### Base path: `/api/v1/wallets`

All endpoints accept and return `application/json`. A `Swagger UI` is available at `/swagger`.

---

#### `POST /{playerId}/deposit`

Adds funds to a player's wallet.

**Request body**
```json
{
  "transactionId": "uuid",      // required — caller-generated idempotency key (UUID v4)
  "amount": 100.00,             // required — must be > 0, max 4 decimal places
  "correlationId": "uuid"       // optional — propagated through logs and events
}
```

**200 OK**
```json
{
  "transactionId": "uuid",
  "playerId":      "uuid",
  "amount":        100.00,
  "newBalance":    600.00,
  "processedAt":   "2026-05-23T12:00:00Z"
}
```

**400 Bad Request** (FluentValidation failure)
```json
{
  "type":          "ValidationError",
  "errors":        { "amount": ["Must be greater than zero"] },
  "correlationId": "uuid"
}
```

---

#### `POST /{playerId}/withdraw`

Deducts funds from a player's wallet if sufficient balance exists.

**Request body** — same shape as `/deposit`

**200 OK** — same shape as deposit success

**422 Unprocessable Entity** (insufficient funds)
```json
{
  "type":             "InsufficientFunds",
  "message":          "Insufficient funds",
  "currentBalance":   50.00,
  "requestedAmount":  100.00,
  "correlationId":    "uuid"
}
```

---

#### `GET /{playerId}/balance`

Returns the current in-memory balance. No DB read if grain is active.

**200 OK**
```json
{
  "playerId": "uuid",
  "balance":  550.00,
  "asOf":     "2026-05-23T12:00:00Z"
}
```

**404 Not Found** — player grain has never been activated (no prior transactions)

---

### HTTP Status Code Mapping

| Scenario                         | HTTP Status                 |
|----------------------------------|-----------------------------|
| Success                          | 200 OK                      |
| Validation failure               | 400 Bad Request             |
| Insufficient funds               | 422 Unprocessable Entity    |
| Idempotent replay                | 200 OK (cached result)      |
| Player never transacted          | 404 Not Found               |
| Orleans silo unavailable         | 503 Service Unavailable     |
| Unexpected exception             | 500 Internal Server Error   |

### Correlation Header

Callers may supply `X-Correlation-Id: <uuid>` on any request. The service reads it (or generates one
if absent) and echoes it as a response header and in all error response bodies.

---

## 10. CQRS Request Flow

```mermaid
sequenceDiagram
    participant C  as HTTP Client
    participant EP as Minimal API Endpoint
    participant MW as Exception + Correlation Middleware
    participant MED as MediatR
    participant VAL as FluentValidation Behaviour
    participant HDL as AddFundsCommandHandler
    participant GC  as Orleans GrainClient
    participant GRN as PlayerWalletGrain
    participant DB  as PostgreSQL
    participant KF  as Kafka

    C->>EP: POST /api/v1/wallets/{id}/deposit
    EP->>MW: pass through
    MW->>MED: Send(AddFundsCommand)
    MED->>VAL: Validate pipeline behaviour
    VAL-->>MED: valid (or throw ValidationException → 400)
    MED->>HDL: Handle(command, ct)
    HDL->>GC: GetGrain<IPlayerWalletGrain>(playerId)
    GC->>GRN: AddFunds(request, ct)
    GRN->>GRN: idempotency check
    GRN->>GRN: apply domain logic
    GRN->>DB: WriteStateAsync (grain state via AdoNet)
    GRN->>DB: INSERT wallet_transactions (Dapper)
    GRN->>KF: Produce FundsAdded event (async delivery report)
    GRN-->>GC: TransactionResult
    GC-->>HDL: result
    HDL-->>EP: AddFundsResponse DTO
    EP-->>C: 200 OK + JSON body
```

---

## 11. Idempotency Design

### Mechanism

Each mutating request carries a `transactionId` (UUID v4, caller-generated). The grain stores:
- `LastTransactionId` — the UUID of the most recently accepted command
- `LastTransactionResult` — the result snapshot that was returned

**On receipt of a command:**
```
if command.TransactionId == state.LastTransactionId
    → return state.LastTransactionResult   // replay; zero side-effects
else
    → execute normally; update LastTransactionId + LastTransactionResult; WriteStateAsync()
```

Because the result snapshot lives in persisted grain state, replays survive grain reactivation
(e.g., after silo restart).

### Scope & Acknowledged Shortcut

Only the **last** transaction is retained in grain state. This correctly handles the primary
production scenario (client retries a timed-out request) but does not handle:
- Retries for older non-final transactions
- Concurrent duplicate requests arriving simultaneously at different silos

Production remedy: maintain a time-windowed hash of accepted `transactionId` values in an external
Redis store (TTL = 24 h). This is deferred and explicitly documented as a known limitation.

### Kafka-level Idempotency

`enable.idempotence=true` on the Confluent producer prevents broker-side duplicates from network-level
retries. The `transactionId` is also embedded in each event payload so downstream consumers can
independently deduplicate if needed.

---

## 12. Error Handling

### Domain Exception Hierarchy

```
WalletException (base, inherits Exception)
├── InsufficientFundsException     → mapped to HTTP 422
├── WalletNotFoundException        → mapped to HTTP 404
└── WalletValidationException      → mapped to HTTP 400 (belt-and-suspenders)
```

### Global Exception Middleware

Registered as the outermost middleware before the routing pipeline. Catches exceptions, builds an
RFC 7807 `ProblemDetails` response, appends `correlationId`, and logs via structured logger.

```
Middleware catch table:
  ValidationException (FluentValidation)  → 400  + field-level errors
  InsufficientFundsException              → 422  + balance/amount details
  WalletNotFoundException                 → 404
  OrleansMessageRejectedEx / SiloEx       → 503  + Retry-After: 1
  OperationCanceledException              → 499  (client disconnected — logged at Debug, not Error)
  * catch-all                             → 500  + safe generic message; full stack in log only
```

All error responses include `correlationId` for cross-system tracing.

### Kafka Failure Handling

Kafka publish is **fire-and-observe** (awaited asynchronously, not blocking the grain return):
1. Delivery confirmed → success metric incremented.
2. Delivery failed after retries → structured error log (`playerId`, `transactionId`, `correlationId`);
   dead-letter counter incremented; grain still returns success to caller.

**Risk acknowledged**: the balance is durable in Postgres but the event is lost. Production fix is
the transactional outbox pattern (write events to a `wallet_outbox` table in the same DB transaction,
publish via a CDC or polling relay process). Deferred.

### Cancellation Token Propagation

`CancellationToken` is accepted by every endpoint and threaded through:
```
Endpoint  →  MediatR Send(cmd, ct)  →  Handler  →  IGrainClient call  →  Grain method
```
All async DB and Kafka calls receive the token. `OperationCanceledException` is caught in the
middleware and logged at Debug (not Error) to avoid alert noise from normal client disconnects.

---

## 13. Performance Considerations

| Concern | Design choice | Rationale |
|---|---|---|
| Per-player race conditions | Orleans actor model | Serialized per grain, no application-level locking |
| Balance reads | In-memory grain | Zero DB round-trip after first activation |
| DB write per mutation | Single `WriteStateAsync` | One network round-trip; reuse Npgsql connection pool |
| Transaction log write | Single Dapper `INSERT` | Lightweight; happens inside grain call |
| Kafka produce | `linger.ms=5`, async delivery report | Non-blocking; micro-batching for throughput |
| Connection pooling | Npgsql built-in pool via Aspire | Shared pool; tune `MaxPoolSize` per load |
| Grain cold start | Orleans lazy activation | First request per player pays one DB read; amortised |

**Expected bottleneck at 15 K writes/s**: ~30 K Postgres row writes (grain state + transaction log).
Mitigate with Npgsql pool sizing, Postgres `synchronous_commit = off` on the transaction log table
(acceptable for an audit log), and read-replica offloading for history queries.

---

## 14. Top Risks & Mitigations

| # | Risk | Likelihood | Impact | Mitigation / Status |
|---|---|---|---|---|
| 1 | **Partial write** — grain state committed, transaction log or Kafka publish fails | Medium | High | Accepted for MVP; outbox pattern is the fix |
| 2 | **Schema evolution** — grain state JSON deserialization breaks after field changes | Medium | High | Version the state DTO; use `[JsonIgnore(Condition = WhenWritingNull)]` |
| 3 | **Connection pool exhaustion** at 15 K writes/s | Medium | High | Tune Npgsql `MaxPoolSize`; monitor with OTEL |
| 4 | **Orleans cold-start flood** — many grains activating simultaneously after deploy | Low | Medium | Stagger load or pre-warm silos |
| 5 | **Hot grain** — single player flooding service | Low | Medium | Rate limiting at API gateway (out of scope) |
| 6 | **Kafka lag** — downstream consumers fall behind | Low | Low | Backpressure on consumers; wallet service unaffected |
| 7 | **No 2PC** between Postgres and Kafka | High (by design) | Medium | Accepted; transactional outbox deferred |

---

## 15. Milestones

| # | Milestone | Key deliverables | Est. |
|---|---|---|---|
| M1 | Solution scaffold + Aspire wiring | Projects created; Postgres + Kafka containers start; AppHost dashboard accessible | 30 min |
| M2 | Orleans grain + Postgres persistence | Grain activates; state round-trips to DB; AdoNet scripts applied | 45 min |
| M3 | HTTP API (CQRS + validation + Swagger) | All 3 endpoints wired; FluentValidation pipeline; Swagger UI; correlation middleware | 60 min |
| M4 | Grain logic + idempotency + transaction log | AddFunds / DeductFunds / GetBalance complete; wallet_transactions inserts; idempotency replay | 60 min |
| M5 | Kafka event publishing | FundsAdded / FundsDeducted / DeductionRejected published; producer config tuned | 30 min |
| M6 | Component tests | xUnit + TestCluster; functional coverage of all 3 operations + rejection + idempotency | 45 min |
| M7 | NBomber benchmarks | 1 000 rps × 5 min per endpoint; mean / p95 / p99 / stddev reported | 30 min |

**Total estimated: ~5.5 hours**
