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
PlayerWallet/
├── src/
│   ├── PlayerWallet.AppHost/           # .NET Aspire orchestrator — composes all resources
│   ├── PlayerWallet.ServiceDefaults/   # Shared Aspire defaults: OTEL, health checks, resilience
│   ├── PlayerWallet.Api/               # Minimal API endpoints, middleware, Swagger, Program.cs
│   ├── PlayerWallet.Application/       # MediatR commands, queries, handlers, DTOs, validators
│   ├── PlayerWallet.Domain/            # Grain interfaces, domain events, exceptions, value objects
│   ├── PlayerWallet.Grains/            # Orleans grain implementations
│   ├── PlayerWallet.Infrastructure/    # Dapper repos, Kafka producer, DbUp migrations, Orleans wiring
│   └── PlayerWallet.Migrator/         # One-shot worker: runs DbUp scripts then exits
└── tests/
    ├── PlayerWallet.ComponentTests/    # xUnit + Orleans TestCluster component tests
    └── PlayerWallet.Benchmarks/        # NBomber sustained-load benchmarks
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
    subgraph API ["API Layer (PlayerWallet.Api)"]
        EP[Minimal API Endpoints]
        MW[Exception Middleware\nCorrelation Middleware]
        SW[Swagger / OpenAPI]
    end

    subgraph Application ["Application Layer (PlayerWallet.Application)"]
        CMD[Commands\nAddFundsCommand\nDeductFundsCommand]
        QRY[Queries\nGetBalanceQuery]
        HDL[MediatR Handlers]
        VAL[FluentValidation\nPipeline Behaviour]
    end

    subgraph Domain ["Domain Layer (PlayerWallet.Domain)"]
        IGR[IPlayerWalletGrain]
        EVT[Domain Events\nFundsAdded / FundsDeducted\nDeductionRejected]
        EXC[Domain Exceptions\nInsufficientFundsException\nWalletNotFoundException]
    end

    subgraph Grains ["Grains (PlayerWallet.Grains)"]
        GRN[PlayerWalletGrain\nOrleans Actor — one per playerId]
        STA[PlayerWalletState\nBalance · Version · LastTxId]
    end

    subgraph Infrastructure ["Infrastructure (PlayerWallet.Infrastructure)"]
        REP[TransactionRepository\nDapper]
        PUB[KafkaEventPublisher\nConfluentKafka]
        ORL[Orleans AdoNet Storage\nNpgsql]
        MIG[DbUp Migrations\nrun once by Migrator project]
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
    MIG -.schema init only.-> PG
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

var migrator = builder.AddProject<Projects.PlayerWallet_Migrator>("wallet-migrator")
                      .WithReference(walletdb)
                      .WaitFor(postgres);

builder.AddProject<Projects.PlayerWallet_Api>("wallet-api")
       .WithReference(walletdb)
       .WithReference(kafka)
       .WaitForCompletion(migrator);   // API does not start until schema is ready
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

Orleans serialises `PlayerWalletState` as a JSON blob inside `OrleansStorage`. All fields carry
stable `[JsonPropertyName]` values so that C# property renames never break deserialisation of
existing rows. The JSON name is the on-disk contract — it must never change without a two-deploy
migration cycle.

```
PlayerWalletState {
    [json: "init"]      IsInitialized         : bool             // false until first AddFunds succeeds
    [json: "balance"]   Balance               : decimal          // invariant: >= 0
    [json: "version"]   Version               : long             // monotonically increasing ETag
    [json: "last_txid"] LastTransactionId     : Guid?            // idempotency key for last command
    [json: "last_tx"]   LastTransactionResult : TransactionSnapshot?
    [json: "updated"]   UpdatedAt             : DateTimeOffset
}

TransactionSnapshot {
    [json: "txid"]    TransactionId : Guid
    [json: "amount"]  Amount        : decimal
    [json: "balance"] NewBalance    : decimal
    [json: "status"]  Status        : string        // "Completed" | "Rejected"
    [json: "at"]      ProcessedAt   : DateTimeOffset
}
```

`IsInitialized` distinguishes "wallet never funded" from "wallet with zero balance". Without it,
`GetBalance` on a new player returns 0 — incorrect for a PAM platform where a player exists in an
external system and a wallet only comes into existence on first deposit.

`EventPublished` is intentionally absent from `TransactionSnapshot`. Kafka reliability is handled
at the infrastructure level via Debezium CDC — not by tracking publish state in grain memory.
See Decision 8.

### Grain Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Dormant : grain not yet activated
    Dormant --> Active : first request → OnActivateAsync → state loaded from Postgres
    Active --> Active : mutation → copy-on-write → WriteStateAsync() → DB writes → Kafka
    Active --> Deactivating : idle timeout (default 2 min, configurable)
    Deactivating --> Dormant : OnDeactivateAsync → state already durable (written per mutation)
```

`OnActivateAsync` override: logs activation with `playerId` + loaded balance (Debug), guards
against a persisted negative balance (logs Error if invariant violated — should never happen).

Balance reads hit the in-memory grain — zero DB round-trips after first activation.

### Grain Interface

```
IPlayerWalletGrain {
    Task<BalanceResult>     GetBalance    (CancellationToken ct)
    Task<TransactionResult> AddFunds      (AddFundsGrainRequest  req, CancellationToken ct)
    Task<TransactionResult> DeductFunds   (DeductFundsGrainRequest req, CancellationToken ct)
}
```

**Non-reentrancy:** `PlayerWalletGrain` must never be marked `[Reentrant]`. Orleans grains are
non-reentrant by default — this is the correctness guarantee for the balance invariant. A reentrant
grain would allow interleaved awaits on the same grain, permitting concurrent balance mutations.

**CancellationToken:** Tokens are honoured for all local I/O inside the grain (Dapper, Kafka
producer). For cross-silo calls, Orleans does not transport a standard `CancellationToken` across
the network — cancellation at the grain boundary is best-effort. This is acceptable: the token
exists primarily to propagate client disconnects to DB/Kafka calls, not to cancel in-flight grain
messages.

### Mutating Method Execution Order

```
1.  L1 idempotency   →  if TransactionId == LastTransactionId:
                           if amount != LastTransactionResult.Amount → 422 IdempotencyConflict
                           return LastTransactionResult              → zero DB cost, in-memory

2.  IsInitialized    →  DeductFunds/GetBalance: if !IsInitialized throw WalletNotFoundException

3.  Domain validate  →  amount > 0; balance >= amount for DeductFunds

4.  Capture rollback →  save originalBalance, originalVersion, originalInit, originalLastTx*

5.  Apply in-memory  →  Balance, IsInitialized=true, Version++,
                        LastTransactionId, LastTransactionResult, UpdatedAt

6.  L2 DB write      →  INSERT wallet_transactions ... ON CONFLICT (transaction_id) DO NOTHING RETURNING *
                           RETURNING null (conflict fired):
                             restore captured in-memory values
                             SELECT existing wallet_transactions row
                             if amount differs → 422 IdempotencyConflict
                             return existing row  ← WriteStateAsync is NOT called
                           RETURNING row (new insert):
                             UPSERT wallet_balances
                             commit transaction → proceed to step 7

7.  WriteStateAsync  →  persist grain state to Postgres
                        only reached for confirmed new transactions
                        on failure: restore captured values, throw → caller gets 503

8.  Publish Kafka    →  CancellationToken.None — publish must not be dropped on client disconnect
                        failure: log + metric, do not throw

9.  Return result
```

**Step 6** handles all idempotency cases in a single DB round-trip. The `ON CONFLICT DO NOTHING`
unique constraint on `transaction_id` is the definitive gate — if it fires, the existing row is
fetched and returned immediately; in-memory state is restored and `WriteStateAsync` is never called.

**WriteStateAsync after the DB write** (step 7, not before) is the key invariant: grain state is
only persisted once the transaction is confirmed durable in Postgres. A duplicate arriving at step 6
never reaches step 7, so grain state cannot be corrupted by a replayed transaction. See Decision 7.

---

## 7. Database Schema

### Grain State Tables (Orleans-managed)

AdoNet scripts (shipped with `Orleans.Persistence.AdoNet`) create `OrleansStorage` and Orleans
clustering tables. These are applied once at startup via `ExecuteSqlScriptAtStartup` or a migration
task. **Do not modify these tables manually.**

### Application-managed Tables

```sql
CREATE TABLE wallet_transactions (
    id               UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    player_id        UUID            NOT NULL,
    transaction_id   UUID            NOT NULL,
    transaction_type VARCHAR(20)     NOT NULL
                         CHECK (transaction_type IN ('ADD_FUNDS', 'DEDUCT_FUNDS')),
    currency_code    CHAR(3)         NOT NULL DEFAULT 'USD',
    amount           NUMERIC(19,4)   NOT NULL CHECK (amount > 0),
    balance_before   NUMERIC(19,4)   NOT NULL CHECK (balance_before >= 0),
    balance_after    NUMERIC(19,4)   NOT NULL CHECK (balance_after >= 0),
    status           VARCHAR(20)     NOT NULL
                         CHECK (status IN ('COMPLETED', 'REJECTED')),
    correlation_id   UUID,
    created_at       TIMESTAMPTZ     NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC')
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

> **Timezone note:** All `TIMESTAMPTZ` defaults use `NOW() AT TIME ZONE 'UTC'` for explicit UTC
> intent. The Npgsql connection string must include `Timezone=UTC` so that the C# ↔ PostgreSQL
> DateTime conversion is consistently UTC at the driver level.

```sql
CREATE TABLE wallet_balances (
    player_id   UUID            PRIMARY KEY,
    balance     NUMERIC(19,4)   NOT NULL CHECK (balance >= 0),
    version     BIGINT          NOT NULL,
    updated_at  TIMESTAMPTZ     NOT NULL,
    created_at  TIMESTAMPTZ     NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC')
);
```

`wallet_balances` is a **SQL-queryable read projection** of the grain state. It is upserted by the
grain on every mutation (step 7 of the mutation order). The grain is the write authority; this table
exists for operational queries, disaster-recovery reads, and reporting — none of which can go through
the Orleans cluster under stress. The `version` column mirrors the grain's `Version` field so any
discrepancy between the two is detectable.

### CDC / Debezium Migration Path

`wallet_transactions` is deliberately structured as a **CDC-ready outbox**. Every column a
downstream consumer needs to reconstruct a domain event is present as a typed SQL column — not
buried in JSON. This means:

- **Today (MVP):** the grain publishes events to Kafka from code (fire-and-observe).
- **Future:** configure a Debezium PostgreSQL connector pointed at `wallet_transactions`. Debezium
  watches the WAL for INSERTs and emits one Kafka message per row — no application code involved.
  Remove `IEventPublisher` from the grain and the Kafka producer from Infrastructure.

The migration path requires no schema changes — only Debezium connector configuration and
consumer adaptation to the CDC envelope format. See Decision 8.

### Schema Management Strategy

DbUp runs all four SQL script layers (Orleans main, Orleans clustering, Orleans persistence,
application tables) in a single numbered sequence. Scripts are embedded resources in
`PlayerWallet.Infrastructure` and applied once by the `PlayerWallet.Migrator` worker project,
which exits after completion. Aspire's `WaitForCompletion(migrator)` ensures the API starts only
after the migrator exits with code 0. All runtime SQL is issued via Dapper through
`ITransactionRepository`. See Decision 2 and Decision 11.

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

### C# Event Model

Events use `[JsonPolymorphic]` inheritance (System.Text.Json, .NET 7+). The `eventType` field is
the type discriminator — `System.Text.Json` reads it first and returns the correct concrete type
on deserialisation. No custom `JsonConverter` needed. See Decision 9.

```
[JsonPolymorphic(TypeDiscriminatorPropertyName = "eventType")]
[JsonDerivedType(FundsAddedEvent,       "FundsAdded")]
[JsonDerivedType(FundsDeductedEvent,    "FundsDeducted")]
[JsonDerivedType(DeductionRejectedEvent,"DeductionRejected")]
WalletEventBase (abstract) {
    EventId       : Guid
    SchemaVersion : int              // bump on breaking change; consumers gate on this
    OccurredAt    : DateTimeOffset
    CorrelationId : Guid
    PlayerId      : Guid             // also used as Kafka partition key
    TransactionId : Guid
    CurrencyCode  : string           // ISO 4217; "USD" until multi-currency is built
}

FundsAddedEvent : WalletEventBase {
    Amount        : decimal
    BalanceBefore : decimal
    BalanceAfter  : decimal
}

FundsDeductedEvent : WalletEventBase {
    Amount        : decimal
    BalanceBefore : decimal
    BalanceAfter  : decimal
}

DeductionRejectedEvent : WalletEventBase {
    Amount          : decimal
    CurrentBalance  : decimal        // balance did not change; "before/after" would be misleading
    RejectionReason : string         // "InsufficientFunds"
}
```

`FundsAdded` and `FundsDeducted` share the same fields but remain separate concrete types.
Downstream consumers (bonus engine, fraud detector) subscribe to a specific type — they should not
need to filter on `eventType` inside their own handler.

### Event Schemas

#### FundsAdded
```json
{
  "eventType":     "FundsAdded",
  "eventId":       "uuid",
  "schemaVersion": 1,
  "occurredAt":    "2026-05-23T12:00:00.000Z",
  "correlationId": "uuid",
  "playerId":      "uuid",
  "transactionId": "uuid",
  "currencyCode":  "USD",
  "amount":        100.00,
  "balanceBefore": 500.00,
  "balanceAfter":  600.00
}
```

#### FundsDeducted
```json
{
  "eventType":     "FundsDeducted",
  "eventId":       "uuid",
  "schemaVersion": 1,
  "occurredAt":    "2026-05-23T12:00:00.000Z",
  "correlationId": "uuid",
  "playerId":      "uuid",
  "transactionId": "uuid",
  "currencyCode":  "USD",
  "amount":        50.00,
  "balanceBefore": 600.00,
  "balanceAfter":  550.00
}
```

#### DeductionRejected
```json
{
  "eventType":      "DeductionRejected",
  "eventId":        "uuid",
  "schemaVersion":  1,
  "occurredAt":     "2026-05-23T12:00:00.000Z",
  "correlationId":  "uuid",
  "playerId":       "uuid",
  "transactionId":  "uuid",
  "currencyCode":   "USD",
  "amount":         100.00,
  "currentBalance": 50.00,
  "rejectionReason": "InsufficientFunds"
}
```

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

All endpoints accept and return `application/json`. Swagger UI is available at `/swagger`.

### Request Headers

| Header | Endpoints | Required | Description |
|---|---|---|---|
| `X-Player-Id` | All | Yes | Player UUID. Simulates a JWT `sub` claim — see Decision 10 |
| `Idempotency-Key` | POST only | Yes | Caller-generated UUID v4 per unique intent |
| `X-Correlation-Id` | All | No | Propagated through logs, grain calls, and Kafka events; generated server-side if absent |

> **Security note:** `X-Player-Id` is trusted directly from the header because auth is out of
> scope. In production this header is ignored — `playerId` is extracted from the validated JWT
> token by auth middleware. Without that middleware, any caller can impersonate any player.
> This is an explicitly documented shortcut. See Decision 10.

### Response Headers

| Header | Description |
|---|---|
| `X-Correlation-Id` | Echoed from request or server-generated; present on all responses |

---

#### `POST /deposit`

Adds funds to the player identified by `X-Player-Id`.

**Request headers**
```
X-Player-Id:      3f2504e0-4f89-11d3-9a0c-0305e82c3301   (required)
Idempotency-Key:  7c9e6679-7425-40de-944b-e07fc1f90ae7   (required)
X-Correlation-Id: 9a4bbc4c-0bf0-40a8-a84c-b78e6ae68bde   (optional)
Content-Type:     application/json
```

**Request body**
```json
{ "amount": 100.00 }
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

**400 Bad Request** — missing/invalid header or body validation failure
```json
{
  "type":          "ValidationError",
  "errors":        { "amount": ["Must be greater than zero"] },
  "correlationId": "uuid"
}
```

---

#### `POST /withdraw`

Deducts funds from the player identified by `X-Player-Id` if sufficient balance exists.

**Request headers** — same as `/deposit`

**Request body** — same shape as `/deposit`

**200 OK** — same shape as deposit success

**422 Unprocessable Entity** — insufficient funds
```json
{
  "type":            "InsufficientFunds",
  "message":         "Insufficient funds",
  "currentBalance":  50.00,
  "requestedAmount": 100.00,
  "correlationId":   "uuid"
}
```

---

#### `GET /balance`

Returns the current in-memory balance for the player identified by `X-Player-Id`.
No DB read if the grain is active. No `Idempotency-Key` required — reads are naturally idempotent.

**Request headers**
```
X-Player-Id:      uuid   (required)
X-Correlation-Id: uuid   (optional)
```

**200 OK**
```json
{
  "playerId": "uuid",
  "balance":  550.00,
  "asOf":     "2026-05-23T12:00:00Z"
}
```

**404 Not Found** — player wallet has never been initialised (no prior deposit)

---

### HTTP Status Code Mapping

| Scenario | HTTP Status |
|---|---|
| Success | 200 OK |
| Missing / invalid header or body | 400 Bad Request |
| Insufficient funds | 422 Unprocessable Entity |
| Idempotent replay | 200 OK (cached result) |
| Wallet not initialised | 404 Not Found |
| Orleans silo unavailable | 503 Service Unavailable |
| Unexpected exception | 500 Internal Server Error |

### FluentValidation Scope

Headers are read by the endpoint and mapped into the MediatR command alongside body fields.
The FluentValidation pipeline behaviour validates the whole command — header-sourced and
body-sourced fields alike:

```
AddFundsCommand {
    PlayerId       : Guid       ← from X-Player-Id header
    TransactionId  : Guid       ← from Idempotency-Key header
    CorrelationId  : Guid?      ← from X-Correlation-Id header
    Amount         : decimal    ← from request body
}

Validation rules:
  PlayerId      → NotEmpty
  TransactionId → NotEmpty
  Amount        → GreaterThan(0), LessThanOrEqualTo(999999999.9999),
                  must have at most 4 decimal places
```

If the same `Idempotency-Key` is submitted with a different `amount`, the grain returns the
original result (idempotency wins). The API layer detects the mismatch and returns 422 with
`"type": "IdempotencyConflict"` rather than silently returning stale data to a confused caller.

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

    C->>EP: POST /api/v1/wallets/deposit (X-Player-Id, Idempotency-Key headers)
    EP->>MW: pass through
    MW->>MED: Send(AddFundsCommand) — headers mapped into command
    MED->>VAL: Validate pipeline behaviour
    VAL-->>MED: valid (or throw ValidationException → 400)
    MED->>HDL: Handle(command, ct)
    HDL->>GC: GetGrain<IPlayerWalletGrain>(playerId)
    GC->>GRN: AddFunds(request, ct)
    GRN->>GRN: L1 — check LastTransactionId (in-memory)
    alt L1 hit
        GRN-->>GC: cached TransactionResult (zero DB cost)
    else L1 miss
        GRN->>DB: L2 — SELECT wallet_transactions WHERE transaction_id = @id
        alt L2 hit
            GRN-->>GC: BuildResult(existing row)
        else L2 miss — new transaction
            GRN->>GRN: domain validation + apply state
            GRN->>DB: WriteStateAsync (grain state)
            GRN->>DB: L3 — INSERT ON CONFLICT DO NOTHING + SELECT + UPSERT balances
            GRN->>KF: Produce FundsAdded event (fire-and-observe)
            GRN-->>GC: TransactionResult
        end
    end
    GC-->>HDL: result
    HDL-->>EP: AddFundsResponse DTO
    EP-->>C: 200 OK + JSON body
```

---

## 11. Idempotency Design

### Three-Layer Mechanism

Every mutating request carries an `Idempotency-Key` header (UUID v4, caller-generated). Three
independent layers provide defence-in-depth — see Decision 7.

```mermaid
flowchart TD
    A[Receive command] --> B{L1: LastTransactionId\nin grain state?}
    B -- match, same amount --> C[Return cached result\nzero DB cost]
    B -- match, diff amount --> D[422 IdempotencyConflict]
    B -- no match --> E{L2: SELECT\nwallet_transactions}
    E -- found, same amount --> F[Return BuildResult row\none indexed SELECT]
    E -- found, diff amount --> D
    E -- not found --> G[Execute domain logic]
    G --> H[WriteStateAsync]
    H --> I[L3: INSERT ON CONFLICT\nDO NOTHING + SELECT]
    I --> J[Publish Kafka]
    J --> K[Return result]
```

#### L1 — Grain State Cache (in-memory, zero cost)

```
if command.TransactionId == state.LastTransactionId:
    if command.Amount != state.LastTransactionResult.Amount:
        throw IdempotencyConflictException          → 422
    return state.LastTransactionResult              → 200, no DB read
```

Covers the dominant scenario: client retries the most recent call after a network timeout.
Persisted in grain state so it survives grain deactivation and reactivation.

#### L2 — Database Lookup (one indexed SELECT)

```sql
SELECT id, transaction_type, amount, balance_before, balance_after, status, created_at
FROM   wallet_transactions
WHERE  transaction_id = @transactionId
```

Covers all historical transactions regardless of how many have occurred since L1 was written.
Executes on every L1 miss — which includes all new (non-duplicate) transactions. At 15K writes/s
this is 15K indexed point-reads/s on a UUID primary index; well within Postgres capacity.

On hit: compare `amount` against `existing.Amount`:
- Match → reconstruct and return original result
- Mismatch → 422 `IdempotencyConflict` (same key, different intent — caller bug)

#### L3 — Database Constraint (safety net, no extra query)

```sql
INSERT INTO wallet_transactions (player_id, transaction_id, transaction_type, ...)
VALUES (@playerId, @transactionId, ...)
ON CONFLICT (transaction_id) DO NOTHING;

-- Always fetch the committed row (new or pre-existing)
SELECT * FROM wallet_transactions WHERE transaction_id = @transactionId;
```

Enforced by `uix_wallet_transactions_txid`. Catches any race condition not covered by L1/L2 —
for example, a brief split-brain during silo failover where two grain activations briefly coexist.
The `SELECT` after the `ON CONFLICT` always returns exactly one row, so the caller always receives
a consistent response regardless of which path executed.

### IdempotencyConflict Response

Returned when the same `Idempotency-Key` is submitted with a different `amount`. This is a caller
error — the key represents a specific intent and must not be reused for a different operation.

```json
{
  "type":           "IdempotencyConflict",
  "message":        "Idempotency key already used with different parameters",
  "correlationId":  "uuid"
}
```

### External Cache Evaluation

An in-process `IMemoryCache` was considered and rejected — it is not co-located with the grain
across pods and is not durable. Redis was considered and rejected — L2 already provides complete
historical coverage; Redis would only save the ~1-2ms difference between a Redis GET and a
Postgres indexed SELECT on rare retry paths, at the cost of new infrastructure and a new failure
mode. A non-persisted in-memory dictionary inside the grain (not serialised) was identified as
the correct first evolution if L2 SELECT throughput becomes a measurable bottleneck — no new
infrastructure, no grain state overhead, effective within an activation session. See Decision 7.

### Kafka-level Idempotency

`enable.idempotence=true` on the Confluent producer prevents broker-side duplicates from
network-level retries. `transactionId` is embedded in every event payload so downstream consumers
can independently deduplicate if needed.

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
| M6 | NBomber benchmarks | 1 000 rps × 5 min per endpoint; mean / p95 / p99 / stddev reported | 30 min |

**Total estimated: ~5.5 hours**
