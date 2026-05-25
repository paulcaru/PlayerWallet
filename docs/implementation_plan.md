# Implementation Plan — Player Wallet Microservice

## Solution Layout

```
PlayerWallet.sln
├── src/
│   ├── PlayerWallet.AppHost/
│   ├── PlayerWallet.ServiceDefaults/
│   ├── PlayerWallet.Api/
│   ├── PlayerWallet.Application/
│   ├── PlayerWallet.Domain/
│   ├── PlayerWallet.Grains/
│   └── PlayerWallet.Infrastructure/
└── tests/
    ├── PlayerWallet.ComponentTests/
    └── PlayerWallet.Benchmarks/
```

---

## NuGet References per Project

| Package | AppHost | ServiceDefaults | Api | App | Domain | Grains | Infra | Tests | Bench |
|---|---|---|---|---|---|---|---|---|---|
| `Aspire.Hosting.AppHost` | ✓ | | | | | | | | |
| `Microsoft.Extensions.ServiceDiscovery` | | ✓ | | | | | | | |
| `OpenTelemetry.Extensions.Hosting` | | ✓ | | | | | | | |
| `Microsoft.AspNetCore.OpenApi` | | | ✓ | | | | | | |
| `Swashbuckle.AspNetCore` | | | ✓ | | | | | | |
| `MediatR` | | | ✓ | ✓ | | | | | |
| `FluentValidation.DependencyInjectionExtensions` | | | | ✓ | | | | | |
| `Microsoft.Orleans.Core.Abstractions` | | | | | ✓ | | | | |
| `Microsoft.Orleans.Core` | | | ✓ | | | ✓ | | | |
| `Microsoft.Orleans.Server` | | | ✓ | | | | | | |
| `Microsoft.Orleans.Persistence.AdoNet` | | | ✓ | | | | | | |
| `Microsoft.Orleans.Clustering.AdoNet` | | | ✓ | | | | | | |
| `Dapper` | | | | | | | ✓ | | |
| `Npgsql` | | | | | | | ✓ | | |
| `Aspire.Npgsql` | | | ✓ | | | | | | |
| `Microsoft.EntityFrameworkCore.Design` | | | | | | | ✓ | | |
| `Npgsql.EntityFrameworkCore.PostgreSQL` | | | | | | | ✓ | | |
| `Confluent.Kafka` | | | | | | | ✓ | | |
| `Aspire.Confluent.Kafka` | | | ✓ | | | | | | |
| `Microsoft.Orleans.TestingHost` | | | | | | | | ✓ | |
| `Microsoft.NET.Test.Sdk` | | | | | | | | ✓ | ✓ |
| `xunit` | | | | | | | | ✓ | |
| `Testcontainers.PostgreSql` | | | | | | | | ✓ | |
| `Testcontainers.Kafka` | | | | | | | | ✓ | |
| `NBomber` | | | | | | | | | ✓ |
| `NBomber.Http` | | | | | | | | | ✓ |

---

## Quick Reference

### Request Headers

| Header | Endpoints | Required |
|---|---|---|
| `X-Player-Id` | All | Yes |
| `Idempotency-Key` | POST only | Yes |
| `X-Correlation-Id` | All | No |

### Endpoints

| Method | Path | Handler |
|---|---|---|
| POST | `/api/v1/wallets/deposit` | `AddFundsCommandHandler` |
| POST | `/api/v1/wallets/withdraw` | `DeductFundsCommandHandler` |
| GET | `/api/v1/wallets/balance` | `GetBalanceQueryHandler` |

### Grain State Fields (JSON names are the on-disk contract)

| C# property | JSON key | Notes |
|---|---|---|
| `IsInitialized` | `init` | false until first AddFunds succeeds |
| `Balance` | `balance` | invariant: >= 0 |
| `Version` | `version` | monotonically increasing ETag |
| `LastTransactionId` | `last_txid` | L1 idempotency key |
| `LastTransactionResult` | `last_tx` | L1 idempotency snapshot |
| `UpdatedAt` | `updated` | last mutation timestamp |

### Grain Mutation Order (AddFunds / DeductFunds)

```
1.  L1 check       — if TransactionId == LastTransactionId → return cached / 422
2.  L2 check       — SELECT wallet_transactions WHERE transaction_id = @id
3.  Init check     — DeductFunds/GetBalance: !IsInitialized → 404
4.  Domain validate — amount > 0; balance >= amount for DeductFunds
5.  Capture rollback — save original Balance, Version, IsInitialized
6.  Apply in-memory — update state fields
7.  WriteStateAsync — on failure: restore captured values, throw (→ 503)
8.  L3 + DB writes — INSERT ON CONFLICT DO NOTHING + SELECT + UPSERT wallet_balances
9.  Publish Kafka  — fire-and-observe; failure: log + metric, do not throw
10. Return result
```

---

## Milestones

---

### M1 — Solution Scaffold + Aspire Wiring ✓ COMPLETE

**Goal:** All projects exist, build successfully, and the Aspire dashboard shows Postgres and Kafka containers running.

**Tasks:**
1. `dotnet new sln -n PlayerWallet`
2. Create all 9 projects with correct SDK types:
   - `Aspire.AppHost` for `PlayerWallet.AppHost`
   - `Aspire.ServiceDefaults` for `PlayerWallet.ServiceDefaults`
   - `classlib` for Domain, Application, Grains, Infrastructure
   - `webapi` for `PlayerWallet.Api`
   - `xunit` for `PlayerWallet.ComponentTests`
   - `classlib` for `PlayerWallet.Benchmarks`
3. Add project references per the dependency rules in architecture.md §3
4. Wire `PlayerWallet.AppHost/Program.cs`: `AddPostgres("postgres").AddDatabase("walletdb")` + `AddKafka("kafka")`
5. Wire `PlayerWallet.Api/Program.cs`: `AddNpgsqlDataSource` + Orleans `UseAdoNetClustering` + `AddAdoNetGrainStorage`
6. Register `ServiceDefaults` in Api and confirm health endpoints respond
7. `dotnet build` — zero warnings, zero errors

**Done when:**
- `dotnet run --project PlayerWallet.AppHost` starts the dashboard
- Postgres and Kafka containers are green in the dashboard
- `/health` and `/alive` return 200 on the API project
- `WalletEndpointsTests.HealthCheck_ReturnsHealthyOrDegraded` passes
- `WalletEndpointsTests.AliveCheck_ReturnsAlive` passes
- `WalletEndpointsTests.SwaggerSpec_Returns200` passes

**Watch out:**
- Orleans AdoNet requires the clustering SQL scripts to be applied before the silo starts. Use `ExecuteSqlScriptAtStartup` or a `IStartupTask` to run the bundled scripts on first launch.
- Npgsql connection string must include `Timezone=UTC`

---

### M2 — Orleans Grain + Postgres Persistence ✓ COMPLETE

**Goal:** `PlayerWalletGrain` activates, persists `PlayerWalletState` to Postgres, and round-trips correctly.

**Tasks:**
1. Define `IPlayerWalletGrain` in `PlayerWallet.Domain`:
   - `Task<BalanceResult> GetBalance(CancellationToken ct)`
   - `Task<TransactionResult> AddFunds(AddFundsGrainRequest req, CancellationToken ct)`
   - `Task<TransactionResult> DeductFunds(DeductFundsGrainRequest req, CancellationToken ct)`
2. Define `PlayerWalletState` and `TransactionSnapshot` with all `[JsonPropertyName]` attributes
3. Implement `PlayerWalletGrain : Grain<PlayerWalletState>, IPlayerWalletGrain` in `PlayerWallet.Grains`:
   - `OnActivateAsync`: log activation, guard against negative balance invariant
   - Stub all three methods returning hardcoded results (real logic is M4)
4. Apply Orleans AdoNet SQL scripts via migration task
5. Confirm grain activates and state persists to `OrleansStorage` table
6. Set up `WalletApiFactory` in `PlayerWallet.ComponentTests`: `WebApplicationFactory<Program>` backed by `Testcontainers.PostgreSql` + `Testcontainers.Kafka`; override Aspire-registered singletons in `ConfigureServices`

**Done when:**
- Grain activates without error
- `OrleansStorage` table has a row after first grain call
- Grain reactivation loads the same state
- `WalletEndpointsTests.GetBalance_BeforeFirstDeposit_Returns404` passes
- `WalletEndpointsTests.OrleansStorage_ContainsGrainState_AfterDeposit` passes

**Watch out:**
- `[Reentrant]` must never be added to `PlayerWalletGrain`
- `[JsonPropertyName]` on every state field — the JSON name is the on-disk contract
- Orleans grain key is `Guid` (PlayerId), not `long` or `string`
- `PostgreSQL-Clustering.sql` on the Orleans GitHub `main` branch is missing `CleanupDefunctSiloEntriesKey` (added in `PostgreSQL-Clustering-3.7.0.sql` migration, never backported). Already appended to `db/orleans/02-clustering.sql` in this project.
- The Orleans AdoNet NuGet packages do **not** ship SQL scripts. `DbInitializer` applies them once on fresh install only.
- `OrleansStorage` is application data (grain state). Never drop it. If you encounter a stale dev schema, delete the Docker volume — do not add destructive logic to startup code.
- `WalletApiFactory.ConfigureServices` runs after `Program.cs` but before the DI container is built — swap Aspire-registered `NpgsqlDataSource` and `IProducer` singletons here. For Orleans options, use `PostConfigure` (Aspire's `UseOrleans` call captures the connection string before `ConfigureServices` callbacks fire; `PostConfigure` runs later and overwrites it).
- Testcontainers start one pair of containers per test class and share them across all tests in that class. Each test must use a unique `Guid` player ID to avoid cross-test state pollution.

---

### M3 — HTTP API (CQRS + ErrorOr + Validation + Swagger) ✓ COMPLETE

**Goal:** All three endpoints respond correctly, FluentValidation rejects bad input, Swagger UI is accessible, and correlation middleware propagates headers.

**Tasks:**
1. Define MediatR commands/queries in `PlayerWallet.Application`:
   - `AddFundsCommand { PlayerId, TransactionId, CorrelationId, Amount }`
   - `DeductFundsCommand { PlayerId, TransactionId, CorrelationId, Amount }`
   - `GetBalanceQuery { PlayerId, CorrelationId }`
2. Add `ValidationBehaviour<TRequest, TResponse>` pipeline behaviour
3. Add `FluentValidation` validators for all three commands/queries
4. Implement stub handlers (call grain stubs from M2)
5. Wire Minimal API endpoints in `PlayerWallet.Api`:
   - Read `X-Player-Id`, `Idempotency-Key`, `X-Correlation-Id` from headers
   - Dispatch via MediatR
6. Register `ExceptionHandlingMiddleware` — maps domain exceptions to RFC 7807 problem responses
7. Register `CorrelationMiddleware` — reads/generates `X-Correlation-Id`, adds to response
8. Add Swagger UI

**Done when:**
- `POST /api/v1/wallets/deposit` with missing/invalid `X-Player-Id` → 400
- `POST /api/v1/wallets/deposit` with `amount: -5` → 400 + field-level error
- Swagger UI renders all three endpoints at `/swagger`
- All responses include `X-Correlation-Id` header
- `WalletEndpointsTests.CorrelationMiddleware_SetsResponseHeader` passes
- `WalletEndpointsTests.CorrelationMiddleware_EchoesIncomingCorrelationId` passes
- `WalletEndpointsTests.ValidationPipeline_NegativeAmount_Returns400WithFieldDetail` passes
- `WalletEndpointsTests.Deposit_ZeroAmount_Returns400` passes
- `WalletEndpointsTests.Withdraw_ZeroAmount_Returns400` passes
- `WalletEndpointsTests.Deposit_MissingPlayerId_Returns400` passes
- `WalletEndpointsTests.Withdraw_MissingPlayerId_Returns400` passes
- `WalletEndpointsTests.Deposit_InvalidCurrencyCode_Returns400` passes

**Watch out:**
- Headers are mapped into the command at the endpoint level — FluentValidation validates the assembled command, not the raw HTTP headers
- `OperationCanceledException` → 499 (client disconnect) — log at Debug, not Error
- Correlation middleware and validation component tests are written at this milestone; they live in `WalletEndpointsTests.cs` alongside the business logic tests

---

### M4 — Grain Logic + Idempotency + Transaction Log ✓ COMPLETE

**Goal:** Full business logic implemented. Three-layer idempotency working. `wallet_transactions` and `wallet_balances` written on every mutation.

**Tasks:**
1. Write `db/app/01-app-tables.sql` with `wallet_transactions` and `wallet_balances` DDL (all columns, constraints, and indexes from architecture.md §7); apply on startup via `AppDbInitializer` hosted service
2. Define `ITransactionRepository` in `PlayerWallet.Application`
3. Implement `TransactionRepository` in `PlayerWallet.Infrastructure` (Dapper):
   - `FindAsync(transactionId)` — L2 lookup
   - `InsertAsync(...)` — INSERT ON CONFLICT DO NOTHING + SELECT
   - `UpsertBalanceAsync(...)` — UPSERT wallet_balances
4. Implement full grain mutation logic (10-step order from architecture.md §6):
   - L1 in-memory check
   - L2 DB lookup via `ITransactionRepository`
   - Domain validation (amount > 0, balance >= amount for deduct, IsInitialized)
   - Copy-on-write rollback pattern
   - `WriteStateAsync()`
   - L3 transaction log + balance upsert
5. Map `InsufficientFundsException` → 422, `WalletNotFoundException` → 404

**Done when:**
- `POST /deposit` 100.00 → 200; balance is 100.00
- `POST /withdraw` 150.00 → 422 insufficient funds
- `GET /balance` → 200 with correct balance
- `GET /balance` on unknown player → 404
- Retry `POST /deposit` with same `Idempotency-Key` → same result, no duplicate row in `wallet_transactions`
- `POST /deposit` TX-A → `POST /deposit` TX-B → retry TX-A → 200, original TX-A result returned (no double-credit)
- `WalletEndpointsTests.Deposit_WritesTransactionRecord_ToDatabase` passes
- `WalletEndpointsTests.Deposit_WritesBalanceProjection_ToDatabase` passes
- `WalletEndpointsTests.RejectedWithdraw_DoesNotUpdateBalanceProjection` passes
- `WalletEndpointsTests.AddFunds_Success_Returns200WithCorrectBalance` passes
- `WalletEndpointsTests.DeductFunds_Success_Returns200WithUpdatedBalance` passes
- `WalletEndpointsTests.DeductFunds_InsufficientFunds_Returns422` passes
- `WalletEndpointsTests.GetBalance_BeforeFirstDeposit_Returns404` passes
- `WalletEndpointsTests.GetBalance_AfterDepositsAndWithdrawals_ReturnsCorrectBalance` passes
- `WalletEndpointsTests.Idempotency_L1_ImmediateRetry_ReturnsSameResult_NoDuplicateCredit` passes
- `WalletEndpointsTests.Idempotency_L1_ImmediateRetryDeposit_ReturnsSameTransactionResult` passes
- `WalletEndpointsTests.Idempotency_SameKeyDifferentAmount_Returns422` passes
- `WalletEndpointsTests.Idempotency_RejectedDeduction_RemainsRejectedAfterTopUp` passes (critical correctness invariant)
- `WalletEndpointsTests.Withdraw_WithoutPriorDeposit_Returns404` passes
- `WalletEndpointsTests.Withdraw_Idempotency_SameKeyAndAmount_ReturnsSameResult_NoDuplicateDebit` passes
- `WalletEndpointsTests.Withdraw_Idempotency_SameKeyDifferentAmount_Returns422` passes
- `WalletEndpointsTests.Withdraw_InsufficientFunds_IdempotentRetry_Returns422_Consistently` passes
- `WalletEndpointsTests.Withdraw_InsufficientFunds_BalanceUnchanged` passes
- `WalletEndpointsTests.Withdraw_ExactBalance_SucceedsAndBalanceIsZero` passes

**Watch out:**
- Copy-on-write: capture `originalBalance`, `originalVersion`, `originalIsInitialized` before mutating; restore all three on `WriteStateAsync` failure
- After `INSERT ON CONFLICT DO NOTHING`, always `SELECT` the committed row — new or pre-existing
- `UPSERT wallet_balances` only on `status = 'COMPLETED'`; rejected deductions do not change the balance projection
- Component tests for idempotency and DB projection (L1, L2, L3, `wallet_transactions`, `wallet_balances`) are written at this milestone alongside the implementation; all live in `WalletEndpointsTests.cs`

---

### M5 — Kafka Event Publishing ✓ COMPLETE

**Goal:** `FundsAdded`, `FundsDeducted`, `DeductionRejected` events published to `wallet-events` topic with correct schema and producer settings.

**Tasks:**
1. Define event classes in `PlayerWallet.Domain`:
   - `WalletEventBase` (abstract, `[JsonPolymorphic]`)
   - `FundsAddedEvent`, `FundsDeductedEvent`, `DeductionRejectedEvent`
2. Define `IEventPublisher` in `PlayerWallet.Application`
3. Implement `KafkaEventPublisher` in `PlayerWallet.Infrastructure`:
   - Producer config: `acks=all`, `enable.idempotence=true`, `retries=3`, `retry.backoff.ms=100`, `linger.ms=5`
   - Partition key: `playerId.ToString()`
   - Fire-and-observe: await delivery report; log error + increment metric on failure; do not throw
4. Inject `IEventPublisher` into grain; publish at step 9 of mutation order

**Done when:**
- `kafka-console-consumer` on `wallet-events` shows events after each deposit/withdraw
- Each event has correct `eventType` discriminator and all required fields
- `DeductionRejected` uses `currentBalance`, not `balanceBefore`/`balanceAfter`
- Failed publish does not propagate an error to the caller
- `WalletEndpointsTests.KafkaEvent_FundsAdded_Published` passes
- `WalletEndpointsTests.KafkaEvent_FundsDeducted_Published` passes
- `WalletEndpointsTests.KafkaEvent_DeductionRejected_Published` passes

**Watch out:**
- `[JsonPolymorphic]` requires `System.Text.Json` — do not mix with `Newtonsoft.Json`
- Partition key must be set explicitly — `playerId.ToString()` — not left as null (would go to random partition, breaking per-player ordering)
- `enable.idempotence=true` requires `acks=all`; Confluent Kafka throws at construction if they conflict

---

### M6 — NBomber Benchmarks

**Goal:** Sustained-load report showing mean / p95 / p99 / stddev at 1 000 rps × 5 min for each endpoint.

**Tasks:**
1. Configure `PlayerWallet.Benchmarks` as a `dotnet test` project referencing NBomber + NBomber.Http
2. Start a test instance of the API (either `WebApplicationFactory<Program>` or a Docker container via Testcontainers)
3. Define three scenarios:
   - `DepositScenario`: `POST /api/v1/wallets/deposit`, unique `Idempotency-Key` per step, rate 1000 rps, duration 5 min
   - `WithdrawScenario`: same config, alternating with deposits to ensure balance > 0
   - `BalanceScenario`: `GET /api/v1/wallets/balance`, rate 1000 rps, duration 5 min
4. Assert p99 < 100 ms, error rate < 0.1 %
5. Save HTML report as test artefact

**Done when:**
- `dotnet test` runs benchmark and exits 0
- HTML report shows mean / p95 / p99 / stddev for all three scenarios
- No assertion failure on p99 / error rate

**Watch out:**
- NBomber's `RateLimiter` is in _arrivals per second_ — ensure the test doesn't inadvertently throttle below 1000 rps if the server is slow (use `Scenario.WithoutWarmUp()` only after baseline is established)
- Pre-seed player balances before the withdraw scenario to avoid 100 % `InsufficientFunds` responses

---

## Implementation Order

```
M1 → M2 → M3 → M4 → M5 → M6
```

Each milestone must pass its own "Done when" criteria before the next begins. M4 is the largest
milestone — plan for the most review time there. Tests are written alongside their respective
milestones (M2 sets up `WalletApiFactory`; M3 adds validation tests; M4 adds grain logic and
idempotency tests; M5 adds Kafka event tests). M6 benchmarks can begin once M5 is green.
