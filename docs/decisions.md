# Architecture Decision Records — Player Wallet Microservice

---

## Decision 1 — Orleans Grain Persistence Provider

**Decision:** Use the built-in Orleans ADO.NET persistence provider with Npgsql.

### Options Considered

| | ADO.NET (Npgsql) | Custom EF Core `IGrainStorage` | Marten Document Store |
|---|---|---|---|
| **Description** | Ships with Orleans; stores grain state as JSON in the `OrleansStorage` table using SQL scripts maintained by the Orleans team | Custom implementation of `IGrainStorage` backed by EF Core entities and `DbContext` | PostgreSQL document/event store library; can store grain state as documents and optionally source events |
| **Setup effort** | Low — run the bundled SQL scripts and configure the invariant | High — must implement `ReadStateAsync`, `WriteStateAsync`, `ClearStateAsync`, handle ETags manually | Medium — Marten has its own schema management, but the API is higher-level than raw Orleans |
| **Operational maturity** | Battle-tested across thousands of Orleans deployments | Fragile — every edge case in the storage contract must be implemented correctly | Marten is mature but adds a heavy dependency for what is effectively a key-value store |
| **Schema control** | Opaque JSON blob; not queryable via SQL | Full control — fields map to columns | Document stored as JSONB; queryable |
| **ETag / optimistic concurrency** | Handled automatically by Orleans | Must be reimplemented | Handled by Marten |
| **Fit for 4-6 h constraint** | Excellent | Poor | Acceptable but overkill |

### Rationale

The Orleans ADO.NET provider is the reference implementation for SQL-backed grain storage. It handles
ETags, optimistic concurrency, and JSON serialization correctly without custom code. Grain state is
not a reporting table — it does not need to be queryable column-by-column. Custom EF Core storage
introduces significant complexity for no functional gain, and Marten's event-sourcing model is
unnecessary when domain state is a simple balance value. Choosing the well-maintained, low-ceremony
built-in provider keeps the implementation within the 4-6 h window.

### Deferred Alternative — Manual Dapper State Management

During architecture review a fourth option was evaluated: abandon `IPersistentState<T>` entirely and
manage grain state manually via Dapper, loading state in `OnActivateAsync` and writing it inside a
shared DB transaction alongside the `wallet_transactions` and `wallet_balances` writes.

**The motivation:** Orleans' `WriteStateAsync()` uses its own internal connection and transaction.
Dapper writes use a separate connection. There is no way to make them atomic with the built-in
provider — the partial-write risk (grain state committed, transaction log not written) is structural,
not incidental.

**Why deferred:**

| Risk introduced | Detail |
|---|---|
| Manual ETag reimplementation | Orleans' optimistic concurrency check must be reimplemented as `WHERE version = @expected` in a Dapper UPSERT. Getting this wrong introduces a concurrency bug that the built-in provider currently prevents |
| Copy-on-write rollback still required | In-memory grain state must be restored on DB transaction failure — the pattern is the same, the failure point just moves |
| Version mismatch recovery path | Failover scenarios where the version check returns 0 rows need a defined recovery path (throw → client retries with same `transactionId`) |
| JSONB type handler | `last_tx_result` (idempotency snapshot) must remain JSONB; Dapper requires explicit type handler configuration for Npgsql JSONB columns |
| Kafka still outside the transaction | This change eliminates the state-vs-transaction-log partial write but not the DB-vs-Kafka partial write. Debezium remains the correct long-term fix for that gap |

**Acknowledged shortcut:** The partial-write risk between `WriteStateAsync()` and the Dapper
transaction log INSERT is documented and accepted for this implementation. The `wallet_transactions`
table is structured as a CDC-ready outbox (see Decision 8) so Debezium can close this gap in
production without code changes to the service. Manual state management remains the correct
production evolution if full atomicity is required before Debezium is available.

---

## Decision 2 — Application Table Data Access and Schema Migrations

**Decision:** Use Dapper for all runtime reads/writes against `wallet_transactions`; use DbUp
(plain SQL scripts, embedded resources) for schema migrations, run once as a separate
`PlayerWallet.Migrator` project that exits before the API starts.

### Options Considered — Runtime Data Access

| | Dapper (micro-ORM) | EF Core (full ORM) | Raw ADO.NET (Npgsql) |
|---|---|---|---|
| **Description** | Thin extension over ADO.NET; maps SQL results to C# objects | Full ORM with `DbContext`, change tracking, LINQ provider | Direct `NpgsqlCommand` / `NpgsqlDataReader` |
| **Performance** | Near-raw ADO.NET; ~1–2 µs per query overhead | Higher overhead from change tracking, proxy generation, expression compilation | Fastest; zero overhead |
| **Developer ergonomics** | Good — SQL strings are explicit; mapping is automatic | Excellent — LINQ queries, migration tooling, scaffolding | Poor — verbose, boilerplate-heavy |
| **Runtime complexity** | Low — one `IDbConnection`, one query | Medium — `DbContext` lifetime management, pool sizing | Low |
| **Type safety** | SQL strings are not compile-time verified | LINQ is compile-time verified | Not verified |

### Options Considered — Schema Migrations

| | DbUp (plain SQL) | EF Core Migrations | Flyway / Liquibase |
|---|---|---|---|
| **Description** | Lightweight .NET library; runs numbered SQL scripts in order; tracks applied scripts in a `SchemaVersions` table | Code-generated migration files from C# model; `dotnet ef database update` applies them | JVM-based migration tools; script-based; language-agnostic |
| **Control over SQL** | Full — scripts are hand-written SQL, committed to source control | Partial — EF generates SQL; can be overridden but not always readable | Full |
| **Dependency footprint** | `dbup-postgresql` NuGet only | EF Core, EF Core Design, EF Core Npgsql — adds ~5 MB | JVM runtime required |
| **Orleans schema compatibility** | Excellent — Orleans ships its own SQL scripts; paste directly into DbUp migration files | Poor — Orleans tables are not EF entities; EF cannot manage them | Excellent |
| **Migration as a job** | Natural — `DatabaseMigrator.Run()` returns bool; exit the process on completion | Awkward — requires `DbContext` host lifetime for a one-shot job | Natural |
| **Variable substitution gotcha** | PL/pgSQL `$func$` dollar-quoting conflicts with DbUp's preprocessor; fixed by mapping the delimiter names to their own values via `.WithVariables` | Not applicable — EF generates plain SQL without dollar-quoting | Not applicable |

### Rationale

Dapper is the right runtime choice: the `wallet_transactions` table is append-only with a single
insert and occasional point-lookups, requiring no change tracking, lazy loading, or LINQ. Dapper's
near-zero overhead is material at 15 K writes/s.

EF Core migrations were initially chosen but rejected when the Orleans tables were factored in.
Orleans ships its own PostgreSQL schema scripts (clustering tables, grain storage, reminders).
Those scripts are not EF entities — EF cannot generate or manage them. Maintaining two parallel
migration systems (EF for application tables, raw SQL for Orleans tables) introduces unnecessary
complexity and tooling friction.

DbUp manages all four schema layers — Orleans main, Orleans clustering, Orleans persistence, and
application tables — from a single numbered SQL sequence. Scripts are committed as embedded
resources in `PlayerWallet.Infrastructure` and executed at deploy time by a dedicated
`PlayerWallet.Migrator` worker that runs once and exits. Aspire's `WaitForCompletion(migrator)`
ensures the API starts only after the migrator process exits with code 0.

Raw ADO.NET was rejected for runtime access because the verbosity provides no benefit over Dapper
and increases the chance of error in result-mapping code.

---

## Decision 3 — Kafka Message Serialization Format

**Decision:** Use JSON (System.Text.Json) for Kafka event values.

### Options Considered

| | JSON (System.Text.Json) | Avro + Confluent Schema Registry | Protobuf (Google.Protobuf) |
|---|---|---|---|
| **Description** | UTF-8 JSON; built into .NET; no additional infrastructure | Binary format; requires running Confluent Schema Registry; contracts stored centrally | Binary format; schemas defined in `.proto` files; code generation required |
| **Payload size** | ~250–400 bytes per event | ~50–80 bytes per event (binary + schema ID) | ~40–70 bytes per event |
| **Schema evolution** | Manual (field addition is backward compatible; deletion is not) | Registry enforces compatibility rules (backward / forward / full) | `.proto` field numbering provides backward compatibility |
| **Operational overhead** | None | Schema Registry container + management | `.proto` files + `protoc` codegen step |
| **Consumer debugging** | Trivially human-readable | Requires registry to decode | Binary — requires tooling |
| **Fit for 4-6 h constraint** | Excellent | Poor — extra infra and configuration | Acceptable — but adds codegen step |

### Rationale

At the event volumes projected (~15 K/s), the payload-size difference between JSON and binary formats
is negligible (a few hundred KB/s on the wire). JSON is directly readable in Kafka UI tools without
decoding, which accelerates debugging during development and production investigation. Avro with Schema
Registry is the production-grade choice for large teams with strict consumer contract governance, but
standing up a registry is out of scope for a 4-6 h exercise. A `schemaVersion: 1` field is embedded
in every event envelope to enable a forward migration to Avro or Protobuf without breaking consumers.

---

## Decision 4 — HTTP API Surface Style

**Decision:** Use ASP.NET Core Minimal API with endpoint group classes.

### Options Considered

| | Minimal API (endpoint groups) | MVC Controllers (`[ApiController]`) | FastEndpoints |
|---|---|---|---|
| **Description** | Lightweight routing DSL introduced in .NET 6; feature-complete in .NET 10 | Traditional MVC pipeline with attribute routing, model binding, action filters | Third-party REPR-pattern library; one class per endpoint |
| **Boilerplate** | Low | Medium — controller scaffolding, action methods | Very low |
| **Swagger / OpenAPI** | First-class via `Microsoft.AspNetCore.OpenApi` | First-class via Swashbuckle or NSwag | Built-in |
| **FluentValidation integration** | Via MediatR pipeline behaviour (no MVC binding required) | Via action filters or MediatR | Built-in via endpoint-level validators |
| **CQRS / MediatR fit** | Excellent — endpoints are thin dispatchers to MediatR | Good — but adds MVC machinery on top | Good |
| **Framework lock-in** | Zero (Microsoft) | Zero (Microsoft) | Third-party dependency |
| **Learning curve** | Low for .NET developers | Low | Medium |

### Rationale

Minimal API is the idiomatic .NET 10 approach and aligns with the clean-architecture goal of keeping
the API layer as thin as possible. Endpoints are single-purpose lambdas or small handler methods that
do nothing except validate the route, dispatch a MediatR command, and map the result to HTTP. MVC
controllers add routing conventions, action filters, and model binding that are redundant when MediatR
already owns validation and dispatch. FastEndpoints is a good library but introduces a third-party
dependency that is unnecessary given Minimal API's maturity.

---

## Decision 5 — CQRS Dispatch Mechanism

**Decision:** Use MediatR for in-process CQRS command/query dispatch.

### Options Considered

| | MediatR | Direct handler injection (`ICommandHandler<T>`) | Wolverine |
|---|---|---|---|
| **Description** | Widely adopted mediator; `IRequest<T>` / `IRequestHandler<T,R>`; pipeline behaviours for cross-cutting concerns | Interfaces defined per command; handlers injected directly into endpoints | Full message bus + CQRS framework; supports local and distributed messaging |
| **Pipeline behaviours** | Yes — validation, logging, correlation via `IPipelineBehavior<T,R>` | Manual — must chain decorators | Yes — middleware pipeline |
| **Dependency on library** | MediatR NuGet | None | Wolverine NuGet (heavier) |
| **Learning curve** | Low — widely known | Low | Medium–High |
| **Fit for scope** | Excellent | Good for trivial apps; grows verbose | Overkill — Wolverine shines in distributed-messaging scenarios |
| **FluentValidation integration** | Standard `ValidationBehaviour` pattern | Manual | Built-in |

### Rationale

MediatR is the de-facto standard for in-process CQRS in the .NET ecosystem. Its pipeline behaviour
model provides a clean insertion point for FluentValidation, logging, and correlation without
cluttering handlers. The indirection cost (reflection-based dispatch) is immaterial at the request
rates in question — MediatR overhead is measured in microseconds, not milliseconds. Wolverine is
architecturally superior for distributed messaging but far exceeds the scope of this service, which
owns its own in-process dispatch only. Direct handler injection was rejected because the manual
decorator chain needed to replicate pipeline behaviours increases boilerplate significantly.

---

## Decision 6 — Performance Benchmark Tool

**Decision:** Use NBomber for the sustained-load benchmark (1 000 rps × 5 min per endpoint).

### Options Considered

| | NBomber | BenchmarkDotNet | k6 (external) |
|---|---|---|---|
| **Description** | .NET load testing framework; runs as a `dotnet test` project; produces HTML reports with p50/p95/p99/stddev | Micro-benchmark harness; measures single-method call performance with statistical rigor | Open-source load generator; independent process; scripted in JavaScript |
| **Sustained-load simulation** | Yes — first-class `RateLimiter(rate: 1000)` over a `TimeSpan` | No — designed for µs/ms micro-benchmarks, not sustained HTTP load | Yes — `constant arrival rate` executor |
| **Integration with .NET test suite** | Yes — runs as xUnit / NUnit project; CI friendly | Yes — but wrong tool for HTTP load | No — separate binary, separate CI step |
| **Metric output** | Mean, p50, p95, p99, StdDev, RPS, error rate | Mean, StdDev, Median, Alloc | Mean, p95, p99, throughput |
| **Setup effort** | Low — single NuGet package | Low | Medium — separate install, JS scripting |

### Rationale

The task requirement is a **sustained-load** test (1 000 rps for 5 minutes) producing p95/p99/mean/stddev
— this is a scenario benchmark, not a micro-benchmark. BenchmarkDotNet is excellent for measuring
allocations and nanosecond-level method performance but is not designed for HTTP load testing; using
it here would require significant workarounds and would produce misleading results. k6 is a capable
tool but runs as an external process, requires a separate install, and its JavaScript-based scripting
is an awkward fit for a .NET test suite. NBomber runs natively in a `dotnet test` project, produces
the exact statistics required, and its scenario API maps directly to the three endpoints.

---

## Decision 7 — Idempotency Strategy

**Decision:** Two-layer hybrid — L1 in-memory grain state cache (last 1), L2 `INSERT ... ON CONFLICT
DO NOTHING RETURNING *` which handles both new transactions and all historical duplicates in a
single round-trip. No separate pre-SELECT. No external cache.

### Options Considered

| | Grain state only (last 1) — original | Two-layer hybrid L1+L2 | Redis external cache |
|---|---|---|---|
| **Description** | `LastTransactionId` + `LastTransactionResult` in grain state; single entry only | L1: last-1 in grain state (zero cost); L2: `INSERT ... ON CONFLICT DO NOTHING RETURNING *` — conflict fires a follow-up SELECT, returning the existing row | Distributed cache keyed on `transactionId` with TTL; shared across pods |
| **Coverage** | Last transaction only — older retry re-executes | Complete — all historical transactions covered in one round-trip | Complete — all transactions within TTL |
| **Infrastructure** | None | None — uses existing `wallet_transactions` unique index | Redis cluster required |
| **Grain state overhead** | One snapshot (~150 bytes) | One snapshot (~150 bytes) — unchanged | Zero grain state for idempotency |
| **DB overhead per request** | Zero | One INSERT+UPSERT on new; one INSERT+SELECT on replay | One Redis GET per request |
| **Fatal gap** | TX-A → TX-B → retry TX-A executes again (double credit/debit) | None | None within TTL |
| **New failure mode** | None | None | Redis down → fall through or block mutations |
| **Fit for 4-6h constraint** | Excellent but incorrect | Excellent | Poor — new infrastructure |

### Rationale

The original last-1 design has a correctness gap: any retry of a non-final transaction silently
re-executes. For a financial service this is a double-credit or double-debit bug — unacceptable
regardless of probability. The fix cannot be accepted as an "acknowledged shortcut."

The two-layer design closes every gap using only infrastructure already in the design:

- **L1** (grain state, last 1) handles the dominant scenario — immediate retry after timeout — at
  zero cost. Persisted in grain state so it survives grain deactivation.
- **L2** (`INSERT ... ON CONFLICT DO NOTHING RETURNING *`) handles all remaining cases in a single
  DB round-trip. If `RETURNING` is non-null, the transaction is new — proceed to `WriteStateAsync`
  and Kafka publish. If `RETURNING` is null (conflict fired), select the existing row and return it
  immediately; `WriteStateAsync` is never called for a duplicate. The `ON CONFLICT DO NOTHING`
  unique constraint on `wallet_transactions.transaction_id` is the definitive gate.

**Why no separate pre-SELECT:** An early design had a standalone `SELECT ... WHERE transaction_id
= @id` before every INSERT as a second idempotency layer. This was removed: `ON CONFLICT
RETURNING *` already surfaces the conflict outcome in the same round-trip, making the pre-SELECT
redundant. The execution order was restructured so `WriteStateAsync` is called only after the
INSERT confirms `isNew = true`, eliminating the need for a separate guard query.

**Redis rejected:** The DB INSERT already handles all historical duplicates without new
infrastructure. Redis would only save the ~1-2ms difference on rare retry paths, at the cost of
a new failure mode (Redis unavailability strategy must be defined: fall-through means Redis adds
nothing; block means Redis takes down the wallet service).

**Persisted ring buffer rejected:** Storing N snapshots in grain state serialises them on every
`WriteStateAsync()` call. At N=1000 that is ~150KB per write × 15K writes/s = ~2.25 GB/s of grain
state writes. Impractical at any meaningful N.

**Non-persisted in-memory ring buffer (future evolution):** A plain `Dictionary<Guid, TransactionSnapshot>`
field inside the grain (not serialised, not part of `IPersistentState<T>`) would extend L1 coverage
to N entries within a single activation session at zero serialisation cost. This is the correct
first optimisation if L2 INSERT throughput becomes a bottleneck — requires no infrastructure change,
no grain state schema change, and no architectural revision. Deferred until profiling justifies it.

**IdempotencyConflict (same key, different amount):** Detected at L1 (amount comparison in-memory)
and at L2 (amount comparison after fetching the existing row). Returns 422 — this is a caller error,
not a retry.

---

## Decision 8 — Kafka Event Delivery Strategy

**Decision:** Publish events from grain code (fire-and-observe) for the MVP. Design
`wallet_transactions` as a CDC-ready outbox so that Debezium replaces in-code publishing in
production with no schema changes.

### Options Considered

| | Code-based publishing (grain publishes directly) | Transactional outbox pattern (application-managed relay) | CDC via Debezium (database-driven) |
|---|---|---|---|
| **Description** | Grain calls Confluent Kafka producer after `WriteStateAsync()`; awaits delivery report | Grain writes an `outbox` record atomically with state change; a separate worker reads and publishes | Debezium connector watches PostgreSQL WAL; emits a Kafka message per INSERT on `wallet_transactions`; no application Kafka code |
| **Atomicity** | None — grain state and Kafka publish are separate operations | Yes — outbox row written in same DB transaction as state | Yes — DB write is the source of truth; CDC captures it |
| **Application complexity** | Low | High — requires atomic write of grain state + outbox, which conflicts with Orleans' internal storage transaction | None beyond schema design |
| **Infrastructure added** | Confluent.Kafka NuGet | Outbox table + background relay worker | Debezium connector + Schema Registry (optional) |
| **Failure mode** | Event lost if producer fails after state write | Relay worker failure → delayed delivery, not loss | Connector failure → delayed delivery, not loss |
| **Orleans compatibility** | Simple — injected producer | Problematic — Orleans `WriteStateAsync` uses its own connection; a shared transaction requires abandoning the ADO.NET provider | Fully decoupled — Orleans and Debezium are independent |
| **Fit for 4-6 h constraint** | Excellent | Poor | Not deployable in assignment scope; viable as follow-up |

### Rationale

The transactional outbox pattern is the correct production answer but is architecturally
incompatible with Orleans' built-in ADO.NET persistence. Making grain state and an outbox write
atomic requires a shared DB transaction, which means writing a custom `IGrainStorage`
implementation — the complexity we explicitly rejected in Decision 1. The two decisions are
mutually constraining.

Debezium is the cleanest long-term answer and requires no application-level Kafka code at all.
The obstacle for this assignment is operational: Debezium needs a connector deployed alongside
the service, which is outside the Aspire `AppHost` scope and adds infrastructure setup time
incompatible with the 4-6 h constraint.

The pragmatic resolution: publish from grain code in the MVP (satisfies the assignment requirement),
and design `wallet_transactions` with every domain event field as a typed SQL column so that a
future Debezium connector can emit events with zero schema migration. The migration path is
Debezium connector configuration + consumer CDC envelope adaptation — no code changes to the
service itself.

**`EventPublished` flag rejected:** An `EventPublished: bool` field on `TransactionSnapshot` was
considered to allow idempotency replays to re-attempt failed Kafka publishes. This was dropped
because it solves a problem that Debezium makes irrelevant. Adding interim complexity for a
mechanism expected to be removed increases risk for no lasting benefit.

---

## Decision 9 — Kafka Event Schema Structure

**Decision:** Use `[JsonPolymorphic]` inheritance with a shared abstract base class and separate
concrete types per event. No generics.

### Options Considered

| | Single flat schema | Fully separate schemas | Envelope + `[JsonPolymorphic]` inheritance |
|---|---|---|---|
| **Description** | All three events share one class; fields irrelevant to a given event type are `null` | Three independent classes with no shared base; each serialises independently | Abstract `WalletEventBase` holds routing metadata; concrete derived types hold event-specific payload; `System.Text.Json` discriminates on `eventType` |
| **Null fields** | Yes — `rejectionReason: null` on every `FundsAdded`; `balanceAfter` misleading on `DeductionRejected` | None | None |
| **Consumer type safety** | No — consumers receive a fat object and must null-check | Yes — but consumers must handle all three shapes independently with no shared abstraction | Yes — deserialise to `WalletEventBase`, switch on concrete type |
| **Common field access** | Trivial — one class | Duplicated across three classes | Shared base — `correlationId`, `playerId`, `occurredAt` accessible without knowing the concrete type |
| **Schema evolution** | Adding a field to one event adds a nullable field to all | Per-event evolution; no cross-type impact | Per-type evolution on derived class; base class changes affect all |
| **C# modelling** | One class, simplest | Three independent classes | Abstract base + three derived; `[JsonPolymorphic]` handles discriminator automatically |
| **Custom converter needed** | No | No | No — `[JsonPolymorphic]` is built into `System.Text.Json` (.NET 7+) |

**Generics considered and rejected:** `WalletEvent<TPayload>` was evaluated. The generic type
parameter is erased at JSON serialisation time. A consumer must perform two-pass deserialisation
(envelope first, then payload based on `eventType`) which requires a custom `JsonConverter`.
`[JsonPolymorphic]` achieves the same type safety with no custom code.

### Rationale

The single flat schema fails the precision test: `rejectionReason: null` on every `FundsAdded`
message is noise, and `balanceAfter` on `DeductionRejected` equals `balanceBefore` — the field is
meaningless and misleading. `DeductionRejected` uses `currentBalance` to name the field correctly.

Fully separate schemas lose the shared abstraction. Consumers that only care about routing metadata
(`correlationId`, `playerId`, `occurredAt`) would need to handle three shapes to access fields that
are semantically identical across all events.

`[JsonPolymorphic]` inheritance gives both: a typed contract per event with no null fields, and a
shared base accessible without knowing the concrete type. It is built into `System.Text.Json` in
.NET 7+ with no custom converter, aligns with the CloudEvents envelope philosophy, and the
`eventType` discriminator is a top-level field — compatible with future Debezium CDC envelope
consumption and consumer-side routing.

`FundsAdded` and `FundsDeducted` share identical fields but remain separate concrete types.
Collapsing them into one class would force downstream consumers to filter on `eventType` inside
their own handlers — breaking the principle that a typed message is its own routing contract.

---

## Decision 11 — Orleans Clustering Provider

**Decision:** Use the ADO.NET clustering provider (Npgsql) in all environments, matching production.
Reject `UseLocalhostClustering` even in development.

### Options Considered

| | Localhost clustering (in-memory) | ADO.NET clustering (Npgsql) | Consul / ZooKeeper | Azure Table Storage |
|---|---|---|---|---|
| **Description** | Single-silo, in-memory membership table; built in; no infrastructure required | Membership table stored in PostgreSQL; same provider as grain storage | Distributed KV store used as membership oracle | Azure-specific; managed storage for membership |
| **Multi-silo support** | No — hardcoded single node | Yes — multiple silos register and discover each other via DB rows | Yes | Yes (Azure only) |
| **Infrastructure required** | None | PostgreSQL (already required) | Consul or ZooKeeper cluster | Azure subscription |
| **Schema required** | None | Three SQL scripts (OrleansMembership + OrleansSiloMetrics tables) shipped with Orleans | None (external service owns it) | None (Azure manages it) |
| **Dev/prod parity** | None — localhost clustering uses a fundamentally different code path | Full — same provider, same connection string, same behaviour | Partial — requires separate Consul/ZK in prod | Azure-only |
| **Complexity introduced** | Zero | Medium — membership SQL scripts must run before the silo starts; connection string must be available at `UseOrleans` call time | High — additional infrastructure to operate | Low but Azure-locked |
| **Test overhead** | None | `PostConfigure<AdoNetClusteringSiloOptions>` required in `WalletApiFactory` to patch the connection string after Aspire captures it at startup | N/A | N/A |

### Rationale

Localhost clustering was explicitly rejected despite being the simpler path. It provides zero
production parity: it is a single-node-only membership table held in memory — it cannot form a
real cluster, does not exercise the clustering code path, and masks issues that would only surface
in a multi-silo deployment (silo discovery, membership heartbeats, dead-silo eviction).

For a PAM wallet service where horizontal scaling under load is a stated requirement, using a
non-clustering provider in any environment creates a testing blind spot. A production incident in
the clustering layer would never have been exercised during development.

ADO.NET clustering uses PostgreSQL as the membership oracle — the same database already required
for grain storage. No additional infrastructure is introduced. The clustering SQL scripts (three
files, shipped by the Orleans team) are absorbed into the existing DbUp migration sequence at no
architectural cost.

### Complexity Introduced (honest assessment)

This choice added measurable complexity that would not exist with localhost clustering:

- **Three extra migration scripts** — Orleans clustering tables must exist before the first silo
  can register. This is what forced the separate `PlayerWallet.Migrator` project and the
  `WaitForCompletion(migrator)` Aspire dependency. With localhost clustering, the migrator project
  would only need to create the two application tables.

- **`PostConfigure` workaround in tests** — Aspire's `AddNpgsqlDataSource` and `UseOrleans`
  both capture the connection string during `Program.cs` execution, before `WebApplicationFactory`
  can override it in `ConfigureServices`. The fix — `services.PostConfigure<AdoNetClusteringSiloOptions>`
  and `services.PostConfigure<AdoNetGrainStorageOptions>` — is non-obvious and took diagnostic
  time to identify.

- **DbUp PL/pgSQL dollar-quoting conflict** — Orleans' clustering scripts use `$func$` and
  `$function$` dollar-quote delimiters. These conflict with DbUp's variable substitution
  preprocessor, requiring a `.WithVariables` workaround. If only the application tables were
  migrated via DbUp, this issue would not have arisen.

Estimate: this decision cost approximately 1–1.5 hours of the 4–6 hour budget compared to the
localhost alternative.

**The cost is justified.** A wallet service that only works correctly on a single-node in-memory
cluster is not a production-representative implementation. The complexity is in the wiring, not the
domain logic — and it is contained to well-defined seams (the migrator project, the test factory)
that do not affect the core grain or API code.

---

## Decision 10 — Player Identity Source

**Decision:** Read `playerId` from the `X-Player-Id` request header. Remove it from the URL path.
Document explicitly as a shortcut for missing auth middleware.

### Options Considered

| | URL path parameter (`/{playerId}/deposit`) | Request header (`X-Player-Id`) | JWT token claim (production approach) |
|---|---|---|---|
| **Description** | `playerId` embedded in the route; part of the resource URL | `playerId` supplied as a custom HTTP header on every request; extracted in middleware or endpoint | Auth middleware validates the JWT token and extracts `playerId` from the `sub` or custom claim; not trusted from caller input at all |
| **Auth alignment** | Poor — in production the URL player ID could differ from the token identity; requires cross-validation | Better — header is a known placeholder for what the token claim will provide; swap is one middleware change | Correct — caller never supplies identity; it is derived from the verified token |
| **URL design** | Resource-addressed: `/wallets/abc123/deposit` feels natural but couples the URL to an identity concern | Clean URL: `/wallets/deposit` — wallet belongs to the current caller, not a named resource | Same clean URL as header approach |
| **Spoofing risk** | High without auth — any caller sets any playerId in the URL | High without auth — any caller sets any header value | None — token is cryptographically verified |
| **Future migration** | Breaking change — URL changes when auth is added; clients must update | Non-breaking — replace header read with token claim extraction; URL unchanged | N/A — this is the target state |
| **Fit for scope** | Simple but wrong shape for the auth migration | Correct shape; migration path is one line | Out of scope (auth excluded) |

### Rationale

Embedding `playerId` in the URL path is idiomatic for public resource APIs (e.g., admin endpoints
where one user manages another user's wallet). It is the wrong shape for a player-facing wallet
where the authenticated identity *is* the resource owner — the URL should describe *what* the
operation is, not *who* is performing it.

A request header is the correct interim pattern because the migration to JWT claim extraction is
a single change in one place (middleware reads `context.User.FindFirst("sub")` instead of
`context.Request.Headers["X-Player-Id"]`). The URL, command model, grain key, and all downstream
code remain unchanged.

**Acknowledged shortcut:** Without auth middleware, `X-Player-Id` is trusted from the caller
directly. Any caller can impersonate any player. This is documented prominently in the API
contract section and must be replaced before any production deployment. The header approach does
not make this worse than the URL approach — both are equally insecure without auth. The header
approach is simply the correct structural shape for the auth migration.
