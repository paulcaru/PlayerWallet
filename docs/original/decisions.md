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

---

## Decision 2 — Application Table Data Access (Transaction Log)

**Decision:** Use Dapper for all runtime reads/writes against `wallet_transactions`; use EF Core
exclusively for schema migrations.

### Options Considered

| | Dapper (micro-ORM) | EF Core (full ORM) | Raw ADO.NET (Npgsql) |
|---|---|---|---|
| **Description** | Thin extension over ADO.NET; maps SQL results to C# objects | Full ORM with `DbContext`, change tracking, LINQ provider | Direct `NpgsqlCommand` / `NpgsqlDataReader` |
| **Performance** | Near-raw ADO.NET; ~1–2 µs per query overhead | Higher overhead from change tracking, proxy generation, expression compilation | Fastest; zero overhead |
| **Developer ergonomics** | Good — SQL strings are explicit; mapping is automatic | Excellent — LINQ queries, migration tooling, scaffolding | Poor — verbose, boilerplate-heavy |
| **Migration tooling** | None built-in | `dotnet ef migrations add` / `dotnet ef database update` | None |
| **Runtime complexity** | Low — one `IDbConnection`, one query | Medium — `DbContext` lifetime management, pool sizing | Low |
| **Type safety** | SQL strings are not compile-time verified | LINQ is compile-time verified | Not verified |

### Rationale

The `wallet_transactions` table is append-only with a single simple insert and occasional point
lookups — there is no need for change tracking, lazy loading, or complex LINQ queries. Dapper's
near-zero overhead is material at 15 K writes/s. EF Core's migration tooling (`dotnet ef`) is
genuinely useful for managing schema evolution in a typed, version-controlled way, so we retain it
for that purpose only. Raw ADO.NET was rejected because the verbosity provides no benefit over Dapper
and increases the chance of error in SQL mapping code.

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

## Decision 7 — Idempotency Scope

**Decision:** Store only the last accepted `transactionId` + result snapshot in grain state.

### Options Considered

| | Last-transaction-only (in grain state) | Time-windowed map in grain state | External Redis idempotency store |
|---|---|---|---|
| **Description** | `LastTransactionId` + `LastTransactionResult` fields on `PlayerWalletState`; persisted with grain state | Dictionary of `transactionId → result` with 24 h expiry stored in grain state | Dedicated Redis hash per player; `SETNX` with TTL; decoupled from grain state |
| **Correctness** | Handles retry of the most recent call (common case) | Handles retries for any transaction within the window | Handles retries for any transaction within TTL |
| **Grain state size** | Negligible overhead | Grows proportionally with transaction volume | No impact on grain state |
| **Infrastructure added** | None | None | Redis cluster required |
| **Failure mode** | Out-of-order retries (older transaction) go undetected | Grain state bloat over time; serialization cost | Redis unavailability blocks all mutations |
| **Fit for 4-6 h constraint** | Excellent | Acceptable | Poor |

### Rationale

The dominant production idempotency scenario is a client retrying a request immediately after a
timeout or connection failure — i.e., the most recent call. Storing only the last transaction handles
this correctly with zero extra infrastructure and negligible state overhead. A time-windowed map in
grain state would grow without bound (grain activation loads the full state from Postgres) and
introduces complexity in the serialization layer. An external Redis store is the production-grade
answer but adds a new infrastructure dependency, a new failure mode (Redis down → wallet mutations
blocked), and significant implementation effort — all disproportionate to the scope. The limitation
is explicitly documented in the architecture (§11 Idempotency Design) so the production remedy is
clear for the team.
