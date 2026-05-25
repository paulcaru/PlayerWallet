# Engineering Journal — Player Wallet Microservice

---

## 1. Approach & Tooling

**Claude Code** was my primary tool — Anthropic's agentic CLI that runs in the terminal inside the
project. Unlike a browser chat or inline copilot, it reads and writes files directly, so the context
is always tied to the actual codebase rather than whatever I paste in. I used it for everything that
required judgement: architecture, design decisions, implementation, and code review.

I also used **GitHub Copilot** for small completions in the editor, and **ChatGPT** occasionally
as a second opinion on specific library behaviour before accepting a suggestion.

My process was deliberate. Before writing any code I asked for an architecture document and a
decisions doc with ADRs. Once both were drafted I went through them section by section, challenged
anything that felt wrong, and only approved them when I was satisfied. Then implementation was
milestone by milestone against the approved design. After the milestone implementation phase 
(before performance benchmarking), I ran a structured review prompt treating the AI like a strict 
senior engineer — looking specifically for hidden edge cases, race conditions, operational risks, 
scaling bottlenecks, observability gaps, and reliability concerns.

The reason for this order: AI tools are fast but they optimise for *plausible* over *correct*.
Architecture flaws caught in a document are cheap. The same flaws caught after three milestones of
code are expensive.

See [`architecture.md`](docs/architecture.md), [`decisions.md`](docs/decisions.md) and [`implementation_plan.md`](docs/implementation_plan.md)
Initial versions to be found in original subfolder.

---

## 2. Key Prompts & Iterations

### Prompt 1 — Architecture document (worked first pass)

> Read task.md and produce a detailed architecture document. Cover solution structure, how Aspire
> wires up Orleans, PostgreSQL and Kafka, grain state design, database schema, ORM options
> comparison, Kafka event schema, API contract, idempotency, error handling and top risks. Do not
> write any code yet. Produce architecture.md and decisions.md for my review. Once I approve we
> implement milestone by milestone.

This worked because every topic was listed explicitly and the constraint "do not write any code yet"
was non-negotiable. Without that constraint AI tools tend to start implementing and retroactively
rationalise the design. The output was a complete `architecture.md` with diagrams and a `decisions.md`
with 7 ADRs each comparing three or four options — both usable after the section-by-section review
that followed.

---

### Prompt 2 — Grain design deep-dive (surfaced real gaps)

> lets go through the orleans grain design critically. assume this is production code for a financial 
> service.is this best practice? what correctness gaps, hidden edge cases, lifecycle issues or failure
> scenarios are we missing? push back on assumptions and tell me where the design is weak.

Framing it as production code for a financial service shifted the review toward correctness, failure 
handling, and lifecycle behaviour rather than happy-path implementation details. Explicitly asking 
for hidden edge cases, lifecycle issues, and failure scenarios pushed the AI into a structured review 
of assumptions instead of defending the existing design.

Five real issues came back: no `IsInitialized` flag (GetBalance
on a new player returns 0 instead of 404), in-memory state not rolled back on `WriteStateAsync`
failure, no stable `[JsonPropertyName]` values on state fields (C# renames would silently corrupt
existing rows), `[Reentrant]` not documented as forbidden, and no `OnActivateAsync` guard to reconcile
in-memory balance against the database on grain activation after a crash. All five were genuine and
needed fixing. It did not independently volunteer these concerns during architecture generation; they 
appeared only after the prompt explicitly shifted into critical review mode.

---

### Prompt 3 — Idempotency: my direction, iterated with AI

> "lets go over the idempotency design. i think there are gaps with the solution presented. this
> needs to be bullet proof. why not utilize postgres for the conflict statement? lets dig deeper
> here and possible recheck all our options before making any architecture decision"

The original design stored only the last transaction ID in grain state — one entry. I spotted the
correctness bug: TX-A, then TX-B, then retry TX-A re-executes TX-A because L1 has been overwritten.
For a wallet that is a double credit or double debit. The AI had documented this as an "acknowledged
shortcut." I decided it was not acceptable.

The `ON CONFLICT` idea came from me — I know Postgres well and knew that a unique index on
`transaction_id` makes the INSERT idempotent for free. Once I gave the direction, the AI worked
through all the options: L1 in-memory cache for the common immediate-retry case, a pre-SELECT for
historical coverage, ON CONFLICT as a safety net. Redis was evaluated and rejected because the DB
lookup already gives full historical coverage without new infrastructure.

A follow-up iteration — could we skip the pre-SELECT entirely and rely solely on whether ON CONFLICT
fires? The AI raised a concern about ordering, but the implementation resolved it by restructuring
the execution order: `WriteStateAsync` is only called *after* the INSERT confirms the transaction is
new. If ON CONFLICT fires, in-memory state is rolled back immediately and the method returns —
`WriteStateAsync` is never called for a duplicate. The pre-SELECT was removed. The final
implementation is two layers:

- **L1** — in-memory cache, zero DB cost, covers the immediate retry
- **L2** — `INSERT ... ON CONFLICT DO NOTHING RETURNING *`: if RETURNING is null (conflict fired),
  SELECT the existing row and return it; if RETURNING has the new row, proceed to `WriteStateAsync`
  and publish the Kafka event. One round-trip handles both new transactions and all historical
  duplicates.

---

### Prompt 4 — Before committing to a change: evaluate the tradeoffs

> "before we commit to this change, what new risks, tradeoffs or failure modes are we introducing? 
> where does this design get worse?

After establishing that `WriteStateAsync()` cannot share a transaction with the Dapper inserts, the
AI proposed abandoning `IPersistentState<T>` entirely — managing grain state manually via Dapper to
make all three writes atomic. Rather than accepting it, I asked for a structured evaluation first.

What came back:

| Concern | Detail |
|---|---|
| Implementation complexity | Orleans' optimistic concurrency check must be hand-coded as `WHERE version = @expected` — a bug here introduces a silent concurrency overwrite |
| Failure modes | Copy-on-write rollback is still required on transaction failure — the failure point moves, the pattern does not disappear |
| Scaling implications | Kafka remains outside the transaction regardless — the DB-vs-Kafka gap is unchanged |

The decision was to hold the existing design. The proposed change solved one partial-write risk while
introducing a harder-to-test correctness risk. This is a useful pattern with AI tools: they will
propose solutions that fix the stated problem while introducing new ones they don't volunteer.

---

### Prompt 5 — Post-implementation code review

> "Review this code like a strict senior engineer. Focus on: idempotency flow, race conditions, 
> memory leaks, bad abstractions, naming clarity, future maintenance risks, any possible gaps. 
> For each issue explain why it matters, rate the severity and suggest minimal fix."

Run after M5 was complete. Framing the reviewer as strict and asking for severity ratings and
minimal fixes produced actionable output rather than a quality summary. Two critical findings:

**Rejected transactions not idempotent (critical)** — The grain only cached the result of
*successful* transactions. Retrying a rejected deduction would re-execute domain validation and
re-throw rather than returning the original rejection. Same idempotency key, different response
depending on retry timing — a financial correctness bug. Fixed by capturing rejections in
`LastTransactionResult` and adding `IdempotencyConflictException` for same-key/different-amount
cases.

**Silent Kafka event loss on client disconnect (high)** — A client disconnecting between DB commit
and Kafka publish leaves the balance durably written but no event on the topic. Invisible in testing
because the window is narrow and tests don't simulate mid-request disconnects. Acknowledged as a
known risk; the `wallet_transactions` CDC-ready structure means Debezium closes this gap in
production with no code changes.

Running this after implementation rather than during architecture was intentional — the Kafka
silent-loss window is not visible in a design review, it only appears when you look at the actual
execution order inside the grain method.

---

## 3. Architectural Decisions

---

### PostgreSQL as the persistence backend

**What I decided:** PostgreSQL for everything — grain state, transaction log, balance projection, and Orleans clustering membership.

**Alternatives considered:** SQL Server, MySQL

**Why, and where the idea came from:** This was my decision from the start, not the AI's. I know PostgreSQL well and it is industry-standard for financial data. More specifically, `INSERT ... ON CONFLICT DO NOTHING` was the mechanism I had in mind for idempotency before the architecture was even written — I knew Postgres could handle it natively without additional infrastructure. The AI defaulted to Postgres as well but never articulated the ON CONFLICT angle; that came from my own experience.

---

### Grain state structure

**What I decided:** Six fields serialised as a JSON blob in `OrleansStorage` via the built-in Orleans ADO.NET persistence provider: `IsInitialized`, `Balance`, `Version`, `LastTransactionId`, `LastTransactionResult` (idempotency snapshot), and `UpdatedAt`. All fields carry stable `[JsonPropertyName]` keys.

**Alternatives considered:** A custom EF Core `IGrainStorage` with columnar storage so each field is a proper SQL column; abandoning `IPersistentState<T>` entirely and managing grain state manually via Dapper to get atomic writes across grain state and the transaction log.

**Why:** The built-in provider handles ETags and optimistic concurrency correctly without any reimplementation. Custom EF Core storage would mean reimplementing the full `IGrainStorage` contract — every edge case in read, write, clear, and ETag handling. Manual Dapper state was evaluated in depth and rejected: it would enable atomic writes but requires hand-coding the ETag concurrency check, which is harder to test and verify than the known partial-write risk it was solving. The `IsInitialized` flag and stable JSON keys were not in the initial AI output — they came from the grain design review when I asked specifically about hidden edge cases.

---

### Persistence strategy (runtime + migrations + clustering)

**What I decided:** Dapper for all runtime reads and writes; DbUp for schema migrations run once by a dedicated `PlayerWallet.Migrator` project that exits after completion; Orleans ADO.NET clustering provider in all environments including development.

**Alternatives considered:** EF Core for runtime queries; EF Core for migrations; `UseLocalhostClustering` for development; raw ADO.NET for queries.

**Why:** Dapper's overhead (~1–2 µs) is materially lower than EF Core's change tracking at 15K writes/s. EF Core migrations were dropped because they cannot manage the Orleans tables — they are not C# entities — which would have meant two parallel migration systems. `UseLocalhostClustering` was rejected because it is a single-node in-memory membership table and does not exercise the real clustering code path. That decision was the right call architecturally but it cost more time than expected — extra migration scripts, a non-obvious `PostConfigure` workaround in the test factory to patch Orleans connection strings captured before `ConfigureWebHost` runs, and a DbUp PL/pgSQL dollar-quoting conflict to diagnose. Honest lesson: for a 4–6 hour constraint I would use localhost clustering in dev and only switch to ADO.NET clustering when multi-silo behaviour actually needs testing.

---

### Idempotency strategy

**What I decided:** Two-layer mechanism — L1 in-memory cache (zero DB cost) for immediate retries; L2 `INSERT ... ON CONFLICT DO NOTHING RETURNING *` which handles both new transactions and all historical duplicates in a single round-trip. If RETURNING is null (conflict fired), the existing row is fetched and returned immediately; `WriteStateAsync` is never called for a duplicate.

**Alternatives considered:** Grain state last-1 cache only (original design); separate pre-SELECT before every INSERT; Redis external cache; in-grain non-persisted ring buffer.

**Why, and where the idea came from:** The original design kept only the last transaction in grain state — I identified the correctness bug: TX-A, TX-B, retry TX-A re-executes TX-A as a double credit or debit. Unacceptable. The ON CONFLICT approach was my idea — I knew from Postgres experience that the unique index on `transaction_id` makes the INSERT idempotent for free. The AI worked through the options once I gave the direction. An early version had a separate pre-SELECT for historical coverage plus ON CONFLICT as a safety net, but we iterated to the cleaner design: restructure execution order so `WriteStateAsync` only fires on confirmed new inserts, removing the need for a pre-SELECT entirely. Redis was considered and rejected — the DB INSERT already handles all historical duplicates without new infrastructure.

---

### Error handling approach

**What I decided:** `ErrorOr` result type in the API and application layers; domain exceptions (`InsufficientFundsException`, `WalletNotFoundException`, `IdempotencyConflictException`) at the grain boundary, converted to `ErrorOr` in the MediatR handlers.

**Alternatives considered:** Exceptions throughout the stack; `ErrorOr` throughout including inside the grain.

**Why:** I wanted `ErrorOr` everywhere — domain errors as values, not exceptions, makes every error path explicit at the call site. The constraint is Orleans: grain method return types must be serialisable by the Orleans code-generated serialiser. `ErrorOr<T>` is a third-party generic discriminated union; wiring it through `[GenerateSerializer]` and `[Id]` on a type I don't own is fragile and would break silently on library updates. The pragmatic resolution: exceptions inside the grain (Orleans handles them natively across the grain boundary, unwrapping and rethrowing at the call site), converted to `ErrorOr` in the handlers where serialisation is not a concern. Exception middleware exists only for unexpected infrastructure failures, not domain errors.

---

### Kafka event schema

**What I decided:** `[JsonPolymorphic]` inheritance — abstract `WalletEventBase` with three concrete derived types (`FundsAddedEvent`, `FundsDeductedEvent`, `DeductionRejectedEvent`), no null fields.

**Alternatives considered:** A single flat schema for all three event types with nullable fields for event-specific data; three fully separate unrelated classes; a generic `WalletEvent<TPayload>` envelope.

**Why:** The flat schema meant `rejectionReason: null` on every `FundsAdded` message, and `balanceAfter` on `DeductionRejected` was misleading — the balance did not change, so calling a field "after" implies it did. Separate unrelated classes lose the shared abstraction consumers need for routing fields common to all events. Generics were evaluated and rejected — .NET erases generic type parameters at serialisation time, requiring a custom two-pass `JsonConverter`. `[JsonPolymorphic]` is built into `System.Text.Json` from .NET 7, writes the `eventType` discriminator automatically, and needs no custom code. The schema review and the generics evaluation came from me prompting a dedicated review of that section.

---

### Kafka event delivery

**What I decided:** Publish events directly from grain code after DB commit; design `wallet_transactions` as a CDC-ready outbox so Debezium can replace in-code publishing later with no schema changes.

**Alternatives considered:** Transactional outbox pattern (application-managed relay); Debezium CDC from day one.

**Why:** The transactional outbox requires writing grain state and an outbox row atomically in a single DB transaction — but `WriteStateAsync` uses its own internal connection and cannot participate in an application transaction. Implementing it would mean abandoning the ADO.NET grain storage provider, which contradicts the grain persistence decision. Debezium is the correct long-term answer but requires external connector infrastructure outside the scope of this assignment. For now: publish directly from the grain, acknowledge the silent-loss risk on client disconnect, and ensure every domain event field is a typed SQL column in `wallet_transactions` so a future Debezium connector needs only configuration changes. The Debezium migration path was my idea — I raised it as a forward-looking prompt before any Kafka code was written.

---

## 4. Lessons Learned

**Use localhost clustering in development for time-boxed work.**
The decision to run Orleans ADO.NET clustering in all environments was architecturally correct but cost me in a 4–6 hour budget. The clustering SQL scripts had to be managed through DbUp, the Testcontainers factory needed a non-obvious `PostConfigure` workaround to patch Orleans connection strings captured before `ConfigureWebHost` runs, and a DbUp PL/pgSQL dollar-quoting conflict took a diagnostic test to identify. None of that work touched the domain logic. Next time: `UseLocalhostClustering` in development, switch to ADO.NET clustering only when multi-silo behaviour actually needs testing.

---

## 5. Future Improvements

### Atomic grain state + DB writes

The most significant correctness gap in the current design is the partial-write window between the
Dapper transaction and `WriteStateAsync`. The sequence is: `WriteAsync` commits (wallet_transactions
+ wallet_balances in one Postgres transaction) → `WriteStateAsync` persists grain state separately.
If `WriteStateAsync` fails, `OnActivateAsync` reconciles from `wallet_balances` on next activation,
so correctness is eventually restored — but the window exists and the recovery path has its own
failure modes.

---

### Replace in-code Kafka publishing with Debezium CDC

Currently events are published directly from grain code after the DB commit. If the client
disconnects between the DB commit and the Kafka publish, the transaction is durable but the event
is lost — the silent-loss risk documented in §2 Prompt 5. `wallet_transactions` is already designed
as a CDC-ready outbox: every domain event field is a typed column. Adding a Debezium PostgreSQL
connector pointed at `wallet_transactions` replaces in-code publishing entirely and closes the
silent-loss window with no code changes. This is the correct production path — it was deferred only
because it requires external connector infrastructure outside the scope of this assignment.

---

### Balance continuity verification

The `wallet_transactions` table stores `balance_before` and `balance_after` on every row. Both
values are taken from in-memory grain state at the time of the call, so they are correct for a
new transaction — but two edge cases are worth addressing:

**Continuity gap detection.** For any given player, the `balance_after` of transaction N should
equal the `balance_before` of transaction N+1. A gap means a partial-write scenario occurred and
was recovered by `OnActivateAsync` reconciliation, but the audit trail has an unexplained jump.
A background job or an on-demand SQL query over `wallet_transactions ORDER BY created_at` could
verify this and surface any players whose ledger has continuity gaps.

**Historical duplicate returns stale balance positions.** When L2 returns an existing row (the
`ON CONFLICT` path), `balance_before` and `balance_after` are the values from the original
commit, not the current state. This is correct for idempotency — the caller receives exactly the
same result as the first call. However, callers who use `balance_after` to display a "current
balance" will see a stale figure if other transactions occurred between the original commit and
the retry. The API response should make this distinction explicit, or callers should always follow
up with a `GET /balance` if they need the current figure.

---

### Grain class refactoring

`PlayerWalletGrain` has grown to ~400 lines across two mutating methods that share significant
structural duplication. 

---

### M7 Benchmark Results (1 000 rps × 5 min · 300 000 requests per scenario · zero errors)

| Scenario | Mean | StdDev | p50 | p95 | p99 | SLA (p99 < 100 ms) |
|---|---|---|---|---|---|---|
| Balance (GET) | 1.00 ms | 2.20 ms | 0.59 ms | 1.64 ms | 12.07 ms |
| Deposit (POST) | 98.24 ms | 66.57 ms | 81.47 ms | 225.41 ms | 338.18 ms
| Withdraw (POST) | 108.54 ms | 84.73 ms | 87.04 ms | 260.35 ms | 434.43 ms

---


