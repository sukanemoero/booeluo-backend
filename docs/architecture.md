# Architecture

This document describes how booeluo processes a job: which component owns what, the states a job and its steps go through, and how delivery, recovery and idempotency work. It is reference material for developers and operators who need to reason about behavior under failure. To install booeluo see [installation.md](installation.md); for configuration see [configuration.md](configuration.md); for running the stack see [operations.md](operations.md).

- [Components](#components)
- [Data ownership](#data-ownership)
- [Design principles](#design-principles)
- [Jobs, plans and steps](#jobs-plans-and-steps)
- [Delivery and recovery](#delivery-and-recovery)
  - [Dispatch messages](#dispatch-messages)
  - [JetStream topology](#jetstream-topology)
  - [Outbox publisher](#outbox-publisher)
  - [Coordinator](#coordinator)
  - [Worker runtime](#worker-runtime)
  - [Leases and fencing](#leases-and-fencing)
- [HTTP API](#http-api)
  - [Idempotent submission](#idempotent-submission)
  - [Event streams (SSE)](#event-streams-sse)
- [Staged uploads](#staged-uploads)
- [Storage flow](#storage-flow)
- [Source metadata flow](#source-metadata-flow)
- [Inputs and fixtures](#inputs-and-fixtures)
- [Mock embedder](#mock-embedder)
- [AI providers and budget](#ai-providers-and-budget)
- [Database schema](#database-schema)

## Components

```mermaid
flowchart TD
  C[HTTP client] --> IN[ingress: Caddy]
  IN --> A[api]
  A --> P[(PostgreSQL / pgvector)]
  A --> S[(staging volume)]
  D[coordinator] <--> P
  P --> O[outbox publisher]
  O --> N[(NATS JetStream)]
  N --> E[worker-embedding]
  F[(fixtures volume)] --> E
  S --> E
  E --> M[deterministic mock embedder]
  E --> P
  P --> A
  N --> I[worker-ingestion]
  S --> I
  I -- HTTP API --> B[Moebooru]
  I --> P
  N --> MD[worker-metadata]
  MD -- HTTP API, reads --> B
  MD --> P
```

The repository is one Go module with one binary per role. Each role runs as its own process and container, currently with one replica each. Compose (Podman by default, Docker also works) manages the containers; there is no custom supervisor, scaling controller, load balancer or Kubernetes deployment.

| Role | Binary | Needs | Responsibility |
|---|---|---|---|
| api | `cmd/api` | PostgreSQL | Accepts jobs and uploads, serves snapshots, listings, event streams, retry/cancel, `/metrics` and health; runs the staging cleanup loop |
| coordinator | `cmd/coordinator` | PostgreSQL | Decides which steps are eligible to run, recovers lost dispatches and expired leases |
| outbox | `cmd/outbox` | PostgreSQL, NATS | Publishes committed outbox rows to JetStream |
| worker-embedding | `cmd/worker-embedding` | PostgreSQL, NATS | Executes embedding steps with the shared worker runtime and the mock embedder |
| worker-ingestion | `cmd/worker-ingestion` | PostgreSQL, NATS, Booru HTTP API | Opt-in (Compose profile `ingestion`). Executes `ingestion` steps of the storage plan with the shared worker runtime: uploads the staged original to Moebooru, verifies the stored original and binds the asset revision to the post ([Storage flow](#storage-flow)) |
| worker-metadata | `cmd/worker-metadata` | PostgreSQL, NATS, Booru HTTP API | Opt-in (Compose profile `metadata`). Executes `metadata` steps (plans `p1-storage-v2` and `p1-metadata-refresh-v1`): reads the bound post's source metadata through the Booru API and records a versioned snapshot ([Source metadata flow](#source-metadata-flow)). Never uploads, edits or deletes |
| migrate | `cmd/migrate` | PostgreSQL (NATS with `-provision-nats`) | One-shot: migrations, profile seeding, fixture registration, JetStream provisioning |

Every long-running role exposes liveness and role-aware readiness for its container health check (`<role> -healthcheck`): the api on its own listener, the others on a loopback-only listener (`health.listen_address`). The checks share one small contract, `internal/core/health` (a `Checker` returns a status and a fixed code; an aggregator runs a role's checkers concurrently with timeouts, caches the result for a second and logs transitions); each checker lives next to the adapter it checks (PostgreSQL, JetStream, staging, input directories), and a new dependency is one more checker. See [operations.md](operations.md#health-and-metrics).

The coordinator decides, workers execute, and the outbox publishes. Workers never call each other and never schedule downstream work themselves; a handler only returns a result for its own step.

## Backend ingress and admission

The standard backend Compose topology always includes `ingress`, an official,
digest-pinned Caddy image. It owns the existing loopback API host port (8080 by
default); `api` is a private HTTP upstream without a published port. The initial
transport is HTTP. The same service can terminate TLS or enforce mTLS using root
`.env` settings, without changing the Go worker topology or requiring a custom
Caddy build. PostgreSQL/NATS operator ports and the optional native Booru
operator interface retain their existing loopback restrictions; "one endpoint"
means one frontend-facing backend API origin, not a general-purpose TCP proxy.

TLS terminates at Caddy, not at PostgreSQL, NATS or the AI provider. Those clients
retain their own native security configuration. There is no transparent downgrade
on certificate failure and no extra public Caddy admin/redirect/QUIC port.
`api.plain_http_only` is set by standard Compose to reject accidental native API
TLS underneath an HTTP upstream. Native API TLS remains available outside this
ingress deployment. The frontend repository, its connection generations, token
vault and proposed outbound Caddy proxy are not changed by this backend feature.

API admission is a small middleware backed by `internal/modules/ratelimit`, a
standard-library token bucket. The API allocates fixed buckets only for configured
principals: bearer and cookie authentication for the same principal share budgets.
General API, media, and SSE establishment each have a separate bucket; ongoing SSE
frames are not new admissions. Anonymous traffic uses one bounded shared bucket,
not an attacker-expandable map. Health probes and authenticated metrics keep their
existing independent behavior. The limiter runs before the route handler and
returns the existing JSON error envelope, `429`, and a bounded `Retry-After`.

This preserves Fishbone composition and independent Go roles. In-memory counters
reset on API restart and are per process, not a distributed global quota. Valkey,
full Identity/RBAC, automatic client enrollment, and a generic plugin framework
remain deferred. AI provider budgets and durable jobs remain PostgreSQL-owned.

## Data ownership

- **PostgreSQL** owns durable job state: assets and their revisions, immutable execution plans, steps, results (embeddings), the replayable per-job event log and the outbox.
- **NATS JetStream** only delivers work. Messages are notifications that carry identities; workers always load the authoritative state from PostgreSQL. Losing a message never loses a job.
- **Moebooru** owns the permanent image files and its own database. booeluo may write to it only through its authorized HTTP API (the Moebooru adapter, `internal/infrastructure/moebooru`), never into its database tables or image directory. Only `worker-ingestion` (uploads and verification reads) and `worker-metadata` (metadata reads) use the adapter, with a dedicated service account. booeluo records the binding of each asset revision to a Moebooru post (`booru_instances`, `booru_posts`, `asset_storage`, `booru_upload_operations`) but never a Booru URL or credential. Private images are sent only to the configured, self-hosted Booru, never to other external services.
- **Staging** holds uploads until they are no longer needed: P0 mock inputs are scratch data; storage-plan originals are the only copy until Moebooru holds a verified one and are released only under the retention rules of [Storage flow](#storage-flow).

## Design principles

- A stable core (contracts, validated configuration, job invariants, lifecycle) with cohesive feature modules and replaceable adapters, wired by constructor injection in `cmd/*`. No package other than `cmd/*` reads global configuration or installs global state.
- Each role resolves and validates only the dependencies and configuration sections it needs.
- Durable jobs, a transactional outbox, at-least-once delivery and idempotent, fenced processing.
- Every accepted job binds an immutable execution plan with pinned provider profile and pipeline versions, so a configuration change never reinterprets existing work.
- Required safety and durability mechanisms cannot be switched off by configuration.

Code layout:

- `cmd/<role>/main.go` is the composition root: it loads `internal/core/config` for its role, builds the logger (`internal/core/logging`), wires adapters and runs long-lived work under `internal/core/lifecycle` (SIGINT/SIGTERM, bounded graceful shutdown).
- `internal/core/jobs` is the processing domain: step states and the transition table, aggregate job state, error categories, retry backoff, provider profiles, asset content references, vector validation, request hashing and execution plans. `internal/core/messaging` holds the versioned dispatch envelope and the outbox types. `internal/core/media` sniffs and header-decodes accepted image formats; `internal/core/staged` holds the staging contract types; `internal/core/storage`, `internal/core/booru` and `internal/core/metadata` hold the storage, Booru and source-metadata domain types; `internal/core/secrets` resolves secret files and directories. None of these have infrastructure dependencies.
- `internal/infrastructure/` holds adapters: `postgres` (pool, transactions, migrations, job/step/outbox/scheduler stores), `natsjs` (connection, topology provisioning, publisher, pull consumer; the only package importing nats.go), `fixturefs` (confined fixture reads and the worker's read-only input adapter), `staging` (staged upload storage, quota, scans) and `moebooru` (the Booru HTTP API client).
- `internal/modules/` holds features: `api`, `outbox`, `coordinator`, `embedding` (with `embedding/mock`), `ingestion`, `metadata` and `cleanup`. A module depends on its own small interfaces and on `internal/core`.
- `internal/runtime/worker` is the shared worker runtime: bounded fetch, claim, lease renewal, handler deadline, fenced commit, ack mapping and graceful drain. Step-specific work is a `worker.Handler`.
- `internal/core/health` holds the checker contract and aggregator; `internal/runtime/health` the loopback health listener; `internal/core/heartbeat` the heartbeat records and `internal/runtime/heartbeat` the heartbeat writer every long-running role runs (see [operations.md](operations.md#system-health-view)).

## Jobs, plans and steps

A job binds one asset revision to an execution plan. Plans are Go values with ordered steps whose dependencies name earlier steps (acyclic); there is no workflow language. The plans (`internal/core/jobs/plan.go`):

| Plan | Steps | Selected by |
|---|---|---|
| `p0-embedding-v1` | `embedding` (provider profile `mock-embedding-v1`, `max_attempts` 3) | `POST /v1/jobs`, uploads without `?plan=` (default `api.uploads.default_plan`) |
| `p1-storage-v1` | `ingestion` (max 8 attempts) | `POST /v1/uploads?plan=p1-storage-v1` |
| `p1-storage-v2` | `ingestion`, then `metadata` (depends on `ingestion`; max 6 attempts) | `POST /v1/uploads?plan=p1-storage-v2` (recommended for storage) |
| `p1-metadata-refresh-v1` | `metadata` only, bound to an already stored revision | only `POST /v1/jobs/{id}/metadata/refresh`, never an upload |

A job stays bound to the plan it was accepted with: `p1-storage-v1` jobs never gain a metadata step, and adding a plan never reinterprets an existing one.

Step states and legal transitions (`internal/core/jobs/state.go`):

```text
pending          -> queued | canceled | failed | superseded
queued           -> running | queued | canceled | failed | superseded
running          -> succeeded | retry_wait | failed | cancel_requested | superseded
retry_wait       -> queued | canceled | failed | superseded
cancel_requested -> canceled
```

```mermaid
stateDiagram-v2
  [*] --> pending
  pending --> queued
  queued --> queued: redispatch
  queued --> running: claim
  running --> succeeded
  running --> retry_wait: transient failure / lease expired
  retry_wait --> queued
  running --> cancel_requested
  cancel_requested --> canceled
  running --> failed
  pending --> canceled
  queued --> canceled
  retry_wait --> canceled
  pending --> superseded
  queued --> superseded
  retry_wait --> superseded
  running --> superseded
  pending --> failed
  queued --> failed
  retry_wait --> failed
```

- `succeeded`, `failed`, `canceled` and `superseded` are terminal and never left by the runtime. An explicit job retry (below) is a separate, authorized operation.
- `queued -> queued` is a deliberate redispatch of a lost dispatch; `queued -> failed` means the redispatch budget is exhausted (`redispatch_exhausted`).
- `pending | queued | retry_wait -> failed` with `dispatch_invalid` means the dispatch message can never be built.
- `pending -> canceled` is also used for steps whose dependency failed or was canceled (`dependency_failed`, `dependency_canceled`).
- `superseded` (`input_invalidated`) means the bound input revision is no longer active.

The job's aggregate state is derived from its steps (`jobs.Aggregate`): when every step is terminal it is `failed` if any failed, else `canceled`, else `superseded`, else `succeeded`. Otherwise the first match of `cancel_requested`, `running`, `queued`, `retry_wait` wins; if only pending and terminal steps remain it is `failed` when a step failed, `running` when some step already finished, else `pending`. No progress percentage is ever invented.

**Retry policy.** Transient failures go to `retry_wait` (due after capped exponential backoff with jitter) while `attempt < max_attempts`; permanent failures and exhausted attempts end in `failed`. A handler that knows when a retry can first make progress returns `worker.TransientAfter(code, message, after, err)`: the due time is then max(backoff, `after`), with `after` capped at 24h (`jobs.MaxRetryDelay`, the bound the step store accepts). `after` is runtime-only (`worker.Failure.RetryAfter`, not persisted; only the resulting due time is) and is ignored for permanent failures. The retry is a database due time and the delivery is acknowledged, so no broker AckWait or `nak_delay` limits it; the coordinator queues the step once it is due. The waiting attempt still counts toward `max_attempts`. Today only the ingestion reconcile wait (`booru_reconcile_wait`) uses it.

**Cancellation** (`POST /v1/jobs/{id}/cancel`): pending, queued and retry-waiting steps are canceled at once; running steps become `cancel_requested` until their attempt stops. Cancellation wins over a concurrent completion. It never deletes an image or asset.

**Explicit retry** (`POST /v1/jobs/{id}/retry`, `JobStore.Retry`): only a `failed` job without a cancel request. Failed steps and dependency-canceled steps go back to `pending` with a fresh budget (`attempt` and `redispatch_count` 0, error and dispatch record cleared) on the same immutable plan and profile bindings. The fencing token and dispatch generation are kept, so earlier messages and attempts stay fenced; succeeded steps keep their result. It is refused with `input_invalidated` when the bound revision is no longer active, with `job_canceled` after a cancel request, and with `job_not_retryable` for other states or after 10 retries (`jobs.MaxJobRetries`). Events `job.retried` and `step.reset` are recorded.

## Delivery and recovery

Delivery is at least once. There is no exactly-once claim anywhere; instead every consumer is idempotent and every write is guarded by database state.

The happy path of one step, from submission to result:

```mermaid
sequenceDiagram
  participant Client
  participant API as api
  participant DB as PostgreSQL
  participant Coord as coordinator
  participant Outbox as outbox
  participant JS as JetStream
  participant Worker as worker role
  Client->>API: POST /v1/jobs or /v1/uploads
  API->>DB: job + pending steps + job.accepted (one transaction)
  API-->>Client: 202 Accepted
  Coord->>DB: tick: step pending to queued + outbox row (one transaction)
  Outbox->>DB: claim due outbox rows
  Outbox->>JS: publish (Nats-Msg-Id = message_id)
  JS-->>Outbox: PubAck
  Outbox->>DB: mark row published
  JS->>Worker: deliver dispatch (identities only)
  Worker->>DB: claim step (lease, fencing token)
  Worker->>Worker: run handler, renew lease
  Worker->>DB: fenced commit: step succeeded + result + events
  Worker->>JS: Ack
  Client->>API: GET /v1/jobs/{id} or SSE events
  API->>DB: read snapshot / job_events
```

Every arrow into PostgreSQL is a committed transaction; a crash between any two arrows is recovered from database state (outbox retry, coordinator redispatch, lease expiry), never from the broker.

### Dispatch messages

Dispatch messages are published on `imagegraph.jobs.<step>` and carry the versioned envelope from `internal/core/messaging` (`schema_version` 1):

```json
{"schema_version":1,"message_id":"<uuid>","job_id":"<uuid>","step_id":"<uuid>","asset_id":"<uuid>","asset_revision":1,
 "dispatch_generation":1,"step":"embedding","profile_id":"mock-embedding-v1","trace_id":"<uuid>"}
```

They contain identities only: no image bytes, vectors, URLs, file paths or credentials. The decoder is strict: at most 4 KiB, a single flat JSON object, every field required and non-null, no unknown or duplicate fields (names match case-sensitively), lowercase UUIDs, positive revision and generation, valid step and profile IDs (the profile is required for `embedding`), and the subject must match the step. Unknown schema versions are rejected. Every dispatch of a job carries the job's persisted `trace_id`.

### JetStream topology

| Resource | Configuration |
|---|---|
| Stream `IMAGEGRAPH_JOBS` | subjects `imagegraph.jobs.*`, WorkQueuePolicy, file storage, max 256 MiB / 1,000,000 messages / 7 days, max message 16 KiB, DiscardNew (a full stream rejects publishes; rows stay pending), duplicate window 10 minutes, 1 replica |
| Stream `IMAGEGRAPH_EVENTS` | subjects `imagegraph.events.>`, LimitsPolicy, file storage, max 256 MiB / 1,000,000 messages / 24 hours, max message 16 KiB, DiscardOld, duplicate window 2 minutes; notifications only, SSE replay reads PostgreSQL |
| Consumers `worker-embedding`, `worker-ingestion`, `worker-metadata` on `IMAGEGRAPH_JOBS` | one durable pull consumer per worker role, filter `imagegraph.jobs.<step>` (`embedding`, `ingestion`, `metadata`; filters never overlap, as the stream is a work queue), AckExplicit, AckWait 60s, MaxDeliver 10, MaxAckPending 64, MaxWaiting 128, max fetch batch 64, max request expiry 30s, deliver all |

Provisioning is an explicit one-shot step (`migrate -provision-nats`, see [operations.md](operations.md#jetstream-provisioning)); long-running roles only verify the topology.

### Outbox publisher

The coordinator never talks to NATS. When it queues a step it writes the dispatch envelope into an `outbox` row in the same transaction as the state change. The outbox role (`internal/modules/outbox`) publishes those rows:

- **Claim.** Up to `batch_size` due `pending` rows (oldest first) with `FOR UPDATE SKIP LOCKED`, setting `claimed_by` (unique per process) and `claim_expires_at = clock_timestamp() + claim_ttl`. Concurrent publishers never claim the same row; an expired claim (a crashed publisher) becomes claimable again.
- **Validate.** The payload is strictly decoded on its subject and must agree with the row's message ID, schema version, job and step. A malformed (poison) row is marked `dead` immediately and never published.
- **Publish.** With header `Nats-Msg-Id` set to the row's `message_id` (stable across retries; a redispatch gets a new row and message ID), then wait for the PubAck (bounded by `publish_timeout`). Only after the PubAck is the row marked `published`, and only by its current claimant.
- **Error classes** (`natsjs.ClassifyPublishError`):
  - *Broker unusable* (no stream for the subject, the subject captured by an unexpected stream, JetStream not enabled, invalid subject): no attempt is counted, the batch is released and the process exits non-zero. The container runtime restarts it and the topology is re-verified at startup. A briefly unavailable JetStream therefore causes restarts, not dead rows.
  - *Message rejected* (larger than the server's max payload or the stream's max message size): only that row is marked `dead`.
  - *Transient* (timeouts, lost connection, full stream, other API errors): `attempts + 1`, `next_attempt_at` after capped exponential backoff with equal jitter (uniform in [d/2, d], d = min(`backoff_max`, `backoff_base` × 2^(attempt−1))), claim cleared, `last_error` recorded without secrets. The rest of the batch is released without counting attempts. After `max_attempts` the row becomes `dead`. Dead rows are never retried by the outbox; the coordinator recovers the step.
- **Duplicates.** A crash between PubAck and the database update, or a PubAck lost to a timeout, republishes the row with the same `Nats-Msg-Id`. Within the jobs stream's 10-minute duplicate window JetStream acknowledges it as a duplicate and stores nothing. The configuration bounds guarantee every retry of a row falls inside that window (the longest gap is about 7m10s; a unit test enforces it). Duplicates can still reach consumers (redelivery after AckWait, operator replays, broker state loss), so consumers never rely on broker deduplication.
- **Shutdown.** Stop claiming, finish the row in flight, release unattempted claims, close connections and exit 0. `shutdown.timeout` must exceed `publish_timeout` plus the 10s store timeout (checked at startup). Losing NATS for good (reconnects exhausted) or an unusable broker exits non-zero.
- **Startup** checks configuration, schema version and JetStream topology; the outbox never migrates or provisions.

Counters (published, duplicates, failed, dead, mark failures, released) are kept in process and logged at shutdown. Outbox backlog is visible through the api's `/metrics` gauges (`booeluo_outbox_pending`, `booeluo_outbox_dead`, `booeluo_outbox_oldest_pending_age_seconds`).

### Coordinator

The coordinator (`internal/modules/coordinator`, `postgres.SchedulerStore`) runs no provider code, decodes no images and keeps no scheduling state in memory: every tick re-reads PostgreSQL, so a restarted coordinator resumes exactly where the database is. It is the single owner of the transitions below; the API only creates jobs (pending steps), and workers only claim, renew, complete, fail or supersede their own attempts.

Each tick runs four phases, each bounded by a batch size. A failing phase is logged and the others still run. The loop ticks again at once while a phase hit its batch limit, otherwise after `poll_interval`.

1. **Reclaim expired leases** (`reclaim_batch_size`): `running` → `retry_wait` (backoff with full jitter, `retry_backoff_base`/`_max`) or `failed` (`lease_expired`) when attempts are exhausted; `cancel_requested` → `canceled`. The expired attempt counts toward `max_attempts` and the fencing token is bumped.
2. **Settle blocked dependents**: a `pending` step whose dependency is `failed`, `canceled` or `superseded` can never run. It becomes `canceled` (`dependency_failed`, also transitively, or `dependency_canceled`) or `superseded` (`input_invalidated`), so the job reaches a truthful terminal state.
3. **Recover lost dispatches** (`jobs.RedispatchPolicy`). `job_steps.dispatch_message_id` names the outbox row of the step's current dispatch generation:
   - row `dead`: redispatch at once;
   - row `published` but the step still `queued` after `stale_dispatch_after` × 2^min(redispatches, 4) since the publish (the broker dropped it, or the stream was lost): redispatch;
   - row still `pending`: wait, the outbox is still retrying. Steps whose row has been pending longer than `stale_dispatch_after` are counted and logged as a warning every tick.

   A redispatch is the `queued → queued` transition: new dispatch generation, new outbox row and message ID, `redispatch_count + 1`, event `step.redispatched`. It does not use up a worker attempt, and the old message is fenced at claim time. The budget is `max_redispatches` per step; beyond it the step fails with `redispatch_exhausted` (category `transient`, so an explicit retry may succeed later). `stale_dispatch_after` should exceed the consumer's redelivery span (AckWait 60s × MaxDeliver 10) plus normal queueing delay; under a long worker backlog a step can be redispatched needlessly (the duplicate is fenced).
4. **Queue due work**: `pending` steps whose dependencies all succeeded and `retry_wait` steps whose due time passed (database time) become `queued` with a new dispatch generation and the outbox row, in one transaction. Jobs with a cancel request are skipped.

**Input invalidation.** Whenever the coordinator would queue or redispatch a step, and whenever a worker claims one, the bound asset revision must still be active with the asset generation the job was accepted with. Otherwise the step becomes `superseded` and no attempt starts.

**Concurrency.** Candidates are selected without locks; each is then handled in its own transaction that locks the job row with `FOR UPDATE SKIP LOCKED`, locks the step and re-checks every condition. Two coordinators can tick concurrently without double-queuing (tested), although one replica is run. A crash mid-transaction rolls back that candidate completely (state, outbox row and events are one transaction). Transient database errors leave the candidate for the next tick; a deterministic failure to build its dispatch message fails the step with `dispatch_invalid` so it cannot starve other candidates.

Logs carry `job_id`, `step_id`, `trace_id`, states, attempt and dispatch generation for every change. Counters are logged at shutdown.

### Worker runtime

Every worker role (`worker-embedding`, `worker-ingestion`, `worker-metadata`) runs the same shared runtime (`internal/runtime/worker`) against its own durable consumer; only the step handler differs. The description below uses `worker-embedding` as the example.

`worker-embedding` consumes dispatches from the durable pull consumer `worker-embedding` with the shared runtime (`internal/runtime/worker`), the embedding handler (`internal/modules/embedding`), the mock embedder and the read-only input adapter. At startup it verifies the schema, the JetStream topology and that the provider profile `mock-embedding-v1` is registered with exactly the embedder's definition; it never migrates, provisions or registers anything.

A delivery is acknowledged only after a durable outcome:

| Situation | Durable effect | Broker action |
|---|---|---|
| Malformed or unsupported envelope, other step, envelope inconsistent with the step/job, unknown step | none | `Term` (reason logged; never redelivered) |
| Claim: stale dispatch generation | none (a newer generation exists) | `Ack` |
| Claim: step not claimable (terminal, `retry_wait`, ...) or canceled | none | `Ack` |
| Claim: input invalidated | step `superseded`, committed by the claim | `Ack` |
| Claim: step owned by another live attempt | none | `Nak` with delay = `lease_duration` |
| Claim or read: database error | none | `Nak` with `nak_delay` |
| Handler result committed | step `succeeded` + embedding | `Ack` |
| Commit: cancel requested meanwhile | step `canceled` (cancel wins), no result | `Ack` |
| Commit or handler: input invalidated | step `superseded` | `Ack` |
| Handler transient failure, timeout (`handler_timeout`), panic | `retry_wait` (due after max(backoff, the handler's `RetryAfter`)), or `failed` when attempts are exhausted | `Ack` (no second broker retry) |
| Handler permanent failure (e.g. `input_content_mismatch`) | `failed` | `Ack` |
| `cancel_requested` seen on lease renewal | handler stopped; step `canceled` | `Ack` |
| Lease lost or fenced | nothing committed | `Nak` |
| Commit, fail or supersede itself fails (database down, fenced, lease expired) or panics | nothing committed | `Nak` (lease expiry and coordinator reclaim recover the step) |
| Shutdown: attempt still running at `drain_deadline` | `worker_shutdown` (transient) → `retry_wait` | `Ack` |

- **Fetching.** Each of the `concurrency` slots pulls one message at a time, so outstanding pulls never exceed free capacity. `InProgress` is sent on receipt, before the claim.
- **Renewal.** Every `renew_interval` the attempt renews its database lease and sends JetStream `InProgress`, so a running attempt is never redelivered. Transient renewal errors are tolerated until `lease_duration` − `renew_interval` passes without confirmation, one interval before the database lease would expire.
- **Shutdown.** Stop fetching (messages already received are `Nak`ed unstarted), let in-flight attempts finish within `drain_deadline`, then cancel them as above, close connections and exit 0.

### Leases and fencing

Every transaction that changes a job's steps locks the job row first, then the step, which serializes cancel, completion and reclaim per job.

- **Claim** succeeds only for a `queued` step with the matching dispatch generation. It increments `attempt` and the fencing token and sets the lease from database time. Of concurrent claims exactly one wins.
- **Renew, complete, fail and supersede** require the same owner, fencing token and dispatch generation and an unexpired lease; otherwise they fail with `ErrFenced`, `ErrStaleDispatch` or `ErrLeaseLost` and change nothing.
- **Completion** additionally requires the bound asset revision to be active with the accepted generation, and a finite, non-zero vector of the profile's dimension without subnormal components. If cancellation was requested, the step becomes `canceled` and no result is written.
- **Reclaim** of an expired lease bumps the fencing token, so the old holder is fenced immediately.
- **One effective result** per asset revision and profile: the first committed embedding stays effective; a later successful completion for the same pair reuses it instead of adding a row (`produced_by_this_job` is then false in the snapshot).
- Leases and due times always use database time, never the worker's clock.
- Deadlocks and serialization failures map to `ErrRetryable` (nothing committed; the whole operation is retried), unique and immutability violations to `ErrConflict`, missing referenced rows to `ErrNotFound`.

## HTTP API

The contract is [api/openapi.yaml](../api/openapi.yaml); a unit test checks that it covers exactly the registered routes. The api role only needs PostgreSQL, so status reads, listings and event streams keep working while NATS is down. The process starts even when PostgreSQL is unreachable or not migrated: `/health/live` stays 200 and `/health/ready` is 503 (`{"status":"not_ready","failing":["postgres","schema"]}`) until the database answers and the schema is verified.

| Method and path | Access | Success | Errors |
|---|---|---|---|
| `POST /v1/jobs` | client/admin | 202 + `Location` (new), 200 + `Idempotent-Replayed: true` (replay) | 400, 401, 409 `idempotency_conflict`, 413, 415, 422 `asset_not_found` / `asset_inactive`, 500, 503 |
| `POST /v1/uploads` | client/admin | 202 + `Location`, 200 replay | 400, 401, 404 `uploads_disabled`, 409, 411 `length_required`, 413, 415, 422, 500, 503, 507 |
| `GET /v1/jobs` | own jobs; admin all | 200 page + `next_cursor` | 400, 401 |
| `GET /v1/jobs/{id}` | owner/admin | 200 snapshot | 401, 404 |
| `GET /v1/jobs/{id}/events` | owner/admin | 200 `text/event-stream` | 400, 401, 404, 503 `too_many_streams` |
| `POST /v1/jobs/{id}/retry` | owner/admin | 202 | 404, 409 `job_not_retryable` / `job_canceled`, 422 `input_invalidated` |
| `POST /v1/jobs/{id}/metadata/refresh` | owner/admin | 202 + `Location` (refresh job), 200 (replay or refresh in progress) | 400, 401, 404, 409, 422, 429 `metadata_refresh_too_soon` + `Retry-After` (non-admins, `api.metadata_refresh_min_interval`) (codes in [api/openapi.yaml](../api/openapi.yaml)) |
| `POST /v1/jobs/{id}/storage/reconcile` | admin | 202 | 400 `acknowledgement_required`, 401, 403, 404, 409 (e.g. `reconcile_not_applicable`, `job_canceled`), 413, 415, 422 `input_invalidated` |
| `POST /v1/jobs/{id}/cancel` | owner/admin | 202 (idempotent) | 404, 409 `job_finished` |
| `GET /v1/workers` | admin | 200 | 401, 403 |
| `GET /v1/system/health` | admin | 200 | 401, 403 |
| `GET /metrics` | admin | 200 Prometheus text 0.0.4 | 401, 403 |
| `GET /health/live`, `GET /health/ready` | none | 200 | 503 (`ready`: `failing` names the failed checks, e.g. `postgres`, `schema`) |

- **Authentication.** `Authorization: Bearer <token>`. Each principal in `api.principals` has a `name`, a `role` (`client` or `admin`) and a token file. Only SHA-256 digests of the tokens are kept, and a presented token is compared with every digest in constant time. A missing or unknown token is 401 with `WWW-Authenticate`; a client on an admin endpoint is 403; another principal's job is 404, so existence is not revealed.
- **Submitting.** The `POST /v1/jobs` body is `{"asset_id": "<uuid>", "asset_revision": 1}` or `{"source_key": "images/gradient-4x4.ppm"}` (a registered fixture, resolved to its current revision). By `asset_id`, a fixture asset may be named by any principal, but a staged upload only by the principal that uploaded it (`assets.owner_principal`) or an admin; another principal's upload is 422 `asset_not_found`, the same answer as an unknown asset, and is checked before the asset's lifecycle so neither existence nor state leaks. Unknown fields, trailing data, wrong types and bodies over `api.max_body_bytes` are rejected. The job's trace ID is the request ID. 202 is sent only after the job, its steps and the `job.accepted` event committed.
- **Snapshot.** Aggregate and step states, attempts, timestamps (UTC RFC 3339), a safe error category and code (never the stored message), `trace_id`, `last_event_seq` and `result.available` (true only when every result-producing step succeeded and its effective embedding is stored). There is no progress percentage or ETA.
- **Listing.** Newest first with an opaque keyset cursor (`limit` 1..`api.max_page_size`, `state` filter). `next_cursor` is set whenever a page is full, so the next page may be empty. Unknown or repeated query parameters are 400.
- **Workers and system health.** Every role process records a heartbeat (`service_heartbeats`). `/v1/system/health` shows every instance per role with its readiness checks and staleness; `/v1/workers` lists the worker instances (`worker-embedding`, `worker-ingestion`, `worker-metadata`; idle ones too) with the step leases each holds, attributed by the lease owner `<role>-<instance_id>`, and lease owners without a recorded instance separately. Both add this API's readiness. Details in [operations.md](operations.md#system-health-view).
- **Errors.** Every response has `X-Request-Id` (a client-supplied lowercase UUID is honored). Errors are `{"error": {"code", "message", "request_id"}}` without internal error text, SQL or file paths; details are logged under the request ID.

### Idempotent submission

`Idempotency-Key` (1..128 printable ASCII, no spaces) is required on both submit endpoints and scoped to the principal and endpoint (`POST/v1/jobs` or `POST/v1/uploads`).

- For `POST /v1/jobs` the key is bound to a hash of the resolved request: asset ID, revision, plan version and profile bindings (`jobs.JobRequest.Hash`). The same key with the same content returns the existing job with 200, also after a lost response or a concurrent duplicate; exactly one job is created. The same key with different content is 409.
- The stored job is looked up by key before the asset is resolved again, so replaying the original body still returns the job after the fixture got a new revision or was deactivated. Any other body under that key is 409, never 422. A new key resolves the fixture's current revision.
- For uploads the key is bound to the content identity (SHA-256, size, detected format, plan version, profile bindings); see [Staged uploads](#staged-uploads).

### Event streams (SSE)

`GET /v1/jobs/{id}/events` replays `job_events` from PostgreSQL by the per-job, gapless `seq` (sent as `id:`), then polls every `api.sse.poll_interval` for new events (one job-row read per poll, at most `api.sse.batch_size` events per query). Event types include `job.accepted`, `step.queued`, `step.running`, `step.succeeded` and `job.state_changed`.

- Resume with `Last-Event-ID` (EventSource sends it on reconnect) or `?after=<seq>`; the header wins. A reconnect never skips or repeats a committed event.
- A `reset` event (with `id:` set to the cursor the stream continues from) is sent for a malformed `Last-Event-ID` (`invalid_cursor`, replay from 0), a cursor beyond the latest event (`cursor_ahead`, replay from 0) or removed events (`events_expired`; there is no automatic event retention, so this only happens after manual cleanup). The client should refetch the snapshot, then apply the following events.
- When the job is terminal and every event was sent, an `end` event follows and the stream closes. A later explicit retry appends events; reconnect with the last ID to receive them.
- `: keepalive` comments are sent after `api.sse.keepalive_interval` of silence. A stream lasts at most `api.sse.max_duration` (then reconnect), and a process serves at most `api.sse.max_connections` streams (503 beyond). Shutdown closes all streams first.

## Staged uploads

`POST /v1/uploads` (when `api.uploads.enabled`) stages a small image as a mock input (`staged_mock` asset) and accepts a `p0-embedding-v1` job for it, which then follows the same coordinator → outbox → worker path as a fixture job. Staging is booeluo-owned, bounded scratch storage. It is not permanent or backed-up image storage; permanent originals belong to Moebooru. Responses label the input with `"storage": "mock_staging", "permanent": false`; the internal storage key is never returned.

**Request.** The raw image bytes as the body (no multipart) with `Content-Type` `image/png`, `image/jpeg` or `image/x-portable-pixmap` (as allowed by `api.uploads.allowed_formats`), `Content-Length` and `Idempotency-Key`. The only query parameter is `plan` (see [Storage flow](#storage-flow)); any other is 400.

**Checks, in order; nothing is stored for a rejected request:**

1. `Content-Type` must be an allowed image type (415 `unsupported_media_type`).
2. `Content-Length` is required (411 `length_required`; chunked bodies are refused so every upload reserves exactly its declared size), at most `api.uploads.max_bytes` (413 `upload_too_large`), not zero (400 `empty_body`). A body that ends before `Content-Length` bytes is 400 `body_incomplete` and never accepted.
3. The format is sniffed from the magic bytes and must match `Content-Type` (415 `unsupported_image_format` / `content_type_mismatch`). Only the header is decoded, from the first 128 KiB, without decompressing pixel data (422 `invalid_image`, also for a dimension above 2³¹−1). Width × height must be at most `api.uploads.max_pixels` (422 `too_many_pixels`).
4. The idempotency key is looked up before anything is written. Under an existing key the body is only hashed (no file, no quota) and answered with 200 (same content, `Idempotent-Replayed: true`) or 409 (different content). Concurrent requests with the same key create exactly one job; the others remove their files and answer 200 or 409.

**Timeouts.** The body is bounded by `api.read_timeout`, so raise it for large uploads on slow links. `api.request_timeout` does not run while the body is received: the key lookup and the database phase after the body each get a fresh `request_timeout`, and the write deadline is extended by `api.write_timeout` once the body was read.

**Durability** (POSIX semantics). The body is streamed to `<staging_root>/.tmp/<random>.part` while hashing and counting. The file is fsynced and closed, hard-linked to a generated key `<2 hex>/<32 hex>.<ext>` (random, never client-controlled; a link never replaces an existing file; each asset revision owns its own file even for identical bytes; the staging file system must support hard links), the temporary name is removed, and the directories are fsynced. Only then are the asset, its revision and the job committed in one transaction, and 202 follows the commit. If the transaction fails before COMMIT, the file is removed at once. If the COMMIT outcome is unknown, the file is kept: a replay returns the job if it committed, and otherwise the cleanup loop removes the orphan after the grace period.

**Quota.** `api.uploads.quota_bytes` bounds finalized files plus uploads in progress; each upload reserves its `Content-Length` before writing. The api is the only writer, so usage is tracked in process, measured at startup and resynchronized by every cleanup scan. Over quota: 507 `staging_quota_exceeded`; a full file system: 507 `insufficient_storage`; other storage errors: 503 `staging_unavailable` (all with `Retry-After`). Each non-admin principal additionally has a share (`api.uploads.max_bytes_per_principal`, `max_files_per_principal`; default a quarter of the quota and 10000 inputs): before the body is written its retained staged inputs (read from the database; migration 0009 indexes `assets.owner_principal`) plus its uploads in progress in this process (counted under one lock) plus this one must fit, and the accepting transaction checks the committed inputs again under a per-principal advisory lock, so concurrent uploads of one principal cannot exceed it together. Over the share: 507 `staging_principal_quota_exceeded`, nothing stored. Admins are bound by the global quota only.

**Worker side.** The worker reads the staged file read-only from `worker.staging_root` and verifies size and SHA-256 against the revision before embedding, exactly like fixtures. `worker.max_input_bytes` must be at least `api.uploads.max_bytes`.

**Cleanup.** The api role owns cleanup because it is the only writer of the staging volume; the coordinator never touches files. Every `api.uploads.cleanup.interval` one bounded tick (at most `batch_size` removals and releases) runs `internal/modules/cleanup`:

1. Temporary files older than `orphan_grace` are removed.
2. Release: active staged revisions that no non-terminal job references and that were idle for `retention` (no job bound to them changed and they were not created within it, in database time) are released, oldest first, in a locked transaction that re-checks those conditions and marks the revision invalidated and the asset deleted; then the file is removed. Terminal jobs therefore keep their input for `retention`, so a failed job can still be retried. After release a retry answers 422 `input_invalidated`, while the job snapshot and results stay readable. Release and job creation on the same input serialize on the asset row lock, so an input is never released while a job references it.
3. Orphans: finalized files older than `orphan_grace` with no staged revision in the database are removed, and so are files of inactive revisions that no non-terminal job references.

Only regular files that match the generated layout are touched. Symbolic links and foreign entries are counted (`booeluo_staging_unexpected_entries`) and left alone. A file whose database state cannot be read is kept. Fixtures live in another root and are never scanned.

## Storage flow

Permanent storage was added in milestone P1 (B3). An upload with `?plan=p1-storage-v1` stages the original exactly like a staged upload above (same checks, durability and quota; PNG and JPEG only) but as a `staged_upload` asset and with the storage plan `p1-storage-v1`, whose single step `ingestion` is dispatched through the usual coordinator → outbox → JetStream path to `worker-ingestion` (durable consumer `worker-ingestion` on `IMAGEGRAPH_JOBS`). Uploads without `?plan=` keep `api.uploads.default_plan` (`p0-embedding-v1`); a job stays bound to the plan it was accepted with, so later plan versions (`p1-storage-v2` adds with a `metadata` step, [Source metadata flow](#source-metadata-flow)) never reinterpret it. 202 still means "durably accepted", not "stored": the response labels the input as not yet permanent, and `GET /v1/jobs/<id>` adds a `storage` object.

```text
api: staged original + asset (staged_upload) + job p1-storage-v1      (one transaction)
worker-ingestion attempt (fenced by the step lease):
  verify staged bytes -> load/create upload operation
  -> [uncertain earlier send?] reconcile: md5 lookup, then bounded tagless re-send
  -> committed "sending" checkpoint -> HTTP upload -> post id (new or 423 duplicate)
  -> read post + original back -> stored_sha256, booru_md5, transformed
  -> one fenced commit: booru_posts, asset_storage = stored, operation verified, events
coordinator: job succeeded (no further step in p1-storage-v1; p1-storage-v2 continues with metadata)
api cleanup: release the staged file only when stored, verified, idle for the retention
             and (if transformed) release_transformed is enabled
```

The design points:

- **External write outside the transaction.** An HTTP upload cannot be part of a database transaction, so the worker runtime offers a fenced checkpoint: a committed write under the current lease **before** the send (and after an observed outcome). The durable `booru_upload_operations` row (one per asset revision and Booru instance, surviving attempts, retries and restarts) is what makes a later attempt reconcile instead of sending blindly. There is no exactly-once claim: a fenced-out attempt that still completed its upload is attached by the next attempt's md5 lookup or by the idempotent tagless re-send (Moebooru's unique md5 index returns the existing post).
- **Separate hashes.** `upload_sha256` (the asset revision), `stored_sha256` (read back) and `booru_md5` (reported) are stored separately; `transformed` records that Moebooru changed the bytes (it strips JPEG metadata segments). booeluo never rewrites user bytes.
- **Outcome classes.** Transient failures retry with the worker backoff; invalid input and unauthorized are permanent `failed`; unknown outcomes are `uncertain`; exhausted sends (`ingestion.max_sends`) or contradictory evidence end in `unresolved` — a permanent step failure (`upload_unresolved`) that keeps the staged original and requires the admin reconcile endpoint (`POST /v1/jobs/{id}/storage/reconcile`, `acknowledge_duplicate_risk`) instead of a plain retry. The job state machine is unchanged.
- **Content-consistent binding.** A post is bound only after the operation observed it (`uploaded`) and verification showed it holds the submitted image: reported md5 equals the read-back bytes, a PNG reads back byte-identical, and the post's dimensions equal the staged image's (JPEG: also swapped, EXIF orientation); otherwise `unresolved` (`booru_content_mismatch`). Re-sends wait `booru.http.upload_timeout` + `ingestion.visibility_window` after the last send.
- **Identity and access.** One storage record per asset revision with at most one effective post binding; one post may back several asset revisions (the same bytes uploaded twice, possibly by different principals). Access is always decided by the asset and its owner, never by the post; a client never sees the post of a `duplicate_existing` binding. A plan binds only its input source types (`p0-embedding-v1`: fixture and `staged_mock`; `p1-storage-v1`, `p1-storage-v2` and `p1-metadata-refresh-v1`: `staged_upload`). Cancellation never deletes a post; a confirmed binding is recorded even when the job ends canceled.
- **Retention.** Cleanup treats `staged_upload` differently from `staged_mock`: it releases the file only when the storage is `stored` and verified, no job or reader needs it, the retention elapsed and, for a transformed upload, `api.uploads.cleanup.release_transformed` allows it. Release removes the file but does not delete the asset (it lives on as a Booru-backed asset). Uncertain and unresolved inputs, and inputs whose upload sent anything, are never released. A canceled or failed upload that never sent anything (every bound job `canceled` or `failed`; no upload operation with `send_count > 0` or in state `sending`, `uncertain`, `uploaded`, `verified` or `unresolved`; storage record absent, `pending` or `failed`) is **discarded** after the retention like a `staged_mock` input: under the locks of its jobs, asset, revision, upload operations and storage record (the order of `Retry`, `ReconcileStorage` and the fenced `MarkSending`) the conditions are re-checked, the revision is invalidated, the asset deleted and `staging.discarded` appended to its jobs; a later retry or reconcile is `422 input_invalidated`, and a retry that commits first keeps the input. The orphan sweep never removes a retained file of either staged type (a discarded one is no longer retained).

Operational details: [booru.md](booru.md#storage-ingestion) and [operations.md](operations.md#storage-ingestion).

## Source metadata flow

Added in milestone P1 (B4). After verified permanent storage, the `metadata` step reads the bound post's original metadata through the Booru API (Moebooru `post.json?api_version=2&include_tags=1`: the post plus the tag types Moebooru reports) and records it. It is the second step of `p1-storage-v2` and the only step of `p1-metadata-refresh-v1`, dispatched through the usual coordinator → outbox → JetStream path to `worker-metadata` (its own durable consumer on `IMAGEGRAPH_JOBS`, provisioned by `migrate -provision-nats`). No AI worker is involved.

```text
worker-metadata attempt (fenced by the step lease):
  target: the revision's stored binding (instance, post id, verified booru_md5)
  -> one bounded API read: post + reported tag types
  -> reported md5 != verified stored md5 ? content conflict (fenced checkpoint), step fails permanently
  -> snapshot digest = SHA-256(canonical source fields)
  -> one fenced commit: booru_post_metadata (new version only for a new digest),
     booru_posts.current_metadata_version, asset_metadata = available, events, step succeeded
```

The design points:

- **Snapshots belong to the post, access to the asset.** A snapshot is stored at the Booru post identity (`booru_post_metadata`), shared by every asset revision bound to that post; each revision has its own availability row (`asset_metadata`). Who may read it is decided by the asset (owner or admin), never by the post; a non-admin sees the snapshot content only when its own upload created the post (the same rule as the storage `post_id`, [security.md](security.md)).
- **Deterministic, idempotent versions.** The digest covers the source fields only (tags in Moebooru's order, tag types sorted, source, rating, status, dimensions, file size and extension, MD5, upstream created/updated time and change sequence), never the observation time or provenance. The same digest as the post's current snapshot creates no version (only the observation time advances; a repeated or duplicate delivery changes nothing else); a different digest creates version + 1. Change detection never relies on the change sequence alone: Moebooru does not bump it for source-only edits, and the digest still sees them.
- **Metadata versions are not content revisions.** Tag, rating, source or status changes create metadata versions only; they never invalidate the verified stored image, the asset revision or results derived from it (embeddings).
- **Content conflict, not replacement.** When Moebooru reports an MD5 that differs from the revision's verified stored MD5, the post now holds different content. That is not a metadata update: no snapshot is applied, the revision becomes `content_conflict` with the reported MD5, an event is recorded, the storage stays as verified, and the step fails permanently (`metadata_content_conflict`). Handling a genuine content replacement (a new content revision, re-verification, stale-result protection) needs a lifecycle redesign and is **deferred** beyond P1.
- **Failures never touch storage.** A deleted, missing or unreachable post is never read as a deleted original. Transient failures (Booru or PostgreSQL unavailable) retry with the worker backoff; a failed step leaves earlier snapshots readable and the storage `stored`. A `p1-storage-v2` job whose metadata step failed ends `failed` while its `storage` is `stored`: the snapshot shows both truthfully.
- **Availability.** `not_acquired`, `available` (also with zero tags: an acquired empty tag list is not missing metadata), `stale` (derived on read from the age of the last success; nothing refreshes automatically), `failed` and `content_conflict`.
- **Bounded, untrusted data.** Tags (at most 1000, each at most 200 bytes), tag types (passed through exactly as reported, absent when Moebooru did not type a tag, never inferred; they come from Moebooru's cache and may lag a recent change by up to a day) and source (at most 1000 bytes) are stored and returned as data, never interpreted; attribution URLs are never fetched.
- **Explicit refresh only.** An owner or admin requests a refresh of a stored job's revision (`POST /v1/jobs/{id}/metadata/refresh`, at most one in progress per revision; contract in [api/openapi.yaml](../api/openapi.yaml)). There is no polling, discovery or watchdog.

Operational details: [booru.md](booru.md#source-metadata) and [operations.md](operations.md#source-metadata).

## Inputs and fixtures

Workers read only the immutable revision a job is bound to, from `worker.fixture_root` or (for `staged_mock` assets) `worker.staging_root`, through `os.Root` confinement: no path traversal, no symbolic links, regular files only, at most `worker.max_input_bytes`. Size and SHA-256 are verified against the registered revision before any byte is used; a mismatch is a permanent failure `input_content_mismatch` and no embedding is computed. A missing file is transient (`input_unavailable`, bounded by `max_attempts`).

Registered fixtures and staged inputs are immutable. Never overwrite a registered file in place: every step that reads it will fail, by design. New content needs a new reference.

Fixtures are registered explicitly with `migrate -register-fixture`, never from message or request paths (see [operations.md](operations.md#fixtures-and-provider-profiles)).

## Mock embedder

The built-in profile of the default plan is `mock-embedding-v1`: provider `booeluo-mock`, model `sha256-mock-embedding` version `v1`, dimension 8, preprocessing `raw-bytes.v1`. It exists so the pipeline can be exercised without a model, and its vectors carry no semantic meaning.

`seed = SHA-256("booeluo/mock-embedding.v1" ‖ 0x00 ‖ profile fingerprint ‖ SHA-256(bytes))`; component *i* is `2·u_i/2^32 − 1`, where `u_i` is the first 4 bytes (big endian) of `SHA-256(seed ‖ uint32be(i))`, with the magnitude raised to at least 2^-10, and the vector is then L2-normalized to float32. The same bytes and profile always give the same vector, any change to either changes it, and every component is finite, non-zero and normal.

## AI providers and budget

Real provider calls are optional and configured by a provider file ([configuration.md](configuration.md#ai-providers)). The parts:

| Part | Package | Responsibility |
|---|---|---|
| Provider registry | `internal/infrastructure/providers` (`registry.go`) | parses and validates the provider file: named **connections** (endpoint, dialect, authentication, TLS, declared capabilities, budget account, billing mode) and **profiles** that bind each capability (`vision`, `embedding`, `rerank`, `regions`, `compare`) to one connection and model. A file without `version` is read as the legacy single-connection format. |
| Adapters | `internal/infrastructure/providers` | one HTTP client per connection and one adapter per capability; a request is built only from the profile and the stored input, so neither a request nor model output can select another endpoint |
| Budget gate | `internal/infrastructure/budget` | wraps every call: reserve, record the attempt, send, settle. One gate per budget account. |
| Budget ledger | `internal/infrastructure/postgres` (`budget_ledger.go`, migrations `0025`, `0026`) | the accounts, reservations and account events in PostgreSQL; each operation is one transaction that locks the account row |
| Wiring | `internal/modules/aiwire` | builds the runtime from the registry (`Catalog` without keys, `Open` with the keys of the requested capabilities), provisions the database state (`Provision`), decides plan availability and produces the status of `GET /v1/system/ai` |

**Several connections.** Each capability resolves its own connection, so one deployment can use different endpoints for vision, embeddings and reranking. A role opens only the connections of the capabilities it runs (`api`: embedding for text queries, rerank; `worker-vision`: vision, regions, compare; `worker-embedding`: embedding) and therefore reads only their keys. The embedding profile serves image documents and text queries in one vector space; a separate text-only query embedder is not part of the model.

**Profile identity.** A profile is registered in `provider_profiles` with a fingerprint over its id, capability, connection name, target, model, dimension, preprocessing, output contract and canonical request parameters. Profiles are immutable: `migrate` refuses a changed definition under an existing id, and a role refuses to start when the registered profile differs from its file. The embedding profile names its vector space; another dimension needs another space.

**Plans bind profiles when a job is accepted.** The plans `p2-semantic-v2`, `p2-semantic-v3` and `p2-semantic-v3-refresh` take their provider profile ids from the provider file at acceptance (`internal/core/jobs/plan_bindings.go`). The resulting plan document is stored with the job, and the job's request hash is computed from that stored document, so a later change of the provider file never reinterprets an accepted job and an idempotent replay stays stable. A plan whose capabilities are not all bound is refused at upload (`400 plan_unavailable`).

**Who writes shared AI state.** Only `migrate` registers profiles, the vector space and the budget accounts with their limits (on every run, for a version-2 file). The long-running roles verify that state at startup and never rewrite it, so a changed provider file takes effect through `migrate` and a restart.

**The native ledger.** An account row holds the cap, the attempt limits, the concurrency limit and running totals. `Reserve` locks the row and admits the reservation only if `settled + reserved + unresolved + estimate` stays within the cap and the attempt and paid-concurrency limits hold; because the lock serializes all services, concurrent workers cannot overspend together. `Settle` replaces the reservation with the reported cost (or the estimate, for `billing: estimated`). An unknown outcome moves the amount to unresolved, where it stays committed until an operator resolves it. A free call reserves nothing and holds no paid slot but counts as an attempt. Limits changed in the file are applied by `migrate` and audited in `budget_account_events`; usage is never reset. A provider step maps a refused reservation to the blocked step error `budget_refused` (or the retryable `budget_concurrency`) and an unusable ledger to `budget_unavailable`; in each case nothing is sent.

The legacy single-connection file keeps the earlier external campaign ledger as its budget authority; the two authorities cannot be combined.

## Database schema

The schema is defined by versioned SQL files embedded in the binaries (`internal/infrastructure/postgres/migrations/`). How migrations run is described in [operations.md](operations.md#database-migrations).

All tables live in one configurable PostgreSQL schema, `postgres.schema` (default `public`; [configuration.md](configuration.md#database-schema)). The SQL uses unqualified table names and every connection's search path is `"<schema>", public`, so several environments can share a database with one schema each; only the `vector` extension (in `public`) and the database-wide migration lock are shared. The migrator, startup verification and the `schema` health check require the configured schema to exist and be the connection's current schema, so a missing schema never falls back to `public`.

- `0001_init`: `assets` and `asset_revisions` (source type `fixture` or `staged_mock`, verified SHA-256 and size, safe relative storage reference, revision lifecycle, asset generation), immutable `provider_profiles`, `jobs` (request identity unique per principal + scope + idempotency key and bound to a request hash, bound asset revision and generation, immutable plan, aggregate state, per-job event cursor), `job_steps` (unique per job and name, dependencies, state, attempts, lease owner and expiry, fencing token, dispatch generation, due time, error), `job_events` (gapless per-job `seq`), `outbox` (unique `message_id`, subject, versioned JSON payload, publish status and retry/claim metadata) and `embeddings` (pgvector, one effective result per asset revision and profile, dimension enforced against the profile). State vocabularies and invariants are CHECK constraints. It creates the `vector` extension in `public`.
- `0002_job_steps_immutable`: a trigger rejecting updates of a step's `job_id`, `name`, `depends_on`, `profile_id` and `max_attempts`.
- `0003_coordinator`: `jobs.trace_id` (immutable), `jobs.retry_count`, and on `job_steps` the dispatch record `dispatched_at`, `dispatch_message_id` and `redispatch_count`, plus a partial index on queued steps. Existing queued rows are backfilled.
- `0004_api_listing`: listing indexes `jobs (principal, created_at DESC, id DESC)` and `jobs (created_at DESC, id DESC)`.
- `0005_service_heartbeats`: `service_heartbeats`, one row per running role process: random `instance_id` (UUID primary key, never a host name), `role` (api, coordinator, outbox, worker-embedding), optional operator `label` and build `version` (both pattern-checked), `status` (`ready`, `not_ready`, `stopped`; `stopped_at` set exactly when stopped), `checks` (JSON array of name, required, status, code and duration; at most 32 entries and 8 KiB), the writer's `stale_after_ms` (2s .. 1h), `started_at` and `last_seen_at` (database time). Indexes on `(role, (status = 'stopped'), last_seen_at DESC, instance_id)` (per-role listings) and `last_seen_at` (retention). No secrets or error text.
- `0006_asset_owner`: `assets.owner_principal`, the principal whose upload registered a `staged_mock` input (NULL for fixtures; a CHECK allows it only on `staged_mock` rows). Set by the staged upload transaction; existing staged inputs are backfilled from the earliest job bound to them (their upload job). `POST /v1/jobs` by `asset_id` uses it to limit staged inputs to their uploader and admins.
- `0007_storage_ingestion` (P1 B3): source type `staged_upload` (owner required like `staged_mock`) and heartbeat role `worker-ingestion`; `booru_instances` (stable logical id from `booru.instance_id`, kind; no endpoint or credentials), `booru_posts` (unique per instance and external post id), `booru_upload_operations` (one per asset revision and instance: state `pending`/`sending`/`uncertain`/`uploaded`/`verified`/`failed`/`unresolved`, send count, last fencing token, post id, provenance, bounded evidence of at most 4 KiB, error code) and `asset_storage` (one per asset revision: storage state, `upload_sha256`/`upload_size`/media type, `stored_sha256`/`stored_size`, `booru_md5`, `transformed` (CHECK: equals `stored_sha256` ≠ `upload_sha256`), provenance, unresolved reason, `staging_released` only when stored). CHECKs require a post binding and verified content for `stored`.
- `0008_post_metadata` (P1 B4): heartbeat role `worker-metadata`; `booru_post_metadata` (per post: `metadata_version` ≥ 1, 32-byte `digest` (not unique: A → B → A records three versions), bounded source fields — `tags` (≤ 1000), `tag_types` (JSON object; the store bounds its compact JSON to 256 KiB, the CHECK backstop is 512 KiB of jsonb text), `source` (≤ 1000), `rating`, `post_status`, dimensions, `file_size`, `file_ext`, `booru_md5`, upstream timestamps, `change_seq` —, first/last observation, `fetch_started_at` (database time the creating read started; orders stale observations) and the creating attempt's provenance), `booru_posts.current_metadata_version`, and `asset_metadata` (per asset revision, referencing its `asset_storage` row and the post: `state` `not_acquired`/`available`/`failed`/`content_conflict` — `stale` is derived on read —, applied version, last attempt/success, safe `error_code`, `conflict_md5`; CHECKs require a version and success time for `available` and the conflicting MD5 for `content_conflict`).
- `0009_staging_principal_quota` (P1 B5): partial index `assets (owner_principal)` for the per-principal staging quota of `POST /v1/uploads` (the accepting transaction sums the principal's retained staged inputs).

## Automatic writeback admission and worker

Eligible new semantic jobs bind the durable settings revision in the job transaction. A successful snapshot commit enqueues a bounded writeback request in the same database; worker-metadata drains it through the existing ledger and guard v2. No new broker or independent service is required. Existing snapshots are not automatically backfilled. See [Automatic tag writeback](writeback.md).
