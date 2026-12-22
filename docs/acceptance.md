# Acceptance status

This page records what booeluo processing has actually been verified to do, how, and where, for two milestones: **P0** (the fixture-backed embedding pipeline plus staged mock uploads, as a single-host Compose stack) and **P1 Storage First** (B1 infrastructure and least-privilege database logins, B2 the pinned Moebooru and its client, B3 storage ingestion, B4 source metadata, B5 storage acceptance and the security review). It is the evidence record for maintainers and reviewers: a record of test runs, not a production-readiness claim. Run identifiers (commits, branches, Compose project names) are kept so each result can be traced. The security posture, threat model and known gaps are in [security.md](security.md). The original P0/P1 runs did not cover real AI models, a graph UI, Kubernetes, multiple replicas or high availability. Later semantic and AI configuration evidence is recorded separately below; do not read those earlier exclusions as the current implementation status.

The P0 sections come first and are unchanged records of the P0 runs; the P1 sections follow. The P1 results are from the final runs on 2febcd9 (full suites) and 4dc23a3 (backup drill, upgrade), with the two quota assertions rerun after their test fix.

P0:

- [Environments](#environments)
- [Progress](#progress)
- [Core checklist](#core-checklist)
- [Full checklist](#full-checklist)
- [Fault-injection matrix](#fault-injection-matrix)
- [Commands and results](#commands-and-results)
- [Known limits](#known-limits)
- [Still to verify](#still-to-verify)

P1 Storage First:

- [P1 environments](#p1-environments)
- [P1 checklist](#p1-checklist)
- [P1 storage fault matrix](#p1-storage-fault-matrix)
- [P1 topology matrix](#p1-topology-matrix)
- [P1 TLS and authentication failure paths](#p1-tls-and-authentication-failure-paths)
- [P1 backup and restore drill](#p1-backup-and-restore-drill)
- [P1 upgrade from P0](#p1-upgrade-from-p0)
- [P1 security review](#p1-security-review)
- [P1 final run](#p1-final-run)
- [P1 unmet, deferred and out of scope](#p1-unmet-deferred-and-out-of-scope)
- [AI provider configuration (2026-12-08)](#ai-provider-configuration-2026-12-08)

## Environments

Two environments are distinguished throughout:

- **Isolated** — where the verification so far ran: rootless Podman 6.2.1 with all state in a private temporary directory, no systemd user session, therefore no container DNS (`aardvark-dns`) and no health check timers. Containers ran with host networking on loopback ports (the acceptance runner's isolated mode, [tests/acceptance/compose.isolated.yaml](../tests/acceptance/compose.isolated.yaml)); health checks were run by the scripts with the same commands Compose would run. Images: PostgreSQL 18 with pgvector 0.8.7 and NATS 2.15.3, pinned by digest; Go 1.27.4.
- **Normal** — the owner's environment: `podman compose` (or Docker Compose) with service-name DNS and engine-run health checks, i.e. `make compose-up` and `make acceptance`. Not run during P0; P1 exercised `make compose-up` with `up --wait`, engine health checks and service DNS through the topology matrix and the backup drill ([P1 environments](#p1-environments)).

## Progress

Implementation status versus what has been exercised. "Integration" means tests against a real PostgreSQL 18/pgvector and NATS JetStream (always `-race`, three consecutive runs per merged branch on fresh services); "in-process e2e" is `make test-e2e`; "process" means the real binaries run as separate processes (`make test-acceptance`); "container" means the role images run by Podman.

| Area | Implementation | Automated tests | Verified acceptance (where) | Not yet verified / remaining |
|---|---|---|---|---|
| Bootstrap, configuration, lifecycle | done | unit (config bounds, cross-role rules, secrets never logged, TLS settings, lifecycle shutdown deadline) | containers read-only, cap-drop ALL, no-new-privileges, non-root (isolated); graceful SIGTERM exits 0 for every role as processes and as containers (isolated); real TLS: PostgreSQL `verify-full` accepted with the right CA and rejected with a wrong CA or host name, NATS `tls://` accepted/rejected likewise, TLS settings with `nats://` rejected at load (isolated) | normal environment |
| Persistence: schema, migrations 0001–0006, claim/lease/fencing | done | unit + integration (clean and repeated migration, checksum and gap refusal, concurrent migrators, lock timeout, 0003 upgrade, competing claims, expired and fenced attempts, revision and cancel guards, one effective embedding, gapless event cursors) | migrate one-shot in containers and as a process, re-run idempotently after restart (isolated) | normal environment; migration of a long-lived database across future versions |
| Messaging + outbox | done | unit + integration (provisioning and drift refusal, publish/PubAck/mark, republish deduplicated, broker unavailable, poison rows, dead rows) | process faults: outbox killed after PubAck (republished after claim TTL, deduplicated), NATS container stopped and restarted (isolated) | normal environment; broker data loss / retention expiry injected on a real broker |
| Coordinator | done | unit + integration (idempotent ticks, atomic rollback, dependencies, due retries after restart, expired lease reclaim, stale and dead dispatch redispatch, concurrent coordinators, supersede) | process faults: killed inside the scheduling transaction; restarted with expired leases and due retries (isolated) | normal environment |
| Worker runtime + mock embedding | done | unit (outcome mapping, lost lease, drain deadline, no work after shutdown) + integration (duplicates, stalled and fenced attempts, cancel, revision invalidation, transient/permanent failures, hash mismatch, DB unavailable at commit, drain over JetStream) + in-process e2e | process faults: killed after claim, killed after commit before ACK, PostgreSQL stopped during commit, SIGTERM with an attempt in flight; container run with concurrency 4 and 6 jobs giving one effective embedding (isolated). A real bug (drain deadline timer started at startup, so work submitted after a long idle was canceled) was found by a container run and fixed with a regression test (commit f5478bd) | normal environment |
| HTTP API + SSE | done | unit + integration (accept only after commit, idempotency and conflicts, concurrent same key, auth and visibility, cancel/retry, SSE resume under concurrent commits, reset/end, readiness) + in-process e2e | containers: fixture job 202 → succeeded, SSE replay and resume, idempotency 200/409/422, auth 401/403, reads and submissions while NATS is down; Compose stack e2e before and after a restart; process faults: api killed before commit and after commit (isolated) | normal environment |
| Staged uploads + cleanup | done | unit + integration (limits, every rejection leaving nothing, failed commit, unknown commit outcome, concurrent same key, cleanup policy, ENOSPC/EDQUOT simulated in the store) + in-process e2e | containers: upload 202 → succeeded with 200/409/415/422/411/400/401 checks and exactly one staged file whose SHA-256 matched the database; Compose stack e2e (PNG upload, vector, replay, conflict); process: quota exhausted → 507 with nothing left behind (isolated) | real full file system (ENOSPC from the kernel); normal environment |
| Reliability and acceptance tooling (this branch) | done | health checker contract and aggregator (`internal/core/health`: required/optional, timeouts, caching, concurrency, transition logging), adapter checkers (unit and real-service integration tests), loopback health listeners and `-healthcheck`; acceptance runners and 13 process-level fault scenarios | all 13 fault scenarios pass as processes against Podman-run PostgreSQL/NATS, also with race-instrumented binaries; Compose stack runner in isolated mode: build, phased start, health checks, e2e, graceful stop with exit 0, restart + migrate again, e2e again, teardown (isolated) | `make acceptance` (normal mode: engine health checks, `up --wait`, service DNS) |
| Configurable PostgreSQL schema (`postgres.schema`) | done | unit (name validation, quoted `search_path`, `migrate` flags and exit codes, health code mapping) + integration (two schemas in one database migrated independently with `-create-schema`, no data visible across them, embeddings from a non-public schema, a missing schema failing `migrate` with exit status 1 and never falling back to `public`, `schema_missing` / `schema_not_ready` from Verify, readiness and the health check) | all 13 fault scenarios pass as processes with `BOOELUO_POSTGRES_SCHEMA=booeluo_acc` (every role in the custom schema, nothing in `public`) (isolated) | Compose stack with a custom schema (only `make compose-config`); a database role without `CREATE` on the database |
| System health view: role heartbeats (migration 0005), `GET /v1/system/health`, `GET /v1/workers` from heartbeats | done | unit (writer scheduling, transition logging, bounded writes, slow readiness report skipping the beat without piling up evaluations, stopped mark, retention owner; report → row mapping without error text; staleness and role/overall status; handler auth 401/403, grouping, bounds; config bounds and overrides) + integration (upsert with database time, stopped, role conflict, CHECK constraints, staleness by each row's own `stale_after`, per-role bounded listing (a role over the cap never hides another) with complete counts, non-array `checks` rejected as a CHECK violation, bounded retention cleanup, concurrent writers, real writers of all four roles behind `/v1/system/health`, `/v1/workers` attributing leases from heartbeats; all in per-test custom schemas) | process `TestAccSystemHealth`: all four roles ready; NATS stopped → outbox and worker not ready naming exactly `nats` and `jetstream`, api and coordinator ready; NATS back → all ready; coordinator killed → stale and role failing, restarted → ok; worker SIGTERM → stopped. Compose stack e2e (isolated) checks all four roles ready in the view, before and after a restart | normal environment; multi-replica views (only single replicas run) |
| Security review (whole repository) and fixes: staged uploads limited to their uploader and admins (migration 0006), peer address in API access logs, explicit TLS 1.2 minimum for PostgreSQL, hardened bundled PostgreSQL/NATS containers and PID limits, key/cert `.gitignore` patterns, [security.md](security.md) | done | unit (staged asset access for owner, admin, other client and fixtures, identical answer to an unknown asset, replay before resolution; access log with `remote_addr`, 401/403 at info, no token, header or query in the log; TLS minimum for every sslmode, inline and file material) + integration (`JobStore.Create` ownership incl. inactive inputs, `owner_principal` CHECK, 0006 upgrade backfill, the same rules over HTTP) | Compose stack (isolated) with the hardened containers: fresh and restarted PostgreSQL with only `CHOWN`, `DAC_OVERRIDE`, `SETUID`, `SETGID` (server process `CapEff` 0), NATS with no capabilities, `no-new-privileges` and the PID limits present in the running containers (`pids.max` 512/256) | `govulncheck` not run (see [security.md](security.md#dependency-scanning)); normal environment; mTLS against real servers |
| Documentation | done | `make check` validates the Compose files | — | owner review |

Every merged branch passed gofmt, `go vet`, build, unit and race tests, the integration suite with `-race -count=3` on fresh PostgreSQL 18/pgvector 0.8.7 and NATS 2.15.3 (isolated Podman), separate end-to-end runs, and an independent code review with its findings fixed. All five role images (api, coordinator, outbox, worker-embedding, migrate) build.

## Core checklist

| Item | Status | Evidence |
|---|---|---|
| Four application images build independently (api, coordinator, outbox, embedding worker) | verified (isolated) | `stack.sh` builds all five images (plus migrate) with Compose; earlier per-role `podman build` runs |
| Compose starts the four roles, JetStream and PostgreSQL/pgvector; one replica per role; persistent stores; bounded resources; one-shot migrations succeed | verified only in isolated mode | `make acceptance-isolated` run: phased start, migrate exit 0, every role healthy via `/app -healthcheck`; named project volumes; memory limits in `deploy/compose.yaml`. `up --wait` with engine health checks and service DNS not run |
| A known fixture is registered with a stable asset/revision and verified hash | verified | `TestIntegrationRegisterFixture`; migrate logs in every stack and process run (same asset ID on re-run, `created:false`) |
| API returns 202 only after durable commit, with a stable job ID and status endpoint | verified | `TestIntegrationAcceptOnlyAfterCommit`, `TestAccAPICrashBeforeCommit`, stack e2e |
| Coordinator schedules the embedding step with a transactional outbox record; outbox records publication after PubAck | verified | `TestIntegrationSchedulerQueueDueIdempotent`, `TestIntegrationOutboxEndToEnd`, `TestAccCoordinatorCrashDuringScheduling`, `TestAccOutboxCrashAfterPubAck` |
| Worker claims, runs the deterministic mock embedding, validates, commits result/state/events, then ACKs | verified | `TestIntegrationWorkerEndToEnd`, `TestAccWorkerCrashAfterCommitBeforeAck` (ACK only after commit), stack e2e |
| One effective embedding per fixture revision and profile; deterministic vectors; state and API distinguish success and result availability | verified | `TestIntegrationOneEffectiveEmbedding`, `TestGoldenVector`; stack e2e and every fault scenario compare the stored vector with the mock embedding of the bytes; snapshots check `result.available` |
| Snapshot and SSE show durable changes; reconnect replay skips nothing; no fake progress or ETA | verified | `TestIntegrationSSEResumeUnderConcurrentCommits`, `TestAccSSEReconnectDuringCommits`, stack e2e resume-from-the-middle comparison |
| Invalid configuration, missing migration, malformed input, unauthorized access and incompatible profile/vector are rejected | verified | config unit tests, `TestIntegrationReadiness`, `TestIntegrationMalformedMessage`, `TestIntegrationAuthAndVisibility`, `TestVerifyProfile`, `TestIntegrationVectorValidation`; stack e2e checks 401 |

## Full checklist

| Item | Status | Evidence |
|---|---|---|
| Bounded staged mock upload completes end to end; no promise of permanent storage | verified | `TestE2EStagedUploadOverHTTP`, stack e2e upload, `TestAccProcessesHappyPath`, `TestAccGracefulShutdownUnderLoad` |
| Same key + content returns the existing job; conflicting content rejected; concurrent requests create one job | verified | `TestIntegrationIdempotency`, `TestIntegrationConcurrentSameKey`, `TestIntegrationUploadConcurrentSameKey`; stack e2e replay 200 / conflict 409 |
| No 202 on failed file finalization or DB commit; orphan cleanup keeps referenced data | verified | `TestIntegrationUploadFailedCommit`, `TestUploadStorageFailures`, `TestIntegrationStagingCleanup`, `TestAccStagingAndInputFaults` |
| Retry and cancel are authorized, race-safe, bounded and keep the immutable plan | verified | `TestIntegrationCancelRetry`, `TestIntegrationJobRetry`, `TestIntegrationCancelWinsAtCommit`, `TestIntegrationStepIdentityImmutable` |
| Liveness/readiness reflect each role; job status readable during a broker outage | verified (isolated) | health checkers per role (`internal/core/health` aggregator; live = main-loop progress, ready = no required check failing, cached 1s) behind loopback listeners and `-healthcheck`; checker codes tested against real PostgreSQL and NATS (`TestIntegrationHealthChecks` in both adapters); `TestAccNATSOutage` (outbox and worker not ready, coordinator and api ready, all still live, status readable); `TestAccPostgresOutageDuringCommit` (every role not ready, all still live); container check with NATS stopped: outbox and worker unhealthy, coordinator and api healthy, all healthy again after restart |
| Worker status, structured logs and metrics expose failures and lag without secrets or private images | verified, limited | JSON logs with role/job/step/attempt IDs; `/metrics` durable-state gauges (outbox lag, queued age, lease owners); `/v1/workers` and `/v1/system/health` from role heartbeats with fixed check names and codes only (`TestFromReportNoLeakage`, `TestSystemHealth`, `TestAccSystemHealth`); `TestSecretsNeverLeak`, `TestMetricsExposition`. No metrics endpoint on coordinator/outbox/worker and no monitoring stack (see known limits) |
| SIGTERM stops new claims, drains or safely abandons in-flight work within the deadline, exits cleanly | verified | `TestRunDoesNotStartWorkAfterShutdown`, `TestRunDrainDeadlineCancelsInFlight`, `TestIntegrationWorkerDrainOnShutdown`, `TestAccGracefulShutdownUnderLoad` (a free worker slot claims nothing published after the drain began; exit 0 for every role, worker in about 6s with an attempt held in its commit); containers stop with exit 0 (isolated) |
| Repeated setup and restart preserve durable state; operational documentation covers configuration, limits, test data, setup and recovery | verified (isolated) | `stack.sh run` checks earlier jobs after restart + migrate again; `TestAccGracefulShutdownUnderLoad`; [operations.md](operations.md), [configuration.md](configuration.md), [testing.md](testing.md) |

## Fault-injection matrix

"Process" scenarios are in [tests/acceptance/faults_test.go](../tests/acceptance/faults_test.go) and ran in the isolated environment (role binaries as processes, PostgreSQL and NATS in Podman containers). "Integration" tests run the real modules against real PostgreSQL/NATS inside one test process.

| Fault | Expected invariant | Evidence | Status |
|---|---|---|---|
| API crashes before acceptance commit | No false 202; replay recovers or safely creates work | process `TestAccAPICrashBeforeCommit` (api killed with its transaction open: no response, no row, replay → 202 once); integration `TestIntegrationAcceptOnlyAfterCommit` | verified (isolated) |
| API crashes after acceptance commit, before response | Replay returns the same job | process `TestAccAPICrashAfterCommit` (response dropped, api killed, replay → 200 same job); integration `TestIntegrationIdempotency` | verified (isolated) |
| Coordinator crashes during scheduling transaction | Step/outbox roll back together or both durable; no lost/duplicate step | process `TestAccCoordinatorCrashDuringScheduling`; integration `TestIntegrationSchedulerAtomicRollback` | verified (isolated) |
| Coordinator restarts with due retries | Recovers from persisted state only | process `TestAccCoordinatorRestartRecoversDueWork`; integration `TestIntegrationSchedulerRestartDueRetries`, `TestIntegrationTickRestart` | verified (isolated) |
| NATS unavailable before publish | Outbox stays pending with bounded backoff; accepted job retained | process `TestAccNATSOutage` (container stopped and started); integration `TestIntegrationOutboxNATSUnavailable` | verified (isolated) |
| Publisher crashes after PubAck, before DB mark | Repeated publish tolerated; stable message ID; one effective result | process `TestAccOutboxCrashAfterPubAck` (republish observed: the restarted publisher reports one publish acknowledged as a broker duplicate; stream sequence stays 1); integration `TestIntegrationOutboxRepublishAfterPubAckDeduplicated` | verified (isolated) |
| Worker crashes after claim, before result | Bounded recovery via lease/reclaim | process `TestAccWorkerCrashAfterClaim` (attempt 2 succeeds); integration `TestIntegrationSchedulerReclaimExpired`, `TestIntegrationExpiredLease` | verified (isolated) |
| Worker crashes after result commit, before ACK | Redelivery observes the committed outcome; no duplicate | process `TestAccWorkerCrashAfterCommitBeforeAck` (ACK lost, redelivered after AckWait, acknowledged without a new attempt); integration `TestIntegrationSucceedsAndDuplicateIsIdempotent` | verified (isolated) |
| Worker stalls, lease expires, old worker resumes | New attempt fences the old one | integration `TestIntegrationLostLeaseAndStaleGeneration`, `TestIntegrationFencedAfterReclaim`; unit `TestLostLeaseCancelsHandler`, `TestUnconfirmedLeaseCancelsHandler` | verified by integration tests; no process-level stall (SIGSTOP) scenario |
| Duplicate message while another attempt owns the lease | No concurrent unauthorized execution; recovery possible | integration `TestIntegrationConcurrentDuplicate`, `TestIntegrationCompetingClaims`; unit `TestClaimOutcomeMapping` | verified by integration tests |
| Obsolete dispatch generation | Stale delivery cannot claim; acknowledged only with durable evidence | integration `TestIntegrationLostLeaseAndStaleGeneration`, `TestIntegrationSchedulerStaleRedispatch` | verified by integration tests |
| Broker MaxDeliver or retention removes uncompleted work | Coordinator detects stale DB work, retries within limits or fails terminally | integration `TestIntegrationSchedulerStaleRedispatch`, `TestIntegrationSchedulerDeadOutboxRow` (lost dispatch redispatched; budget exhausted → `redispatch_exhausted`) | verified by integration tests; actual MaxDeliver exhaustion or stream loss on a real broker not injected (needs ten AckWait periods or deleting live stream data) |
| Invalid message schema or role | Bounded handling, no infinite poison loop | integration `TestIntegrationMalformedMessage`, `TestIntegrationWorkerTerminatesPoison`, `TestIntegrationOutboxPoisonRejected`; unit `TestTerminatesInvalidMessages`, `TestDecodeDispatchRejects` | verified by integration tests |
| Temporary handler failure | Durable retry_wait + due time; no double retry loop | integration `TestIntegrationTransientAndPermanentFailures`; process `TestAccStagingAndInputFaults` (missing input retried, failed after 3 attempts) | verified (isolated) |
| Permanent handler failure | Durable terminal error with safe reason; no retry | integration `TestIntegrationTransientAndPermanentFailures`, `TestIntegrationHashMismatch`; process `TestAccStagingAndInputFaults` (changed fixture → `input_content_mismatch`, attempt 1) | verified (isolated) |
| Cancel races with worker result | Documented atomic winner; no revival | integration `TestIntegrationCancelWinsAtCommit`, `TestIntegrationCancelDuringRun`, `TestIntegrationResultRejectedOnCancel` | verified by integration tests |
| Asset revision/generation changes during execution | Old worker cannot commit an active result | integration `TestIntegrationRevisionInvalidatedMidRun`, `TestIntegrationResultRejectedOnInvalidatedRevision`, `TestIntegrationSupersededAtClaim` | verified by integration tests |
| Provider profile changes | Plan keeps its profile or is blocked; no silent reinterpretation | integration `TestIntegrationProfiles` (profiles immutable), `TestIntegrationStepIdentityImmutable` (bound profile immutable); unit `TestVerifyProfile` (worker refuses a different registered profile), `TestHandleErrors` (`profile_mismatch` permanent) | verified by unit and integration tests |
| DB unavailable at result commit | No ACK or false success; recoverable | process `TestAccPostgresOutageDuringCommit` (container stopped during the commit); integration `TestIntegrationDatabaseUnavailableAtCommit` | verified (isolated) |
| SSE disconnect/reconnect during commits | No skipped events; explicit resync on an invalid cursor | process `TestAccSSEReconnectDuringCommits`; integration `TestIntegrationSSEResumeUnderConcurrentCommits`, `TestIntegrationSSEResetAndEnd`; stack e2e | verified (isolated). Events are not pruned yet, so a cursor never expires by retention; the reset path is tested with a cursor ahead of the log |
| Staging disk full / file unavailable / invalid hash | No false acceptance or embedding; bounded error; nothing destroyed | process `TestAccStagingAndInputFaults` (quota → 507 with no job/asset/file; missing and changed input); unit `TestFaults` (ENOSPC/EDQUOT on write and sync), `TestUploadStorageFailures`; integration `TestIntegrationUploadRejectionsLeaveNothing`, `TestIntegrationHashMismatch` | verified (isolated); a real kernel ENOSPC on a size-limited file system was not run (needs a root-mounted small tmpfs) |
| Graceful shutdown and forced termination | No new claims during drain; recovery without losing committed state | process `TestAccGracefulShutdownUnderLoad` plus the SIGKILL scenarios above; unit `TestRunDoesNotStartWorkAfterShutdown`; integration `TestIntegrationWorkerDrainOnShutdown`, `TestIntegrationWorkerDrainDeadline`; containers stopped with exit 0 in the isolated stack | verified (isolated) |

## Commands and results

Latest runs (isolated environment, branch `test/processing-p0-reliability`, final code):

| Command | Result |
|---|---|
| `gofmt -l .`, `go vet ./...`, `go build ./...` | clean |
| `go test ./...`, `go test -race ./...` | 25 packages ok |
| `BOOELUO_TEST_E2E= go test -race -count=3 ./...` with `BOOELUO_TEST_POSTGRES_DSN` and `BOOELUO_TEST_NATS_*` on fresh PostgreSQL/NATS containers | 25 packages ok (includes `TestIntegrationHealthChecks` of the PostgreSQL and NATS adapters) |
| `make test-e2e` (same services, afterwards, not concurrently) | ok |
| `BOOELUO_ACC_PROJECT=booeluo-acc-b08 BOOELUO_ACC_ENGINE=<isolated podman> make test-acceptance` | 13/13 scenarios pass (about 140s; the lost-ACK scenario waits for the 60s AckWait) |
| the same with `BOOELUO_ACC_RACE=1` (race-instrumented role binaries; a `WARNING: DATA RACE` in any role log fails the test) | 13/13 pass. One earlier attempt failed from the eighth scenario on because the host's temporary file system was nearly full and JetStream refused to create the 256 MiB streams (`insufficient storage resources available`); after freeing space the full run passed |
| `DOCKER_HOST=<isolated podman socket> BOOELUO_ACC_COMPOSE=docker-compose BOOELUO_ACC_PROJECT=booeluo-acc-b08stack make acceptance-isolated` | all five images built, phased start, every role healthy via `/app -healthcheck`, e2e pass, graceful stop with exit 0 for every role, restart + migrate again, e2e pass (earlier jobs present), teardown of the project's containers, network and volumes |
| container health checks on that stack, by hand | NATS stopped: outbox and worker `{"status":"not_ready","failing":["nats","jetstream"]}`, api and coordinator ready; NATS started: all ready. PostgreSQL stopped: every role not ready (`postgres`, `schema`, and `profile` for the worker); started: all ready. No role exited; transitions logged once each (`health check changed` / `recovered`) |
| `make compose-config`, `make check` | ok (no profile, `bundled`, TLS overlay, acceptance overlays) |

Branch `feat/config-postgres-schema` (configurable schema), same isolated environment, final code (after the review follow-ups): `gofmt -l .` empty; `go vet ./...` and `go build ./...` clean; `go test ./...` and `go test -race ./...` 25 packages ok; `BOOELUO_TEST_E2E= go test -race -count=3` over `cmd/migrate` and the integration packages on fresh PostgreSQL/NATS containers ok (no test schema and no table left in `public` afterwards); `make test-e2e` on a separate NATS container ok; `make test-acceptance` 13/13 with the default schema and 13/13 with `BOOELUO_POSTGRES_SCHEMA=booeluo_acc` (the harness asserts the tables are in that schema and `public` has none); `make compose-config` ok (including a run with `BOOELUO_POSTGRES_SCHEMA` and `BOOELUO_MIGRATE_CREATE_SCHEMA=true`). The same set also passed in the independent verification before the follow-ups, and the independent review found nothing important. Not run: the Compose stack (`make acceptance`, `acceptance-isolated`) with a custom schema, and a database role without `CREATE` on the database or on `public`.

Branch `feat/health-overview` (role heartbeats, system health view), same isolated environment: `gofmt -l .` empty; `go vet ./...` and `go build ./...` clean; `go test ./...` and `go test -race ./...` 28 packages ok; `BOOELUO_TEST_E2E= go test -race -count=3` over `cmd/migrate` and the integration packages on fresh PostgreSQL/NATS containers ok; `make test-e2e` on a separate NATS container ok (twice); `make test-acceptance` 14/14 (the 13 earlier scenarios plus `TestAccSystemHealth`) with the default schema and 14/14 with `BOOELUO_POSTGRES_SCHEMA=booeluo_acc`; `make acceptance-isolated` ok (all four roles ready in `GET /v1/system/health` before and after the restart, e2e twice, every role exited 0, no containers or volumes left); `make compose-config` ok. `TestAccNATSOutage` needed one change: its single readiness probe right after the outage could get the report cached up to a second earlier (the heartbeat now keeps the readiness cache warm), so it waits for the probe to fail. Not run: the normal-mode stack (`make acceptance`) and an independent review.

Branch `docs/security-review` (security fixes and [security.md](security.md)), same isolated environment: `gofmt -l .` empty; `go vet ./...` and `go build ./...` clean; `go test ./...` and `go test -race ./...` 28 packages ok; `BOOELUO_TEST_E2E= go test -race -count=3` over `cmd/migrate` and the integration packages on fresh PostgreSQL/NATS containers ok (9 packages); `make test-e2e` on a separate NATS container ok; `make test-acceptance` 14/14; `make acceptance-isolated` ok with the hardened Compose file (e2e before and after the restart, every role exited 0, no containers or volumes left); `make compose-config` ok. A capability probe of the pinned PostgreSQL image showed that `DAC_OVERRIDE` is required (the entrypoint creates the data directory in the postgres-owned volume as root) and `FOWNER` is not, for a fresh and an existing volume. Not run: `govulncheck` (blocked by the tooling's permission policy in this environment), the normal-mode stack.

## Known limits

- One replica per role on one host. Concurrent coordinators and outbox publishers are safe by design and tested, but multi-host operation and high availability are not claimed.
- Only the mock embedder exists. Vectors are deterministic hashes of the input bytes with no semantic meaning.
- Monitoring is limited to structured JSON logs on stdout for every role and the api's admin-only `/metrics` (Prometheus text format). A Prometheus-based monitoring setup (scraping, dashboards, alerting) is planned but not implemented; the coordinator, outbox and worker expose only liveness/readiness, not metrics.
- Job events and results have no automatic retention; the SSE resync path is exercised only with an invalid (ahead) cursor.
- The staging volume has no size limit of its own; `api.uploads.quota_bytes` must stay below the free space of its file system. A real full file system was not tested, only simulated ENOSPC/EDQUOT.
- The fault scenarios use short timings (10s lease, 3s drain, 10s claim TTL) to finish quickly; the Compose configuration uses longer ones, so recovery there takes correspondingly longer (for example 30s leases, 2m outbox claim TTL).
- Health checks need an engine that runs them (Docker, or Podman with a systemd user session).
- The system health view (`GET /v1/system/health`) is built from heartbeats written every `health.heartbeat_interval` (10s in Compose), so it lags by up to that interval, and an instance that cannot reach PostgreSQL shows up only as stale. The coordinator, outbox and worker readiness listeners are disabled unless `health.listen_address` is set (Compose sets it). Compose does not restart an unhealthy container; only process exits trigger `restart: unless-stopped`.
- The fault scenarios need enough free disk for JetStream to reserve its two 256 MiB streams.

## Still to verify

Status since P1: the normal-mode stack (`make acceptance`, `up --wait`, engine health checks, service DNS) passed in the [P1 final run](#p1-final-run), and external PostgreSQL and NATS are exercised end to end by the [P1 topology matrix](#p1-topology-matrix). The list below is kept as the P0 record.

In the owner's normal environment (systemd user session, `podman compose` with aardvark-dns and health check timers, or Docker):

```bash
make check
BOOELUO_ACC_PROJECT=booeluo-acc-owner make acceptance          # add CONTAINER_ENGINE=docker for Docker
BOOELUO_ACC_PROJECT=booeluo-acc-faults make test-acceptance
make secrets-init && make compose-up && podman compose -f deploy/compose.yaml ps   # all roles "healthy"
make compose-down
```

`make acceptance` exercises what the isolated runs could not: `up --wait` gated on engine-run health checks, `depends_on` conditions with real health states, and service-name DNS on the Compose network. Also still open: running against external PostgreSQL and NATS through the Compose profiles end to end (only validated with `make compose-config`), a real full file system for staging, broker-side MaxDeliver/stream loss on a real broker, and a process-level stalled-worker (SIGSTOP) scenario.

## P1 environments

All P1 container runs used **rootless Podman 6.2.1 on Linux** with the Docker Compose provider (5.8.1) and normal Compose networking (service DNS, engine-run health checks, `up --wait`); Docker was not used. Images: PostgreSQL 18 with pgvector 0.8.7 and NATS 2.15.3, pinned by digest; Moebooru built with `make booru-image` from upstream commit `fc5b4e28` on a digest-pinned base ([booru.md](booru.md#image-and-pins)); Go from `go.mod` (1.27.4).

- **Storage fault matrix** (`make test-storage-acceptance`): role binaries as host processes on loopback ports, PostgreSQL, NATS and Moebooru (with its own `postgres-booru`) in Podman containers, Booru faults injected by an in-test HTTP proxy, a real tmpfs for the full-filesystem case ([testing.md](testing.md#storage-acceptance-p1)).
- **Topology matrix, backup drill, P0 upgrade**: the role images in Compose projects with normal networking.
- **TLS/auth runner**: `migrate` and `outbox` as host processes against disposable TLS/non-TLS containers.

Earlier recorded runs, referred to in the tables below as "preparation" and "pre-release":

- **Preparation run** on `dev` 486b723 (B1–B3; 26 storage tests passed, the metadata scenario was not written yet); details in [tests/acceptance/STORAGE.md](../tests/acceptance/STORAGE.md#results-of-the-preparation-run).
- **Pre-release run** on 65748e2 (B1–B4 plus backup tooling; the metadata, Booru auth/TLS, topology and TLS/auth runners).

Both predate the last P1 fixes (reconcile wait, never-sent discard, per-principal quota, refresh cooldown, actor redaction, restore hardening), so the release status is the [final run](#p1-final-run).

## P1 checklist

Status: **verified** (exercised by an automated test or a recorded run against real services), **partial** (some of the requirement exercised, the rest named), **unmet** (not achieved), **deferred** (intentionally postponed beyond P1), **out of scope**. Every "verified" item still needs its evidence to pass in the [final run](#p1-final-run).

| Step | Requirement | Status | Evidence |
|---|---|---|---|
| B1 | Per-module PostgreSQL overrides (`api`/`coordinator`/`outbox`/`embedding`/`ingestion`/`metadata.postgres`) with redacted provenance, one logical Processing database, `booru.postgres` never resolved by a Processing role | verified | `internal/core/config` (`config_module_postgres_test.go`, `-print-config`); `TestProcessingEnvPassThrough` |
| B1 | Least-privilege logins: `booeluo_processing` (admin, provisioning only), `booeluo_migrator` (owner, `migrate`), `booeluo_app` (DML; every long-running role incl. worker-ingestion and worker-metadata); `PUBLIC` revoked on the Processing database | verified | `tests/dbprivileges` (`TestRoleAttributes`, `TestPublicCannotConnect`, `TestOwnership`, `TestRuntimeRole`, `TestMigrationRole`, `TestCreateSchemaAndDefaultPrivileges`, `TestLiveRolesUseRuntimeRole`) run by `stack.sh` and `adopt.sh`; `TestProcessingCredentialSeparation` |
| B1 | Adoption of an existing (P0-shaped) installation; refusal without it; legacy superuser mode only explicit | verified | `tests/dbprivileges/adopt.sh`; `TestLegacySuperuserOverlay`; the [P0 upgrade exercise](#p1-upgrade-from-p0) |
| B1 | `make bootstrap` for `POSTGRES_INSTANCES` 0/1/2 × `NATS_INSTANCES` 0/1: plan, add-only secrets, recorded topology, refused count changes, no bundled fallback | verified | `tests/bootstrap` (`TestPlanAllTopologies`, `TestApplyIsIdempotent`, `TestCountChangeRefused`, `TestStateDriftRefused`, …), `TestBootstrapLive`, [topology matrix](#p1-topology-matrix) |
| B1 | External PostgreSQL and NATS end to end (roles provisioned on the external server) | verified | topology cases `0:0`, `0:1`, `1:0` |
| B2 | Moebooru pinned to `fc5b4e28` on a digest-pinned base with a fixed Debian snapshot; sign-ups disabled (config + controller guard); own database roles; service account without daily limit | verified | `tests/booru` render (`TestContainerfilePins`, `TestNativeConfigDisablesSignups`, `TestOverlayIsOptIn`, `TestBooruSecretScoping`) and live (`TestLiveSignupGuard`, `TestLiveServiceAccountHasNoDailyLimit`, `TestLiveRuntimeRoleCannotDDL`, `TestLiveProcessingContainersHaveNoBooru`) |
| B2 | Booru HTTP client: bounded upload with typed outcomes (uncertain after the body may have been sent), md5/id lookup, original read-back from the endpoint origin only, tags split on ASCII whitespace only | verified | `internal/infrastructure/moebooru` contract suite against a fake upstream and `TestLive` against Moebooru; `TestSplitTagsASCIIWhitespaceOnly` |
| B2 | Moebooru reached only over HTTP; no Processing role holds a Moebooru database or admin secret | verified | `TestProcessingRolesGetNoBooruSecretsOrEnv`, `TestProcessingCredentialSeparation`, `TestLiveProcessingContainersHaveNoBooru` |
| B3 | `p1-storage-v1`: stage, upload, read the stored original back, bind the post, record upload and stored hashes and `transformed`; PNG byte-identical, transformed JPEG kept separately | verified | `TestAccStorageHappyPathAndRelease`, `TestAccStorageTransformedJPEGRetention`; ingestion and postgres storage tests ([testing.md](testing.md#what-is-covered)) |
| B3 | No blind duplicate upload: uncertain sends reconciled by md5 lookup, tagless re-send only after `upload_timeout` + `visibility_window`, bounded by `max_sends`; otherwise `unresolved` and an admin reconcile | verified | `TestAccStorageAcceptedButResponseLost`, `TestAccStorageWorkerCrashDuringUpload`, `TestAccStorageStalledWorkerRecovery`, `TestAccStorageCancelRace`; `TestReconcileWaitsDoNotExhaustAttempts` |
| B3 | Fencing: a stale attempt cannot change the binding; crash, PostgreSQL, NATS, broker redelivery, MaxDeliver and stream-loss recovery | verified | storage fault matrix rows below |
| B3 | Staged original retained until verified storage + retention (transformed only with `release_transformed`); a full staging area refuses (507) and never evicts | verified | `TestAccStorageCleanupRaces`, `TestAccStorageStagingQuotaExhausted`, `TestAccStorageStagingFilesystemFull` |
| B3 | Ownership: no post/provenance oracle for another principal's identical bytes; cross-principal 404 | verified | `TestAccStorageTwoPrincipalsIdenticalBytes`, `TestAccStorageConcurrentUploads`, `TestStorageEventsHideDuplicatePost` |
| B3 | Content replacement on the Booru (a stored post's file replaced upstream) | deferred | detected and reported as `content_conflict` by the metadata step; not handled ([below](#p1-unmet-deferred-and-out-of-scope)) |
| B4 | `p1-storage-v2`: storage then source metadata (tags, reported tag types, source, rating, status, dimensions, MD5, upstream times) into versioned snapshots; a new version only when the digest changes (A → B → A = three versions) | verified | `TestAccStorageV2HappyPath`; `TestChangesAndRepeats`, `TestABAHasThreeVersions`, `TestIntegrationMetadataVersions` |
| B4 | States `not_acquired`, `available`, `stale` (derived on read from `api.metadata_stale_after`), `failed`, `content_conflict`; a metadata failure never changes storage | verified (`stale`: unit only) | `TestAccStorageMetadataFailureKeepsStorage` (`booru-unavailable`, `content-conflict`); `TestMetadataState`, `TestIntegrationMetadataConflictAndFailure`. `stale` is not exercised against real services |
| B4 | Refresh endpoint `POST /v1/jobs/{id}/metadata/refresh` (owner/admin, one in progress per revision, idempotent) | verified | `TestAccStorageV2HappyPath` (idempotent refresh → `metadata.unchanged`), `TestAccStorageMetadataFailureKeepsStorage` (refresh after recovery); `TestRefreshMetadata`, `TestIntegrationMetadataRefreshJobs` |
| B4 | Stale observations ordered by database read start time (`fetch_started_at`), independent of worker clocks and commit order | verified (unit/integration) | `TestStaleObservationSuperseded`, `TestFetchedAtFromTargetReadAt`, `TestConcurrentReadsOrderedByReadAt`, `TestIntegrationMetadataSupersededObservations`; not injected against real services |
| B4 | Per-revision view: snapshot content only for the principal whose upload created the post; shared posts withheld (`snapshot_withheld`) | verified | `TestJobMetadataView`, `TestIntegrationMetadataSharedPost`, `TestMetadataEventsStreamDuplicateBinding` |
| B4 | worker-metadata crash and lease-expiry faults against real services | partial | runtime/fencing covered by `TestStaleAttempt`, `TestIntegrationMetadataFencing`; no process-level metadata crash scenario in the storage matrix |
| B4 | Read-only Booru credential for worker-metadata | deferred | uses the upload service key; Moebooru has no read-only API role ([security.md](security.md#accepted-risks-and-known-gaps)) |
| B5 | Storage fault matrix as repeatable process-level tests | verified (final run) | [P1 storage fault matrix](#p1-storage-fault-matrix) |
| B5 | Topology matrix and TLS/authentication failure paths | verified (final run) | [P1 topology matrix](#p1-topology-matrix), [P1 TLS and authentication failure paths](#p1-tls-and-authentication-failure-paths) |
| B5 | Coordinated backup and restore into a new project, with Moebooru and metadata | verified (final run) | [P1 backup and restore drill](#p1-backup-and-restore-drill) |
| B5 | In-place upgrade from P0 with rollback | verified (manual exercise) | [P1 upgrade from P0](#p1-upgrade-from-p0) |
| B5 | Security review and fixes | verified (final run) | [P1 security review](#p1-security-review) |
| B5 | Reconcile wait does not spend the attempt budget (`RetryAfter` honoured by the worker runtime) | verified (unit; `TestAccStorageAcceptedButResponseLost` passes in the final run) | `TestReconcileWaitCarriesRetryAfter`, `TestReconcileWaitsDoNotExhaustAttempts`, `TestRetryDelayCombinesBackoffAndMinimum` |

## P1 storage fault matrix

Source: [tests/acceptance/STORAGE.md](../tests/acceptance/STORAGE.md#scenario-map) (what each scenario injects and asserts). Runner: `make test-storage-acceptance` ([testing.md](testing.md#storage-acceptance-p1)). "Real" = real process/container/filesystem fault, "proxy" = injected at the Booru HTTP boundary. "Earlier" is the last recorded result before the final run (preparation = 486b723, pre-release = 65748e2; see [P1 environments](#p1-environments)).

| Scenario | Test | Fault | Earlier | Final run |
|---|---|---|---|---|
| Happy path and staging release | `TestAccStorageHappyPathAndRelease` | — | pass (preparation, pre-release) | pass (67.8 s) |
| API crash before acceptance | `TestAccStorageAPICrashBeforeAcceptance` | real (SIGKILL at a gate) | pass (preparation) | pass (7.4 s) |
| API crash after acceptance | `TestAccStorageAPICrashAfterAcceptance` | real (response dropped, SIGKILL) | pass (preparation) | pass (6.7 s) |
| Duplicate submission | `TestAccStorageDuplicateSubmission` | — | pass (preparation) | pass (6.6 s) |
| Conflicting idempotency key | `TestAccStorageConflictingIdempotencyKey` | — | pass (preparation) | pass (6.3 s) |
| Concurrent uploads, two principals, two workers | `TestAccStorageConcurrentUploads` | — | pass (preparation) | pass (6.6 s) |
| NATS unavailable | `TestAccStorageNATSUnavailable` | real (container stopped) | pass (preparation) | pass (9.3 s) |
| Duplicate JetStream delivery | `TestAccStorageDuplicateJetStreamDelivery` | real (ACK lost, SIGKILL, redelivery) | pass (preparation) | pass (65.9 s) |
| MaxDeliver exhaustion | `TestAccStorageMaxDeliverExhaustion` | real (PostgreSQL refused → NAK × 10) | pass (preparation) | pass (36.2 s) |
| Stream loss (`purged`, `deleted`) | `TestAccStorageStreamLossRecovery` | real (broker stream purged/deleted) | pass (preparation) | pass (68.9 s) |
| Stalled worker | `TestAccStorageStalledWorkerRecovery` | real (SIGSTOP) + proxy hold | pass (preparation) | pass (24.2 s) |
| Moebooru unavailable before upload (`503`, `container-stopped`) | `TestAccStorageBooruUnavailableBeforeUpload` | proxy 503; real container stop | pass (preparation) | pass (29.2 s) |
| Accepted but response lost (`lookup-reconciles`, `unresolved-then-reconcile`) | `TestAccStorageAcceptedButResponseLost` | proxy (response dropped) | pass (preparation; JPEG ended `attempts_exhausted` after 2 of 3 sends, fixed since by c8ec02c) | pass (35.1 s) |
| Worker crash during upload (`after-remote-processing`, `before-remote`) | `TestAccStorageWorkerCrashDuringUpload` | real (SIGKILL) + proxy hold | pass (preparation) | pass (27.5 s) |
| Worker crash after remote success | `TestAccStorageWorkerCrashAfterRemoteSuccess` | real (SIGKILL in the commit) | pass (preparation) | pass (16.4 s) |
| PostgreSQL fails during result commit | `TestAccStoragePostgresFailureDuringCommit` | real (container stopped) | pass (preparation) | pass (17.4 s) |
| Lease expiry during the external operation | `TestAccStorageLeaseExpiryDuringExternalOp` | real (PostgreSQL black-holed) | pass (preparation) | pass (26.4 s) |
| Cancel races the upload (`response-delivered`, `response-lost`) | `TestAccStorageCancelRace` | proxy hold + cancel | pass (preparation) | pass (6.8 s) |
| Transformed JPEG and retention | `TestAccStorageTransformedJPEGRetention` | — (Moebooru strips COM/EXIF) | pass (preparation) | pass (69.3 s) |
| Missing or corrupted staged input | `TestAccStorageMissingOrCorruptedStagedInput` | real (file changed/removed) | pass (preparation) | pass (22.2 s) |
| Staging quota exhausted | `TestAccStorageStagingQuotaExhausted` | `api.uploads.quota_bytes` | pass (preparation) | pass (assertion fixed after 2febcd9 to accept `staging_principal_quota_exceeded`; race rerun 69.8 s) |
| Staging filesystem full | `TestAccStorageStagingFilesystemFull` | real (192 KiB tmpfs) | pass (preparation) | pass (8.2 s) |
| Missing remote post or original (`original-404`, `post-missing`) | `TestAccStorageMissingRemotePostOrOriginal` | proxy 404 / `[]` | pass (preparation) | pass (7.3 s) |
| Two principals, identical bytes | `TestAccStorageTwoPrincipalsIdenticalBytes` | — | pass (preparation) | pass (6.5 s) |
| Restart persistence | `TestAccStorageRestartPersistence` | real (roles SIGTERM, containers stopped) | pass (preparation) | pass (19.0 s) |
| Cleanup races, never-sent discard | `TestAccStorageCleanupRaces` | proxy holds, failed/unresolved inputs | pass (preparation, before the discard rule) | pass (309.7 s) |
| `p1-storage-v2` happy path and idempotent refresh | `TestAccStorageV2HappyPath` | — | pass (pre-release) | pass (8.3 s) |
| Metadata failure keeps storage (`booru-unavailable`, `content-conflict`) | `TestAccStorageMetadataFailureKeepsStorage` | proxy 503 / rewritten `md5` | pass (pre-release) | pass (75.2 s) |
| Booru auth and TLS failures (`invalid-api-key`, `untrusted-tls`) | `TestAccStorageBooruAuthAndTLSFailure` | real wrong key; real TLS with an untrusted CA | pass (pre-release) | pass (31.3 s) |

Total in the final run (2febcd9, race-instrumented role binaries): 29 scenarios, 28 passed and 1 failed (`TestAccStorageStagingQuotaExhausted`, a test assertion; passes after the fix), 0 skipped, 0 data races, 1033 s.

## P1 topology matrix

Runner: `make acceptance-topology` ([testing.md](testing.md#topology-matrix)). Each case runs in its own Compose project with normal networking; storage and metadata smokes in `TOPO_STORAGE_CASES` (default `2:1 0:0`).

| Case (PostgreSQL:NATS) | Meaning | Earlier | Final run |
|---|---|---|---|
| `0:0` | external PostgreSQL and NATS, separately deployed Moebooru; storage + metadata smoke | pass (preparation, 14 checks; pre-release, 15 checks with metadata) | pass (15 checks) |
| `0:1` | external PostgreSQL, bundled NATS | pass (preparation, 13 checks) | pass (13 checks) |
| `1:0` | bundled PostgreSQL, external NATS | pass (preparation, 12 checks) | pass (12 checks) |
| `1:1` | default | pass (preparation, 9 checks) | pass (9 checks) |
| `2:0` | bundled PostgreSQL + `postgres-booru`, external NATS | pass (preparation, 12 checks) | pass (12 checks) |
| `2:1` | bundled PostgreSQL + `postgres-booru`, bundled NATS; storage + metadata smoke | pass (preparation, 13 checks; pre-release, 11 checks with metadata) | pass (11 checks) |

## P1 TLS and authentication failure paths

Runner: `make acceptance-tlsauth` for PostgreSQL and NATS ([testing.md](testing.md#tls-and-authentication-failure-paths)); Booru cases are storage scenarios. Expected errors per case: [STORAGE.md](../tests/acceptance/STORAGE.md#tls-and-authentication-failure-paths).

| Case | Expected | Earlier | Final run |
|---|---|---|---|
| `control` | TLS 1.3 sessions on PostgreSQL (`pg_stat_ssl`), TLS NATS connection | pass (pre-release) | pass |
| `pg-wrong-password` | refused, SQLSTATE 28P01 | pass (pre-release) | pass |
| `pg-untrusted-ca` | x509 unknown authority | pass (pre-release) | pass |
| `pg-wrong-host` | certificate host mismatch | pass (pre-release) | pass |
| `pg-tls-to-plain` | refused, no plaintext fallback | pass (pre-release) | pass |
| `pg-disable-with-ca` | configuration rejected at load | pass (pre-release) | pass |
| `pg-plain-to-tls` | refused by the server (SQLSTATE 28000) | pass (pre-release) | pass |
| `nats-wrong-password` | Authorization Violation | pass (pre-release) | pass |
| `nats-untrusted-ca` | x509 unknown authority | pass (pre-release) | pass |
| `nats-tls-to-plain` | refused, no plaintext fallback | pass (pre-release) | pass |
| `nats-tls-on-plain-url` | configuration rejected at load | pass (pre-release) | pass |
| Booru invalid API key | `booru_unauthorized` / `metadata_booru_unauthorized`, permanent; key never logged | pass (pre-release, `TestAccStorageBooruAuthAndTLSFailure`) | pass (final storage matrix) |
| Booru untrusted TLS certificate | handshake refused, no plaintext request, `booru_unavailable` | pass (pre-release, same test) | pass (final storage matrix) |

Not exercised: mTLS (client certificates) against real servers, the API listener TLS (`api.tls`), the Compose TLS overlay with the role containers (only rendered by `make compose-config`), and a full upload over Booru HTTPS with the right CA (only the probe through the TLS front). A degraded Booru check is visible only in the role log; `/health/ready` reports no check details.

## P1 backup and restore drill

Runner: [tests/backup/drill.sh](../tests/backup/drill.sh) ([testing.md](testing.md#backup-and-restore-drill)); procedure in [operations.md](operations.md#backup-and-restore). Source collection: stored, transformed, unresolved and pending uploads and a `p1-storage-v2` job with metadata version 2 (tag edit + refresh). Checks after restoring into a new project: tables, metadata versions and digests, `asset_metadata` states, `current_metadata_version`, storage/job/step/event state, posts, md5s and original sha256; refusals of tampered backups and bundles; restore ignores local `.env` and `compose.override.yaml` (`DRILL_POISON_LOCAL_CONFIG=1`); refresh to version 3 and new uploads on the restored stack.

| Variant | Earlier | Final run |
|---|---|---|
| `DRILL_POSTGRES_INSTANCES=2` (Moebooru on `postgres-booru`) | pass (development runs, recorded in [operations.md](operations.md#restoring-into-a-new-project-only)) | pass (4dc23a3) |
| `DRILL_POSTGRES_INSTANCES=1` (Moebooru database on the shared server) | pass (same) | pass (4dc23a3) |

Not verified: external PostgreSQL, broker or Moebooru; a non-`public` Processing schema; restoring onto another host, engine or PostgreSQL major version.

## P1 upgrade from P0

Procedure: [operations.md](operations.md#upgrading-from-p0). Exercised by hand (no script) on a disposable copy of a P0 installation (images `0.1.0-p0`, migrations 0001–0006, roles as the superuser) with fixture and upload jobs: backup with the new tools, adoption (`processing-db-provision ADOPT_OWNER=booeluo_processing`), `make compose-up` applying 0007–0009, P0 data unchanged, P0 jobs and idempotency replays working, opt-in Booru and workers, a `p1-storage-v2` upload stored with its metadata. Rollback verified both before the migrations (P0 images on the adopted, unmigrated database) and after them (restore of the pre-upgrade backup into a new project started from the P0 checkout).

| Item | Status |
|---|---|
| Upgrade in place, P0 data and replays preserved | verified (manual exercise) |
| Rollback before and after the point of no return | verified (manual exercise) |
| Repeat on the release commit | pass (4dc23a3, documented order; see the command table) |
| Topology change during the upgrade (`POSTGRES_INSTANCES=2`) | not exercised |

## P1 security review

Findings of the security review at the end of P1, all fixed with tests ([security.md](security.md#recent-fixes)):

| Finding | Fix | Evidence | Final run |
|---|---|---|---|
| Staging quota pinning by never-sent storage uploads | discarded after `api.uploads.cleanup.retention` (`staging: discarded`, later retry `422 input_invalidated`) | `TestIntegrationStorageDiscardNeverSent`, `TestIntegrationStorageDiscardKeepsSent`, `TestIntegrationStorageDiscardRacesRetry`, `TestJobStorageViewDiscarded`, `TestAccStorageCleanupRaces` | pass (unit/integration on 2febcd9; live: never-sent discard in `TestAccStorageCleanupRaces`) |
| One client filling the global staging quota | per-principal share (`api.uploads.max_bytes_per_principal`, `max_files_per_principal`, migration 0009), `507 staging_principal_quota_exceeded` | `TestUploadPrincipalQuota`, `TestUploadPrincipalQuotaRefusedAtCommit`, `TestReserveForPrincipal`, `TestIntegrationCreateStagedPrincipalQuota` | pass (unit/integration on 2febcd9; live: 507 `staging_principal_quota_exceeded`) |
| Back-to-back metadata refreshes | per-revision cooldown for non-admins (`api.metadata_refresh_min_interval`, `429 metadata_refresh_too_soon` with `Retry-After`) | `TestRefreshMetadataCooldown`, `TestIntegrationMetadataRefreshCooldown` (the storage matrix runs with the cooldown off) | pass (unit/integration on 2febcd9; live: 429 with `Retry-After`) |
| Admin name (`actor`) in a client's event stream | `actor` streamed to admins only | `TestStorageEventsHideActor` | pass (unit/integration on 2febcd9; live: no `actor` in the client stream) |
| Vulnerable indirect dependencies | `klauspost/compress` v1.20.2, `golang.org/x/crypto` v0.60.0 | `govulncheck` v1.10.0: no vulnerabilities (2026-12-06) | pass (rerun on 2febcd9) |
| Restore trusting the backup directory and local Compose context | manifest/bundle validation, `BACKUP_EXPECT_SHA256`, local overrides ignored | backup drill (tampering refusals, `DRILL_POISON_LOCAL_CONFIG=1`) | pass (4dc23a3 drill) |

Accepted residual risks (write-capable Booru key in worker-metadata, existence oracle for identical images, plain HTTP to Moebooru on the backend network, unencrypted backups, no authentication rate limiting) are listed in [security.md](security.md#accepted-risks-and-known-gaps).

## P1 final run

The release runs: all suites on 2febcd9, and the backup drill and the P0 → P1 upgrade repeated on 4dc23a3 after their fixes. The two quota assertions that failed on 2febcd9 were test assertions only and were rerun after the test fix (9398b57).

| Command | Result |
|---|---|
| `gofmt -l .`, `go vet ./...`, `go build ./...` | pass (2febcd9: no gofmt output, vet and build clean) |
| `go test ./...`, `go test -race ./...` | pass (2febcd9: `make test-race`, 38 packages) |
| `make test-integration` (fresh PostgreSQL/NATS, `-race`) | pass (2febcd9: 9 packages, 0 skips) |
| `make test-e2e` | pass (2febcd9) |
| `make test-acceptance` (P0 fault scenarios) | pass: 13/14 on 2febcd9, `TestAccStagingAndInputFaults` failed on an assertion that did not know `staging_principal_quota_exceeded`; after the test fix it passes |
| `make acceptance` (normal mode) | pass (2febcd9: stack E2E before and after restart, dbprivileges 7/7 twice) |
| `make test-storage-acceptance` (with `BOOELUO_ACC_RACE=1`) | pass: 28/29 on 2febcd9 with race-instrumented roles (0 data races, 1033 s); `TestAccStorageStagingQuotaExhausted` failed on the same assertion and passes after the test fix (race-instrumented rerun) |
| `make acceptance-topology` (all six cases) | pass (2febcd9: 6/6 cases, 72 checks) |
| `make acceptance-tlsauth` (all eleven cases) | pass (2febcd9: 11/11) |
| `tests/backup/drill.sh all` (`DRILL_POSTGRES_INSTANCES=2` and `1`) | pass (4dc23a3: PG=2 261 s, PG=1 251 s, `ALL CHECKS PASSED`, tampering refusals, local config not inherited). On 2febcd9 both failed with `429 metadata_refresh_too_soon` (drill not adapted to the cooldown), fixed in 4dc23a3 |
| P0 → P1 upgrade exercise | pass (4dc23a3, the documented order: P0 roles healthy with RestartCount 0 through the backup, migrations 0007–0009, P0 data identical, `p1-storage-v2` stored with metadata, restore-based rollback verified on 2febcd9). On 2febcd9 the earlier order left the P0 roles crash-looping (fixed in 4dc23a3) |
| `make compose-config`, `make check` | pass (2febcd9 and 4dc23a3) |
| `govulncheck ./...` | pass (2febcd9, govulncheck v1.10.0: no vulnerabilities found) |

## P1 unmet, deferred and out of scope

- **Content replacement on the Booru — deferred.** A post whose file was replaced in Moebooru is detected (reported MD5 ≠ verified stored MD5) and recorded as `content_conflict` with the reported MD5; storage is untouched and nothing is re-verified or re-derived. Only simulated at the HTTP proxy (`TestAccStorageMetadataFailureKeepsStorage`, `content-conflict`), never by a real replacement inside Moebooru.
- **Read-only Booru credential for worker-metadata — deferred.** It uses the upload service account's key; Moebooru has no read-only API role.
- **Transport not exercised end to end:** mTLS to PostgreSQL/NATS, the API listener TLS (`api.tls`), the role containers with the Compose TLS overlay, and Booru HTTPS with the right CA through a full upload. PostgreSQL/NATS TLS failure paths and the Booru untrusted-certificate path are verified.
- **Docker engine not exercised:** every P1 container run used Podman (with the Docker Compose provider); `CONTAINER_ENGINE=docker` is supported but untested.
- **External Moebooru:** upgrading or backing up an externally managed Moebooru is not covered (the topology `0:0` case only reads and writes a separately deployed one); upgrades between Moebooru revisions are not verified.
- **Partial:** the `stale` metadata state and stale-observation ordering are covered by unit/integration tests only; no process-level worker-metadata crash scenario; a refused TCP connection to Moebooru is seen only through the proxy (as 502).
- **Out of scope for P1:** high availability and multiple replicas, Kubernetes, S3 or other object storage, real AI models and recognition workers, a frontend, Caddy or another reverse proxy, a watchdog or automatic metadata polling, Prometheus-based monitoring.


## Semantic Booru acceptance

Later semantic and Web UI acceptance runs are recorded in the [first handoff](handoff/2026-12-07-semantic-booru.zh-TW.md) and [second live acceptance report](handoff/2026-12-07-live-acceptance-round2.zh-TW.md). These reports document their historical run conditions and remaining limitations, not a guarantee for a new Compose installation. The complete beginner installation and real-provider Compose path still require a fresh deployment check.

## AI provider configuration (2026-12-08)

This section was added on 2026-12-08 and covers one change: the version-2 AI provider file with several connections, the capability-to-profile bindings, the budget ledger in PostgreSQL, and the Compose AI overlay with its Makefile targets. Everything above it is earlier history and is unchanged.

**Scope: mock providers and disposable infrastructure only.** The provider endpoints in every check are local mock servers, and the database is a disposable test PostgreSQL. No request was sent to a live or paid provider, no real provider key was read, and no existing installation or its data was used. Provider-side behaviour (model output, reported cost, routing, rate limits, billing) is therefore **not** verified by this section.

What the checks are, and where they live, is described in [testing.md](testing.md#ai-configuration-tests).

Results of the run on 2026-12-08 (Podman 6.2 with the Docker Compose provider, Go toolchain of the repository, disposable `pgvector` PostgreSQL 18 and NATS 2.15 containers on loopback ports):

| Check | Result |
|---|---|
| `make fmt-check vet test build` | passed (78 packages) |
| `make test-race` | passed (78 packages, no race reported) |
| `make test-integration` with `BOOELUO_TEST_POSTGRES_DSN` and `BOOELUO_TEST_NATS_URL` set | passed (21 packages, race detector on); includes the ledger tests (`TestIntegrationBudget*`: settlement, unknown outcomes held until resolved, limits and a lowered cap, 8 concurrent workers against one cap, legacy opening balance) and `TestIntegrationProvisionOpenAndCall` (provider file, provisioning, a call through the budget gate to the mock, restart, exhausted budget, immutable profile and vector space) |
| `make compose-config` | passed |
| `make web-install`, `make web-test web-build` | passed (13 test files, 78 tests; production build) |
| `pnpm gen:api` | regenerated `schema.d.ts` is identical to the committed file |
| `make acceptance` in an isolated project (AI disabled, the default) | passed; the project, its volumes and network were removed afterwards |
| `make ai-check` through Compose for `providers.example.yaml`, `providers.mixed.example.yaml` and `providers.selfhosted.example.yaml` | each printed `"ok": true`; with the stack secrets missing the target refused before starting a container |
| Process-level smoke with AI enabled (host binaries, mock provider on loopback): `migrate` with provisioning, `api`, `worker-vision`, `worker-embedding` | `GET /v1/system/ai` returned 401 without credentials; with a client token it reported `worker_unavailable` for the worker capabilities before the workers started and every capability ready afterwards; two `POST /v1/search/text` requests returned 200 and `migrate -budget-status` then showed 2 attempts and a settled amount; no log file contained the test key |

Not run: the Playwright browser tests (`make web-e2e`), and a Compose stack with AI enabled (the semantic roles together with Moebooru, ingestion and a mock provider reachable from the containers).

Not covered by this section:

- any call to a real provider, including OpenRouter, and the correctness of reported costs;
- a running Compose deployment with AI enabled against real endpoints;
- the self-hosted template against a real local model server;
- the legacy single-connection provider file with its external campaign ledger, beyond the unit tests that load it.


### Installation follow-up (2026-12-08)

An operator's Podman deployment exposed a stale migrate image (`flag provided but not defined: -ai-check`), a JPEG submitted with `Content-Type: image/png` (HTTP 415), and an accepted semantic job with every step pending and zero attempts. The container list and system health showed no coordinator, outbox, Moebooru, ingestion or metadata services after starting only the AI roles. These are observed failures, not successful end-to-end acceptance. The `ai-check` target now requests a build before running the one-shot; regression assertions cover the enabled and disabled commands. The installation and getting-started instructions distinguish complete deployment from AI reconfiguration, check ready instances and show MIME-aware uploads and job tracking. Fresh-image, stale-image and full AI-enabled Compose acceptance with a real provider remain to be run; this follow-up does not claim they passed.

## Automatic writeback candidate (dev port)

The earlier automatic-writeback candidate was ported onto dev, retaining the current provider bindings, AI status and budget migrations. Migration 0027, guard v2, settings/epoch admission, and the new deployment instructions require fresh verification. The delivery environment did not execute the Go 1.27.4 suite, PostgreSQL integration suite, real Moebooru concurrency tests, Compose or browser acceptance. No production-readiness claim is made.

## Deployment compatibility candidate

The prior Podman acceptance evidence is historical. This candidate adds local file-backed secret preparation, shared read-only bind labels, explicit interrupted-bootstrap recovery and dual-engine CI/test entry points. Locally executed shell tests use simulated SELinux and do not establish actual container access. Docker Engine, rootless Podman, real SELinux Enforcing, PostgreSQL role provisioning, full storage/AI/writeback and backup/restore acceptance of this revision remain pending until actual test results are recorded. No production-readiness claim is made.


### Consolidated installation lifecycle

The previous deployment workflow for commit `1988074` ([run 49328346560](https://github.com/sukanemoero/booeluo/actions/runs/49328346560)) completed on both engines. The Docker and Podman host/bootstrap jobs and all four empty Managed Registry full-library jobs (one/two PostgreSQL servers per engine) passed. Both storage-to-Managed first-enable jobs failed at the key-init probe's exact stdout comparison. The underlying command's expected result is a single line; this revision retains fail-closed database authority verification while accepting the exact result line amid Compose progress output. The new journaled installer, unified CHECK/INIT_KEY interface, and all live acceptance cases must be rerun for this revision; prior passes are not proof of the changed implementation. No paid provider, SELinux Enforcing or backup/restore drill is claimed here.

### Native Compose provider compatibility

This development candidate introduces explicit engine/provider selection, a native podman-compose 1.6.0+ adapter, normalized model inspection, one-shot/readiness checks, and provider identity in the initial-install journal. CI now schedules host/bootstrap and full-library tests for Docker/Docker Compose, Podman/Docker Compose and Podman/podman-compose. Prior successful runs of the Docker Compose provider do not establish native provider acceptance. Record actual results of this revision before declaring it fully supported. Native backup/restore, custom topologies, SELinux Enforcing and real AI-provider import/inference remain unverified.

The first native-provider matrix ([run 49339475370](https://github.com/sukanemoero/booeluo/actions/runs/49339475370), `b2c49db`) passed the eight daemon-free adapter tests, but all four native-provider jobs failed at `CMP-001`: the adapter accepted bare `version` yet rejected `version` after the normal Make Compose global flags. The follow-up corrects this dispatch and adds both a CLI regression and a full fake-engine preflight test. A passing provider probe alone is not live deployment acceptance; the corrected revision still needs the real matrix to pass.

The next run ([49340079799](https://github.com/sukanemoero/booeluo/actions/runs/49340079799), `0d5b425`) passed native CMP-001 through CMP-004, but both Managed install plans failed at the separate AI overlay render. Upstream podman-compose 1.6.0's strict scalar merge rejects the base API upload-plan null environment value overridden by the Managed overlay. The storage-to-Managed job also reached bootstrap but rejected a one-shot `db-provision` target whose profile was not explicitly active. The follow-up preserves the original Managed default and environment precedence with a private, unexpanded compatibility copy of the shipped base YAML, explicitly selects the provisioning profile only for the one-shot, and handles the running-service status filter. Real provider and full-stack validation must still run; these changes are not a live acceptance claim.

Native config also leaves bare service environment names as null even when the merged dotenv/shell supplies a value at runtime. The normalized model now resolves these pass-through values with the provider's actual precedence so bootstrap and scope guards inspect the effective endpoint rather than an incorrect application YAML fallback. Bare dotenv declarations with no value are refused for selected service environment entries.

### Automatic initial AI import selection

Explicit `install` and `ai-up` now default to source-based `IMPORT_AI=auto`; ordinary `up` and updates retain the no-import default. The installer records the resolved 0/1 choice. The existing authoritative active/candidate, mounted-source validation and publication CAS remain mandatory. Fake-engine regression coverage was extended for automatic selection, absence, dangling source, invalid candidate preflight, explicit skip/require, active release preservation and read-only planning. The changed full repository tests and live Compose matrix still require execution; no provider call or real publication is claimed by the editing agent.

A separate local GNU Make harness reproduced the changed policy-resolution and recursive-invocation macros and passed 14 cases (including absent/present/dangling source, skip, explicit auto for up, disabled and Legacy modes, invalid value and CHECK). This is not execution of the full repository regression suite. The live test now points auto detection at an isolated absent source rather than the operator's local provider configuration.

---

## Four-Service Mesh Integration (`integration/four-service-mesh`, 2026-12-22)

### Baseline and Pinned Peer Revisions

- **Approved `origin/dev` baseline:** `e44f1816f941c3a219ee4ee5ba5f20e34d6641bee481ce426282f06dcb5de18e`
- **Pinned `booeluo-core` contract baseline:** `f73a7716c9021d024eee17ece14d021d39dcf2ab` (`docs/core/contracts.md`, `docs/core/openapi.yml` v1.1.0, `docs/core/operations.md`)
- **Pinned `booeluo-security` contract baseline:** `b5a4b44693b4409b721bcfd007b7790fc054bb62` (`docs/contracts.md`, `docs/operations.md`, `docs/acceptance.md`, `deploy/keycloak/realm.json`)
- **Environment:** Linux `7.3.8-200.fc44.x86_64`, `uid=1000` (rootless), `go1.27.4 linux/amd64`, `podman 5.8.11`, `podman-compose 1.6.0`, `systemd 259`, CPU `12th Gen Intel(R) Core(TM) i5-12500H` (16 threads).

### Executed Verification Commands and Results (Unit & Loopback Fixture Tests — NOT Live Peer Containers)

| Command | Result | Scope & Exact Counts |
| --- | --- | --- |
| `go vet ./...` | **PASS** | 0 diagnostics across renamed module `github.com/sukanemoero/booeluo-backend` |
| `go test -count=1 ./...` | **PASS** | **96 packages PASS, 0 FAIL**, 23 packages `[no test files]` (remediated baseline failures: 48 migrations verified in `TestLoadMigrations`, upload spy accounting fixed in `TestNormalizedDuplicateRetainsInput`; PostgreSQL DSN-gated integration tests skipped without live DB) |
| `go test -race -count=1 ./internal/core/federation/... ./internal/core/config/... ./internal/infrastructure/peertls/... ./internal/infrastructure/securityclient/... ./internal/infrastructure/coreclient/... ./internal/infrastructure/postgres/... ./internal/modules/execution/... ./internal/modules/ratelimit/... ./internal/modules/api/... ./internal/modules/coordinator/... ./internal/modules/outbox/... ./internal/modules/ingestion/... ./internal/modules/aiwire/... ./internal/runtime/... ./cmd/api/...` | **PASS** | **17/17 packages PASS, 0 FAIL** under `-race` |
| `make test-deployment-unit` | **PASS** | **14/14 host-only deployment suites PASS** non-interactively (including `tests/deployment/quadlet-lifecycle.sh` and 15/15 `tests/deployment/compose-native.py` tests; zero containers started) |

### Negative Security, Fault, and Concurrency Coverage (Fixture Verification)

- **OIDC & Integrated Auth:** Static admin bearer token rejected (`401`) in `federation.mode=integrated`; Core-only `aud=core-api` token rejected (`401`); browser `typ=JWT` rejected; forbidden JOSE headers (`jku`/`crit`) rejected; unknown `kid` fails closed during JWKS outage (`503`) while cached valid key continues within 60s TTL; live RSA-2048 JWKS key rotation verified.
- **Execution Delegation & Redemption:** Keycloak `client-x509` + exact SPIFFE URI SAN verified; `aal1` denied (`ErrInsufficientAssurance`); mismatched signed `core_revision_id` and `>60s` grant TTL rejected locally before reaching Core; HTTP `409` proven NOT to be a local receipt (audited as `replay_409_unverified`; replacement grant minted only under valid human delegation; fails closed when delegation expires); uncertain timeout audited as `ambiguous` and reconciled without replaying consumed `jti`; Core `404` / revision change fails closed (`ErrRevisionChanged`); crash-after-redemption resumes from persisted snapshot during complete Core + Security outage; 16-way concurrent redemption and 48-job bounded-worker concurrency + cancellation pass under `-race`.
- **OpenBao Secrets:** Native mTLS cert auth + KV v2 version-pinned retrieval verified; soft-deleted version fails closed (`ErrSecretVersionMissing`); policy denial (`403`), non-allowlisted refs, path traversal, and sealed OpenBao (`503`) fail closed; provider secret bytes verified absent from persisted snapshot JSON and error strings.
- **TLS Rotation & Explicit Proxy Isolation:** Live client leaf cert rotation, CA trust overlap, and old-CA retirement verified on fresh handshakes; expired server cert, wrong `ServerName`, mismatched SPIFFE SAN, and plaintext `http://` targets rejected; explicit proxy mode (`explicit_proxy`) verified end-to-end and proven to fail closed on proxy crash/outage with zero automatic direct bypass.
- **Rootless Podman Quadlets:** All rendered units audited for non-root `65532:65532`, `ReadOnly=true`, `DropCapability=ALL`, `NoNewPrivileges=true`, bounded `--memory`/`--pids-limit`/`--cpus`, `noexec,nosuid,nodev` tmpfs, zero engine socket mounts, zero privileged/host-network flags, zero public DB/NATS ports, foreign destination ownership guard, strict non-shell config parsing, and separation of `provision`/`migrate` from routine `up`.

### Measured Benchmarks (`go test -run '^$' -bench ... -benchtime=500ms ./internal/modules/execution/...`)

| Benchmark | Iterations | Time/op | Bytes/op | Allocs/op |
| --- | --- | --- | --- | --- |
| `BenchmarkAcquireSnapshotCachedLocal-16` | 2,775,651 | `219.8 ns/op` | `0 B/op` | `0 allocs/op` |
| `BenchmarkBoundedConcurrentRedemption/workers=1-16` | 4,660 | `119,984 ns/op` | `50,991 B/op` | `471 allocs/op` |
| `BenchmarkBoundedConcurrentRedemption/workers=4-16` | 4,851 | `117,661 ns/op` | `50,759 B/op` | `470 allocs/op` |
| `BenchmarkBoundedConcurrentRedemption/workers=8-16` | 4,852 | `117,309 ns/op` | `50,330 B/op` | `469 allocs/op` |

*Note:* Loopback in-process RSA-2048/TLS fixtures saturate the 16-thread CPU at `SetParallelism(1)` (`16` goroutines), so higher worker multipliers show flat latency (`~117–120 µs/op`) with stable allocations and no lock-contention regression; no speedup beyond measured numbers is claimed.

### Remaining Live Integration Gates and Blockers

1. **Live peer container integration (NOT executed in this run):** End-to-end tests against running Rootless Podman instances of `booeluo-core` (`f73a7716`), `booeluo-security` (`b5a4b446`, Keycloak 26.8.4 + OpenBao 2.7.4), and live PostgreSQL 18 + NATS JetStream (`BOOELUO_TEST_POSTGRES_DSN`, including `TestIntegrationCoreExecutionSnapshots` on migration `0048`) remain required before claiming live peer qualification.
2. **Cross-user Rootless Podman mesh qualification (NOT executed):** Real Kuma/Envoy explicit proxy and cross-user Linux account networking belong to main `booeluo` and have not been qualified here.
3. **Pending peer contracts:** Backend API OIDC audience/scopes, Frontend BFF token acquisition, long-running async revocation policy, Core `credential_ref` KV v2 version field, and separated Backend-to-Core media ingestion / authorized tag writeback remain open (see [four-service-integration.md](four-service-integration.md#5-concise-proposals-for-pending-peer-contracts-not-implemented-as-live-endpoints)).
4. **Migration / rollback:** See [four-service-integration.md](four-service-integration.md#4-migration-and-rollback-procedure-0048_core_execution_snapshotssql).
