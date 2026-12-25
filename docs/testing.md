# Testing

> This page is for developers and maintainers. Normal users should follow [Installation](installation.md) and [Getting Started](started.md) to verify deployment and use the library; no test suite is required for everyday installation or startup.

This document is for developers and operators who run or extend booeluo's test suites: what each suite covers, how to run it, which gate variables enable it and how the suites stay away from real data. Results of the release acceptance runs are recorded in [acceptance.md](acceptance.md).

booeluo has four levels of tests: unit tests that need nothing, integration tests against a real PostgreSQL and NATS, an in-process end-to-end test of the whole pipeline, and acceptance tests that run the real binaries and containers, including fault injection. P1 (Storage First) adds a storage fault matrix against a real Moebooru, a deployment topology matrix, TLS/authentication failure paths and a backup/restore drill. Every suite that needs services is skipped by `go test ./...` unless its gate variable is set.

- [Suites and gates at a glance](#suites-and-gates-at-a-glance)
- [Unit tests](#unit-tests)
- [Integration tests](#integration-tests)
- [End-to-end test](#end-to-end-test)
- [Bootstrap tests](#bootstrap-tests)
- [AI configuration tests](#ai-configuration-tests)
- [Database privilege tests](#database-privilege-tests)
- [Booru tests](#booru-tests)
- [Acceptance tests](#acceptance-tests)
- [Storage acceptance (P1)](#storage-acceptance-p1)
- [Topology matrix](#topology-matrix)
- [TLS and authentication failure paths](#tls-and-authentication-failure-paths)
- [Backup and restore drill](#backup-and-restore-drill)
- [Isolation rules](#isolation-rules)
- [What is covered](#what-is-covered)

## Suites and gates at a glance

| Suite | Command | Gate (skipped without it) | Needs | Default loopback ports |
|---|---|---|---|---|
| Unit | `make test`, `make test-race`, `make check` | none | Go; `make check` also a compose provider (`compose config` only) | — |
| Integration | `make test-integration` | `BOOELUO_TEST_POSTGRES_DSN` (NATS tests: `BOOELUO_TEST_NATS_URL`, `_USER`, `_PASSWORD`; TLS tests: `BOOELUO_TEST_POSTGRES_TLS_*`, `BOOELUO_TEST_NATS_TLS_*`) | disposable PostgreSQL 18 + pgvector, optionally NATS with JetStream | your choice (examples: 55432, 54222) |
| In-process e2e | `make test-e2e` | `BOOELUO_TEST_E2E=1` (set by the target) + PostgreSQL and NATS variables | same services; never concurrently with `test-integration` on one broker | — |
| Bootstrap render | `go test ./tests/bootstrap/` (part of `make test`) | none (skips without `podman compose`) | a compose provider | — |
| Bootstrap live | `go test -run TestBootstrapLive ./tests/bootstrap/` | `BOOELUO_BOOTSTRAP_LIVE=1` | container engine; `BOOELUO_BOOTSTRAP_LIVE_PROJECT`, `_PORT_BASE`, `_DIR` | `BOOELUO_BOOTSTRAP_LIVE_PORT_BASE` |
| Database privileges | `go test ./tests/dbprivileges/`, `tests/dbprivileges/adopt.sh` | `BOOELUO_DBPRIV_ADMIN_DSN`, `_MIGRATOR_DSN`, `_APP_DSN`; `adopt.sh`: `BOOELUO_DBPRIV_PROJECT=booeluo-<name>` | a provisioned database / container engine | 57540–57542 (`adopt.sh`) |
| Booru render | `go test ./tests/booru/` (part of `make test`), `make booru-compose-config` | none | a compose provider (`BOOELUO_BOORU_TEST_ENGINE` selects it) | — |
| Booru live | `go test -run TestLive ./tests/booru/` | `BOOELUO_BOORU_LIVE=1` | a disposable Moebooru project (`BOOELUO_BOORU_LIVE_PROJECT`, `_URL`) | that project's |
| Moebooru adapter live | `go test -run TestLive ./internal/infrastructure/moebooru/` | `BOOELUO_TEST_MOEBOORU_URL`, `_USER`, `_API_KEY[_FILE]` | a disposable Moebooru | that instance's |
| P0 fault scenarios | `make test-acceptance` | `BOOELUO_TEST_ACCEPTANCE=1` (set by `faults.sh`); `BOOELUO_ACC_PROJECT=booeluo-acc-<name>` | container engine | 55450 (PostgreSQL), 54240 (NATS) |
| Compose stack | `make acceptance`, `make acceptance-isolated` | `BOOELUO_ACC_STACK=1` (set by `stack.sh`); `BOOELUO_ACC_PROJECT=booeluo-acc-<name>` | container engine + compose provider | 18090 (api), 55450, 54240 |
| Storage fault matrix (P1) | `make test-storage-acceptance` | `BOOELUO_TEST_STORAGE_ACCEPTANCE=1` **and** `BOOELUO_TEST_ACCEPTANCE=1` (both set by `storage.sh`); `BOOELUO_ACC_PROJECT=booeluo-acc-<name>` | container engine, the Moebooru image (`make booru-image`), `unshare`/`nsenter` (util-linux) for the tmpfs scenario | 55460, 54250, 18310 (Moebooru), 55461 (`postgres-booru`), 18311 (Booru fault proxy) |
| Topology matrix (P1) | `make acceptance-topology` | `TOPO_PREFIX=booeluo-[acc-]<name>` | container engine + compose provider, the Moebooru image | from 56500 (`TOPO_PORT_BASE`) |
| TLS/auth failure paths (P1) | `make acceptance-tlsauth` | `TLSAUTH_PREFIX=booeluo-[acc-]<name>` | container engine, `openssl` | 56600–56604 (`TLSAUTH_PORT_BASE`) |
| Backup/restore drill (P1) | `tests/backup/drill.sh all` | `DRILL_PREFIX`, `DRILL_DIR`, `DRILL_PORT_BASE`, `DRILL_IMAGE_TAG` (all required) | container engine + compose provider, the Moebooru image | 20 ports from `DRILL_PORT_BASE` |

## Unit tests

```bash
make check      # gofmt check, go vet, go test ./..., go build ./..., compose file validation
make test       # go test ./...
make test-race  # go test -race ./...
```

`go test ./...` skips every test that needs a database or broker unless the variables below are set. `make check` also runs `compose config` through `podman compose` (or `CONTAINER_ENGINE=docker`), so a compose provider must be installed; nothing is started.

## Integration tests

| Variable | Needed for |
|---|---|
| `BOOELUO_TEST_POSTGRES_DSN` | all integration tests, e.g. `postgres://it:it@127.0.0.1:55432/it?sslmode=disable` |
| `BOOELUO_TEST_NATS_URL`, `BOOELUO_TEST_NATS_USER`, `BOOELUO_TEST_NATS_PASSWORD` | NATS tests (`internal/infrastructure/natsjs`); skipped when the URL is unset |
| `BOOELUO_TEST_E2E=1` | the end-to-end test only; set by `make test-e2e` and cleared by `make test-integration` |
| `BOOELUO_TEST_POSTGRES_TLS_DSN`, `BOOELUO_TEST_POSTGRES_TLS_CA`, `BOOELUO_TEST_POSTGRES_TLS_OTHER_CA` | PostgreSQL TLS tests (`TestTLSIntegration*` in `internal/infrastructure/postgres`): a server with `ssl=on` whose certificate names a DNS host only (e.g. `localhost`) and that listens on 127.0.0.1; the DSN uses that host name (`postgres://u:p@localhost:port/db`), the CA files are the signing CA and an unrelated one. Covers CA files, inline PEM per sslmode (wrong CA and host mismatch rejected, verify-ca ignores the host), and a CloudNativePG-style secret directory with the `..data` layout. Skipped when unset |
| `BOOELUO_TEST_NATS_TLS_URL`, `_USER`, `_PASSWORD`, `_CA`, `_OTHER_CA` | NATS TLS test with an inline CA (`tls://localhost:port`); skipped when unset |

Start a disposable PostgreSQL 18 with pgvector (the same image as Compose) and run the tests:

```bash
podman run -d --name booeluo-it-pg -p 127.0.0.1:55432:5432 \
  -e POSTGRES_USER=it -e POSTGRES_PASSWORD=it -e POSTGRES_DB=it \
  docker.io/pgvector/pgvector:0.8.7-pg18-bookworm@sha256:38681dc6eaf55308e2a4c6de392d131652dcfac70e1263e35cd9b5ea3fe39782
BOOELUO_TEST_POSTGRES_DSN='postgres://it:it@127.0.0.1:55432/it?sslmode=disable' make test-integration
podman rm -f booeluo-it-pg
```

The PostgreSQL role must be allowed to create schemas and, once per database, the `vector` extension.

To include the NATS tests, also start a disposable NATS server with JetStream:

```bash
podman run -d --name booeluo-it-nats -p 127.0.0.1:54222:4222 \
  docker.io/library/nats:2.15.3-alpine3.22@sha256:558394a23dd3c36f2d3a64b51865fd09908010e80a542cea5e75c2af543ed62a \
  -js --user it --pass itpass
BOOELUO_TEST_POSTGRES_DSN='postgres://it:it@127.0.0.1:55432/it?sslmode=disable' \
BOOELUO_TEST_NATS_URL=nats://127.0.0.1:54222 \
BOOELUO_TEST_NATS_USER=it BOOELUO_TEST_NATS_PASSWORD=itpass \
  make test-integration
podman rm -f booeluo-it-nats
```

`make test-integration` runs `go test -count=1 -race` over the `migrate` command and the PostgreSQL, NATS, coordinator, embedding, api, cleanup and staging packages.

## End-to-end test

```bash
BOOELUO_TEST_POSTGRES_DSN=... BOOELUO_TEST_NATS_URL=... \
BOOELUO_TEST_NATS_USER=it BOOELUO_TEST_NATS_PASSWORD=itpass \
  make test-e2e
```

`make test-e2e` runs the `TestE2E*` tests in `internal/modules/api`. They start the coordinator, outbox relay and embedding worker in the test process behind the real HTTP API, against real PostgreSQL and NATS. Run it on its own: it deletes and recreates the `IMAGEGRAPH_*` streams, so it must never run at the same time as `make test-integration` against the same NATS server.

## Bootstrap tests

`go test ./tests/bootstrap/` (part of `make test`) runs `deploy/bootstrap.sh` and the bootstrap make targets against a fake container engine that logs every call and answers `volume inspect` from a file; `compose config` is rendered by the real `podman compose` (the tests skip when it is missing). They cover every topology (`POSTGRES_INSTANCES` 0/1/2 × `NATS_INSTANCES` 0/1), invalid counts, count precedence, idempotent reruns, refused count changes and state drift, missing or empty secrets next to initialized volumes, engine failures, volumes of other Compose projects and the per-role environment pass-through. Nothing is started.

They also render the opt-in `ingestion` profile (`TestIngestionWorkerService`, `TestProcessingEnvPassThrough`, `TestProcessingCredentialSeparation`): `worker-ingestion` appears only with the profile, has the hardening, limits, health check and restart policy of `worker-embedding`, mounts staging read-only, logs in as `booeluo_app`, listens for readiness on `127.0.0.1:9104`, and mounts exactly `postgres_app_password` (as its own login), `nats_password` and `moebooru_service_api_key`, with and without the Booru overlay. It alone receives the Booru HTTP client variables and `BOOELUO_INGESTION_POSTGRES_*`; no service receives `BOOELUO_BOORU_POSTGRES_*`, `BOOELUO_BOORU_MIGRATION_*` or a direct API key, no other Processing service mounts a Moebooru secret, and the Moebooru services never mount a Processing secret.

The opt-in `metadata` profile is rendered the same way (`TestMetadataWorkerService`, and `worker-metadata` in `TestProcessingEnvPassThrough` and `TestProcessingCredentialSeparation`): `worker-metadata` appears only with the profile, has the hardening, limits, health check, restart policy and dependencies of `worker-ingestion`, mounts only its configuration file (no staging or fixture volume), logs in as `booeluo_app`, listens for readiness on `127.0.0.1:9105`, mounts exactly `postgres_app_password` (as its own login), `nats_password` and `moebooru_service_api_key`, receives the Booru client variables, `BOOELUO_METADATA_*` and `BOOELUO_METADATA_POSTGRES_*` but no other worker's variables, gets `/run/tls` from the TLS overlay, and every other service renders identically with and without the profile.

`TestBootstrapLive` starts real servers and is skipped unless `BOOELUO_BOOTSTRAP_LIVE=1`. Give it its own project, ports and directory, never those of a running stack:

```bash
BOOELUO_BOOTSTRAP_LIVE=1 BOOELUO_BOOTSTRAP_LIVE_PROJECT=booeluo-bootlive \
BOOELUO_BOOTSTRAP_LIVE_PORT_BASE=56400 BOOELUO_BOOTSTRAP_LIVE_DIR=/tmp/booeluo-bootstrap-live \
  go test -count=1 -v -run TestBootstrapLive ./tests/bootstrap/
```

It bootstraps `<project>-pg1` (1/1) and `<project>-pg2` (2/1) to healthy, reruns them to show that secrets, volumes and containers are unchanged, shows that a count change is refused, and removes both projects with their volumes.

## AI configuration tests

All of these use mock providers (an `httptest` server on loopback) and never contact a real provider or read a real key. No test in the repository makes a paid call.

| What | Where | Needs |
|---|---|---|
| Provider file: version 2, legacy format, strict decoding, all problems reported together, authentication modes, key from file or environment, relative path anchoring, secrets never in errors, the three committed templates | `internal/infrastructure/providers` (`TestRegistry*`) | nothing |
| Budget account limits and the budget gate | `internal/infrastructure/budget` | nothing |
| `providers` application settings and environment overrides | `internal/core/config` (`config_providers_test.go`) | nothing |
| Plan bindings: default bindings keep the plan identity, custom bindings, missing bindings | `internal/core/jobs` (`plan_bindings_test.go`) | nothing |
| Wiring: the templates bind as documented, only the keys of the requested capabilities are read, gates follow the budget accounts, an exhausted budget sends nothing, billing decides the settlement, plan availability | `internal/modules/aiwire` | nothing |
| Upload refusal of unavailable plans, replay stability across a binding change, the status endpoint | `internal/modules/api` (`uploads_bindings_test.go`, `system_ai_test.go`) | nothing |
| Compose overlay and Makefile: provider file and key mounts per service, nothing AI-related without the overlay, the `BOOELUO_AI_ENABLED` switch, the `ai-*` targets, the preflight, the key directory of `secrets-init`, ignored files | `tests/bootstrap` (`ai_test.go`: `TestAIOverlayWiring`, `TestNoAIWithoutOverlay`, `TestMakeAISwitch`, `TestMakeAITargets`, `TestAIPreflight`, `TestSecretsInitAIDirectory`, `TestAIFilesIgnored`) | a compose provider for the render tests |
| Native budget ledger in PostgreSQL: reserve and settle, unknown outcome held until resolved, limits, concurrent reservations against one cap, legacy spending needs an opening balance, the gate on the ledger | `internal/infrastructure/postgres` (`budget_ledger_integration_test.go`, `TestIntegrationBudget*`) | `BOOELUO_TEST_POSTGRES_DSN` |
| Provision, open and call against a mock provider with the ledger | `internal/modules/aiwire` (`TestIntegrationProvisionOpenAndCall`) | `BOOELUO_TEST_POSTGRES_DSN` |

The ledger tests are skipped unless `BOOELUO_TEST_POSTGRES_DSN` points at a disposable PostgreSQL with pgvector, exactly like the other [integration tests](#integration-tests). Supply that disposable DSN when running `make test-integration`. Without the variable, `go test ./...` may show the package as `ok` while the live cases are skipped; this is not a pass of the ledger.

#### Full multidimensional deployment gate

After upgrading the shipped provider templates, run `go test -count=1 ./cmd/migrate ./internal/infrastructure/providers ./internal/modules/aiwire ./internal/modules/api ./tests/bootstrap`. The template tests require the full OpenRouter and mixed catalogs to expose v5 and five distinct derived spaces; the compatibility and VLM-only examples must remain partial. The route tests cover default, named, split and disabled representation cases; the Makefile test checks overlay ordering with AI on and off. Run both supported engine render checks; do not print a fully interpolated config containing credentials. These are offline checks, not real-provider acceptance.

On a disposable PostgreSQL + pgvector database, run the real `TestAdaptive` and other knowledge-service integration cases with `BOOELUO_TEST_POSTGRES_DSN` and `-v`; inspect that no required case is skipped. Verify clean install and upgrade through migrations 0028--0030, NATS consumers/route revisions, current profiles/spaces, and a v5 upload/refresh with mock or explicitly approved providers. Test same-subject positives/negatives, region/mixed modality, candidate invalidation, owner isolation, transfer denial, budget refusal, and AI-off storage. Verify six roles in adaptive retrieval and measure latency/RSS, budget consumption and quality; a configured capability or normalized score is not measured relevance. Do not use a production database, broker or collection. The deployment CI's AI-off bootstrap matrix is not proof of this full stack. Leave UI unchanged.

```bash
go test ./internal/infrastructure/providers/ ./internal/infrastructure/budget/ ./internal/modules/aiwire/ ./tests/bootstrap/
BOOELUO_TEST_POSTGRES_DSN='postgres://it:it@127.0.0.1:55432/it?sslmode=disable' \
  go test -count=1 -run 'TestIntegrationBudget|TestIntegrationProvisionOpenAndCall' \
  ./internal/infrastructure/postgres/ ./internal/modules/aiwire/
```

## Database privilege tests

`tests/dbprivileges` checks the Processing privilege model ([operations.md](operations.md#processing-database-roles)) against a provisioned database: `booeluo_app` is denied DDL, TRUNCATE, trigger, schema, extension, role and administrative actions, and the live roles connect as `booeluo_app`. `tests/dbprivileges/adopt.sh` builds a P0-shaped installation owned by the old superuser, shows that the new wiring refuses it unchanged, adopts it with `make processing-db-provision ADOPT_OWNER=booeluo_processing` and runs the stack end to end. Both use their own disposable projects; see the script header for the required variables.

## Booru tests

- `go test ./tests/booru/` (render, part of `make test`) and `make booru-compose-config`: the opt-in Booru overlay, secret and variable scoping of every service (no Booru secret or `BOOELUO_BOORU_*` variable in a Processing role), exposure, hardening, add-only secrets, plan topology selection and the Containerfile pinning rules. Nothing is started.
- `BOOELUO_BOORU_LIVE=1 BOOELUO_BOORU_LIVE_PROJECT=booeluo-<name> go test -count=1 -run TestLive ./tests/booru/` against a disposable Moebooru project started with the `make booru-*` targets: CSRF, the sign-up guard, login and API uploads, the service account without a daily limit, DDL refused for the runtime role, Processing containers without Booru secrets. See the header of [tests/booru/live_test.go](../tests/booru/live_test.go) and [booru.md](booru.md#tests).
- The Moebooru adapter (`internal/infrastructure/moebooru`) runs its contract suite against a fake upstream in `go test ./...`; `TestLive` runs it against a real instance when `BOOELUO_TEST_MOEBOORU_URL`, `BOOELUO_TEST_MOEBOORU_USER` and `BOOELUO_TEST_MOEBOORU_API_KEY` (or `_API_KEY_FILE`) are set.

## Acceptance tests

The acceptance tests live in [tests/acceptance/](../tests/acceptance) and are skipped by `go test ./...` unless their gate variable is set. How to run them, and how they keep away from real data, is described in [operations.md](operations.md#acceptance-test-stack); the checklist with the latest results is [acceptance.md](acceptance.md).

| Command | Gate | What runs |
|---|---|---|
| `BOOELUO_ACC_PROJECT=booeluo-acc-<name> make test-acceptance` | `BOOELUO_TEST_ACCEPTANCE=1` (set by `faults.sh`) | `TestAcc*`: the five role binaries, built from the working tree, as real processes against a dedicated PostgreSQL and NATS container pair |
| `BOOELUO_ACC_PROJECT=booeluo-acc-<name> make acceptance` | `BOOELUO_ACC_STACK=1` (set by `stack.sh`) | `TestStackEndToEnd` against the Compose stack in the normal environment, before and after a restart |
| `BOOELUO_ACC_PROJECT=booeluo-acc-<name> make acceptance-isolated` | same | the same in isolated mode (host networking, script-run health checks) |
| `BOOELUO_ACC_PROJECT=booeluo-acc-<name> make test-storage-acceptance` | `BOOELUO_TEST_STORAGE_ACCEPTANCE=1` and `BOOELUO_TEST_ACCEPTANCE=1` (set by `storage.sh`) | `TestAccStorage*`: the P1 storage fault matrix ([below](#storage-acceptance-p1)) |

`make test-acceptance` runs `-run ^TestAcc`, which also matches `TestAccStorage*`; those skip there because `BOOELUO_TEST_STORAGE_ACCEPTANCE` is not set.

The fault scenarios inject faults deterministically instead of relying on timing:

- **Fault gates.** A trigger installed in the scenario's database makes one role's statement wait on an advisory lock held by the test, selected by the role's `application_name`. The test waits until `pg_stat_activity` shows the role blocked there, so the role's transaction is provably open at a known point (accepting a job, scheduling a step, committing a result, marking an outbox row published). After a crash the test also terminates the role's leftover database sessions, because PostgreSQL would otherwise let a statement held at the gate finish after the client died.
- **A TCP proxy** in front of the api or of one role's NATS connection drops responses (lost HTTP response) or everything (lost acknowledgement).
- **Container control** stops and starts the PostgreSQL or NATS container (`BOOELUO_ACC_ENGINE`, `BOOELUO_ACC_PG_CONTAINER`, `BOOELUO_ACC_NATS_CONTAINER`; those scenarios are skipped when unset).
- **Signals**: SIGKILL for crashes, SIGTERM for graceful shutdown with the exit code and duration checked.

The NATS container needs room for the two provisioned streams (256 MiB `max_bytes` each): JetStream refuses to create them with `insufficient storage resources available` when the file system holding the container storage has too little free space, and `migrate` then fails at the start of a scenario.

Assertions read durable state: rows in PostgreSQL (jobs, steps, attempts, events, outbox, embeddings), the JetStream stream and consumer state, and the API. The roles run with short but valid timings (10s lease, 3s drain deadline, 10s outbox claim TTL), so recovery happens in seconds; the one exception is the lost-ACK scenario, which waits for the consumer's fixed 60s AckWait.

| Scenario | Fault | Checked |
|---|---|---|
| `TestAccProcessesHappyPath` | none (after idling past the drain deadline) | fixture job and PPM upload succeed; SSE from `job.accepted` to `step.succeeded`; stored vectors equal the mock embedding of the bytes |
| `TestAccAPICrashBeforeCommit` | api SIGKILLed while its accepting transaction is open | the client gets no response; no job row; the replay is accepted (202) once and completes |
| `TestAccAPICrashAfterCommit` | response dropped by the proxy, api SIGKILLed after the commit | replay returns 200 with the committed job; one job |
| `TestAccCoordinatorCrashDuringScheduling` | coordinator SIGKILLed at the dispatch outbox insert | step still `pending`, no outbox row; after restart one outbox row, dispatch generation 1, job succeeds |
| `TestAccCoordinatorRestartRecoversDueWork` | coordinator and worker SIGKILLed during an attempt | nothing progresses while no coordinator runs (lease expired, step still `running`); the restarted coordinator reclaims, schedules the retry, and attempt 2 succeeds |
| `TestAccWorkerCrashAfterClaim` | worker SIGKILLed after the claim, before the result commit | `step.lease_expired`, attempt 2 succeeds, one `step.succeeded`, vector correct |
| `TestAccWorkerCrashAfterCommitBeforeAck` | result committed, ACK lost (proxy), worker SIGKILLed | the consumer had one unacknowledged delivery; it is redelivered and acknowledged without a new attempt; one result, one `step.running`, one `step.succeeded` |
| `TestAccOutboxCrashAfterPubAck` | outbox SIGKILLed after PubAck, before marking the row | stream holds the message; the row is still pending and claimed; after the claim TTL the restarted publisher republishes it (its counters: one publish, one broker-reported duplicate), the stream sequence stays 1 and the row is marked; one result |
| `TestAccNATSOutage` | NATS container stopped, job submitted, NATS started | 202 and status reads during the outage; outbox attempts and error recorded; `/health/ready` of outbox and worker is 503 with `failing: [nats, jetstream]`, api and coordinator 200; all still live; no role exits; the job completes after the restart and every role is ready again |
| `TestAccSystemHealth` | NATS container stopped and started; coordinator SIGKILLed and restarted; worker SIGTERMed | `GET /v1/system/health` (admin; a client token gets 403): all four roles ready; during the outage the outbox and worker instances are not ready with exactly `nats` and `jetstream` failing while api and coordinator stay ready; all ready again after the restart; the killed coordinator turns stale (role failing) and the restarted one makes the role ok with the stale row still listed; the stopped worker is `stopped`, not stale |
| `TestAccPostgresOutageDuringCommit` | PostgreSQL container stopped while the worker commits | every role's `/health/ready` is 503 naming `postgres` and `schema` (plus `profile` for the worker); all still live; no role exits; the interrupted commit is not visible as success; the job completes once after the restart |
| `TestAccSSEReconnectDuringCommits` | SSE client reconnects after every event while the job runs | the streamed sequence equals the durable event log, no gap or repeat |
| `TestAccGracefulShutdownUnderLoad` | SIGTERM to the worker (two slots) while one attempt is held in its commit, six uploads published during its drain; then SIGTERM to the other roles | the free slot claims none of the jobs published during the drain; the worker exits 0 within its drain and store budget with only the in-flight attempt running; every role exits 0; all jobs survive a repeated `migrate` and restart and succeed with correct vectors |
| `TestAccStagingAndInputFaults` | staging quota exhausted; fixture content changed; fixture file removed | 507 `staging_quota_exceeded` with no job, asset or file; mismatching input fails permanently at attempt 1 without an embedding; a missing input is retried and fails after 3 attempts |

## Storage acceptance (P1)

The storage fault matrix ([tests/acceptance/STORAGE.md](../tests/acceptance/STORAGE.md), scenarios in `storage_faults_test.go` and `storage_metadata_test.go`, harness in `storage_harness_test.go`) runs the five P0 role binaries plus `worker-ingestion` and `worker-metadata`, built from the working tree, as real processes against a dedicated PostgreSQL and NATS container pair and a disposable **real Moebooru** (the pinned image, Compose project `<project>` on its own `postgres-booru`). worker-metadata runs only in the scenarios that use `p1-storage-v2` or a metadata refresh. Booru-side faults are injected by an in-test HTTP fault proxy that both workers use as `booru.endpoint` (drop, hold, refuse, 503, not found, rewritten `md5`); process, PostgreSQL, NATS and Moebooru failures are real (`SIGKILL`, `SIGSTOP`, container stop). The staging-filesystem-full scenario mounts a 192 KiB tmpfs inside an unprivileged user+mount namespace (needs `unshare`/`nsenter` and unprivileged user namespaces; it skips otherwise).

```bash
make booru-image BOOELUO_MOEBOORU_IMAGE_TAG=<tag>                    # once; the runner never builds it
BOOELUO_ACC_PROJECT=booeluo-acc-storage BOOELUO_ACC_MOEBOORU_IMAGE_TAG=<tag> make test-storage-acceptance
BOOELUO_ACC_PROJECT=booeluo-acc-storage make test-storage-acceptance RUN='^TestAccStorageCancelRace$'
# step by step against one Moebooru:
BOOELUO_ACC_PROJECT=booeluo-acc-storage tests/acceptance/storage.sh up
BOOELUO_ACC_PROJECT=booeluo-acc-storage tests/acceptance/storage.sh test '^TestAccStorageV2HappyPath$'
BOOELUO_ACC_PROJECT=booeluo-acc-storage tests/acceptance/storage.sh down
```

`BOOELUO_ACC_MOEBOORU_IMAGE_TAG` defaults to the tag of `deploy/moebooru/booru.mk` (`fc5b4e28-b2-wb2`). Ports (all on 127.0.0.1, overridable): `BOOELUO_ACC_PG_PORT` 55460, `BOOELUO_ACC_NATS_PORT` 54250, `BOOELUO_ACC_BOORU_PORT` 18310, `BOOELUO_ACC_BOORU_PG_PORT` 55461, `BOOELUO_ACC_BOORU_PROXY_PORT` 18311. Test-only secrets live in `BOOELUO_ACC_STATE_DIR` (default `${TMPDIR:-/tmp}/booeluo-acc/<project>-storage`); `deploy/secrets/` is never read. `BOOELUO_ACC_RACE=1` builds race-instrumented binaries, `BOOELUO_ACC_KEEP=1` leaves everything up, `BOOELUO_ACC_TIMEOUT` sets the `go test` timeout (default 90m). A full run takes about 15 minutes (retention is at least 1m, AckWait 60s, `stale_dispatch_after` 30s). The scenario list and what each asserts is in [STORAGE.md](../tests/acceptance/STORAGE.md#scenario-map); the status per scenario is in [acceptance.md](acceptance.md#p1-storage-fault-matrix).

## Topology matrix

`make acceptance-topology` ([tests/topology/topology.sh](../tests/topology/topology.sh)) runs each `POSTGRES_INSTANCES` × `NATS_INSTANCES` case (`0:0 0:1 1:0 1:1 2:0 2:1`) in its own disposable Compose project with normal Compose networking: render, external PostgreSQL/NATS containers for count 0 (Processing roles provisioned there with `make processing-db-provision`), `make bootstrap`, `make compose-up` (`up --wait` on engine health checks), `/app -healthcheck` in every role, no fallback to a bundled server, a P0 fixture job, bootstrap repetition and refusal of a count change, and in `TOPO_STORAGE_CASES` (default `2:1 0:0`) a storage smoke (`p1-storage-v1`) and a metadata smoke (`make metadata-up`, `p1-storage-v2`); for `0:0` against a separately deployed Moebooru.

```bash
make booru-image BOOELUO_MOEBOORU_IMAGE_TAG=<tag>
TOPO_PREFIX=booeluo-topo TOPO_MOEBOORU_IMAGE_TAG=<tag> make acceptance-topology
TOPO_PREFIX=booeluo-topo TOPO_CASES='0:0 2:1' make acceptance-topology
```

`TOPO_PREFIX` must match `^booeluo-(acc-)?<name>` and is required by the make target. Further knobs (header of the script): `TOPO_PORT_BASE` (default 56500; case *i* uses base+10·*i* .. +4, the separate Moebooru base+90..), `TOPO_IMAGE_TAG` (default `0.1.0-p0-topo`, built by `compose-up`), `TOPO_STATE_DIR` (default `${TMPDIR:-/tmp}/booeluo-topo`), `TOPO_KEEP=1`. Every case ends with `down -v` of its projects.

## TLS and authentication failure paths

`make acceptance-tlsauth` ([tests/topology/tlsauth.sh](../tests/topology/tlsauth.sh)) runs the real `migrate -provision-nats` and `outbox` binaries on the host against four disposable containers (PostgreSQL TLS-only, PostgreSQL without TLS, NATS with TLS and password, NATS without TLS) with certificates, keys and passwords generated per run by `openssl`. Cases: `control`, `pg-wrong-password`, `pg-untrusted-ca`, `pg-wrong-host`, `pg-tls-to-plain`, `pg-disable-with-ca`, `pg-plain-to-tls`, `nats-wrong-password`, `nats-untrusted-ca`, `nats-tls-to-plain`, `nats-tls-on-plain-url`. A failing case must exit non-zero (not time out), never be ready, log the expected error and print none of the passwords.

```bash
TLSAUTH_PREFIX=booeluo-tlsauth make acceptance-tlsauth
TLSAUTH_PREFIX=booeluo-tlsauth make acceptance-tlsauth CASES='pg-untrusted-ca nats-wrong-password'
```

`TLSAUTH_PORT_BASE` (default 56600; +0..+4), `TLSAUTH_STATE_DIR` (default `${TMPDIR:-/tmp}/booeluo-tlsauth`, removed afterwards unless `TLSAUTH_KEEP_STATE=1`), `TLSAUTH_TIMEOUT` (default 90s). Booru authentication and TLS failures need a Moebooru and are storage scenarios (`TestAccStorageBooruAuthAndTLSFailure`).

## Backup and restore drill

[tests/backup/drill.sh](../tests/backup/drill.sh) builds a disposable source stack (Processing, Moebooru, worker-ingestion, worker-metadata), stores content through the API (`p1-storage-v1` and `v2`, a second metadata version after a Booru tag edit and a refresh, plus transformed, unresolved and pending uploads), takes a quiesced backup and a separate secrets bundle, restores into a second new project, verifies it (`make restore-verify` and the drill's own comparison of tables, metadata versions, digests, storage, job and event state, posts and files) and stores and refreshes on the restored stack.

```bash
make booru-image BOOELUO_MOEBOORU_IMAGE_TAG=<tag>
DRILL_PREFIX=booeluo-drill DRILL_DIR=/tmp/booeluo-drill DRILL_PORT_BASE=58000 DRILL_IMAGE_TAG=<tag> \
  tests/backup/drill.sh all                       # or: up | content | backup | restore | verify | post | down
DRILL_POSTGRES_INSTANCES=1 ... tests/backup/drill.sh all   # Moebooru database on the shared server (default 2)
```

All four `DRILL_*` variables are required (no default can reach a real installation); `DRILL_PREFIX` must start with `booeluo-`, `DRILL_DIR` must be absolute and outside the repository, and the drill uses 20 consecutive ports from `DRILL_PORT_BASE`. `DRILL_POISON_LOCAL_CONFIG=1` proves that a restore ignores a local `.env` and `deploy/compose.override.yaml`. `down` removes both projects and the drill directory. The P0 → P1 upgrade ([operations.md](operations.md#upgrading-from-p0)) has no script: it was exercised by hand on a disposable P0 install.

## Isolation rules

- Use disposable services only. Never point the tests at a database or broker that holds real data.
- The acceptance runners refuse project names that do not start with `booeluo-acc-` (`faults.sh`, `stack.sh`, `storage.sh`) or `booeluo-` (`topology.sh`, `tlsauth.sh`: `booeluo-[acc-]<name>`; `drill.sh`, `adopt.sh`: `booeluo-<name>`), never accept the default project `booeluo`, use their own containers, secrets and image tag, and remove only what they created.
- Each PostgreSQL test creates and drops its own schema, so PostgreSQL tests run in parallel and can share one database.
- The NATS tests, the end-to-end test, the fault scenarios and the storage scenarios delete and recreate the `IMAGEGRAPH_*` streams. The NATS tests run serially within their package, `make test-integration` clears `BOOELUO_TEST_E2E` so the end-to-end test never shares the broker with them, and `make test-acceptance` and `make test-storage-acceptance` start their own NATS container. Do not run `faults.sh` and `storage.sh` with the same project name or ports at the same time.

## What is covered

**Migrations and the PostgreSQL store** (`internal/infrastructure/postgres`, `cmd/migrate`): configurable schema (two schemas in one database migrated independently with `-create-schema`, data invisible across them, embeddings from a non-public schema, a missing schema failing `migrate` with exit status 1 without falling back to `public`, `schema_missing` and `schema_not_ready` from Verify, readiness and the health check), clean migration, no-op re-run, checksum tampering, unknown versions, concurrent runs, lock timeout, step identity immutability, the `0003` upgrade from `0002`; transaction rollback, request idempotency, uniqueness, competing claims, expired and fenced attempts, revision and cancel guards on results, effective-result uniqueness, vector validation, gapless event cursors under concurrent appends; outbox claims with expiry and fencing, backoff in database time, dead rows, release, concurrent publishers never claiming the same row; job retry semantics and refusals; staged-asset creation (replay and conflict roll back the new asset; eight concurrent same-key calls create one job and one asset), release conditions and release racing job creation.

**Coordinator** (`internal/modules/coordinator` and the scheduler store): repeated ticks without duplicate work or outbox rows, atomic rollback of a failed scheduling transaction, dependency settlement, restart with due retries, expired lease reclaim, stale and dead dispatch redispatch with the old generation fenced, exhausted budgets failing with `redispatch_exhausted`, lagging outbox reporting, two concurrent coordinators, supersede at queue, claim, redispatch and in the worker, restart resuming from the database.

**Embedding worker** (`internal/modules/embedding`, real runtime, handler, mock embedder and input adapter against PostgreSQL with in-memory deliveries): success with the deterministic vector; duplicate delivery, both sequential and while another attempt owns the lease; a stalled attempt whose lease expired, reclaimed and fenced at commit, with the stale generation acknowledged; cancel during the run and at commit; revision invalidated mid-run; superseded at claim; transient failures (retry_wait, acknowledged once) and permanent failures; hash mismatch (no embedding); malformed messages; database unavailable at commit (not acknowledged, recovered by reclaim).

**NATS JetStream** (`internal/infrastructure/natsjs`): provisioning (idempotent, verify-only, stream and consumer drift refused without modification); a queued step's outbox row published and consumed as a valid envelope with `Nats-Msg-Id`; republish after PubAck deduplicated; an unavailable broker (row stays pending with recorded attempt and backoff, then dead after max attempts); poison rows; the worker over JetStream (fixture → coordinator → outbox → worker with the vector stored and the message acknowledged, a duplicate publication acknowledged without a second result, a poison message terminated and not redelivered, shutdown drain finishing the in-flight attempt or recording `worker_shutdown` past the drain deadline).

**HTTP API** (`internal/modules/api` against PostgreSQL): no 202 when the accepting transaction fails before commit (injected trigger) and success on replay after the fault; replay after a lost response; idempotency conflicts; concurrent same-key requests creating one job; authentication and per-principal visibility; cancel and explicit retry; SSE resume across repeated disconnects while events are committed concurrently (no skipped or duplicated event), reset on a cursor ahead, `end` on a terminal job; readiness failing before migration and passing after; `GET /v1/system/health` with real heartbeat writers of all four roles (ready, a failing check, stale, stopped) and `GET /v1/workers` attributing a claimed step to its worker's heartbeat. A unit test checks that `api/openapi.yaml` covers exactly the registered routes.

**Staged uploads and cleanup** (`internal/modules/api`, `internal/modules/cleanup`, `internal/infrastructure/staging`, with a real staging directory): an accepted upload with file, asset and job; replay and conflict without a second file; every rejection (size, format, mismatch, pixels, truncated header, quota) leaving no file or row; failures after the file was finalized (database error before COMMIT removes the file; an unknown COMMIT outcome keeps it, a replay returns the committed job, and cleanup removes an uncommitted orphan after the grace period); concurrent same-key uploads (one job, one file); cleanup of orphans and stale temporary files only after the grace period, release after retention with a later retry refused, referenced and retained inputs kept, foreign entries and symlink targets never touched.

**End to end** (`make test-e2e`): POST → succeeded snapshot with the result available, the SSE stream from `job.accepted` to `end`, replay and result reuse; and a staged PNG upload, submitted after the roles idled past the worker drain deadline, read by the worker from the then read-only staging directory, whose stored vector equals the mock embedding of the uploaded bytes.

**Configuration**: bounds, cross-role rules and the relationship between worker settings and the provisioned JetStream consumer are unit-tested in `internal/core/config`; the outbox retry bounds are tested against the jobs stream's duplicate window. The ingestion section (`config_ingestion_test.go`): defaults (the embedding worker's runtime defaults except `handler_timeout` 6m and `retry_backoff_base` 30s; `visibility_window` 30s, `max_sends` 3), every `BOOELUO_INGESTION_*` variable and its parse errors, every bound reported as `ingestion.*` (never as the embedding `worker.*` section), the required staging root, the shutdown and pool rules (also through `ingestion.postgres.max_conns`), `booru.enabled` required, `ingestion.postgres` from YAML and `BOOELUO_INGESTION_POSTGRES_*` with its provenance and ignored by every other role, the cross-role rule `ingestion.worker.max_input_bytes >= api.uploads.max_bytes` for the api and worker-ingestion, and the committed Compose configurations loading for every role (worker-ingestion with the service API key, the others without it), with the service account and instance identity matching the Moebooru configuration. The metadata section (`config_metadata_test.go`) likewise: defaults (the embedding worker's runtime defaults except `retry_backoff_base` 30s, no input settings), every `BOOELUO_METADATA_*` variable and its parse errors, every bound reported as `metadata.*`, the shutdown and pool rules (also through `metadata.postgres.max_conns`), `metadata.worker.handler_timeout` > `booru.http.request_timeout` + 2 × `metadata.worker.store_timeout` (the role's startup rule), `booru.enabled` required, the unused input settings ignored, `metadata.postgres` resolved only for worker-metadata, no Booru database settings reaching the role, and the committed Compose configurations loading for worker-metadata only with the service API key.

**Acceptance** (`tests/acceptance`): see [Acceptance tests](#acceptance-tests) and [acceptance.md](acceptance.md).

**Storage ingestion**: the handler and its outcome classes against a mock Booru, the persistence of upload operations, post bindings and retention-aware staging release, and the API's plan selection, storage status and reconcile endpoint are tested next to their code (`internal/modules/ingestion`, `internal/infrastructure/postgres`, `internal/modules/api`, `internal/modules/cleanup`); the real-service scenarios (PNG byte-identical, transformed JPEG, duplicates across principals, lost response, crash before commit, PostgreSQL and Moebooru outages, stale lease, cancel during upload, unresolved and reconcile, restart, P0 regression) are scenarios of the P1 storage fault matrix ([Storage acceptance (P1)](#storage-acceptance-p1), status in [acceptance.md](acceptance.md#p1-storage-fault-matrix)). The ingestion handler tests also cover the reconcile wait carrying a minimum retry delay (`TestReconcileWaitCarriesRetryAfter`, `TestReconcileWaitsDoNotExhaustAttempts`), and the worker runtime combines it with the backoff (`TestRetryDelayCombinesBackoffAndMinimum`).

**Source metadata**: the snapshot digest and states (`internal/core/metadata`), the adapter's tag-type read against the deterministic mock (`internal/infrastructure/moebooru`), the handler and its outcomes (`internal/modules/metadata`), fenced persistence of snapshots and per-revision availability (`internal/infrastructure/postgres`) and the API's `metadata` object, refresh endpoint and per-principal withholding (`internal/modules/api`) are tested next to their code; the real-service scenarios (acquisition after ingestion with all AI workers absent, empty-tag posts, tag/rating/source changes, source-only edits without a change-sequence increment, repeated identical snapshots, several assets on one post, content conflict, duplicate deliveries, stale attempts, PostgreSQL and Moebooru outages, worker restart, authorization isolation, storage staying `stored` when metadata fails) were exercised by manual runs during development; the ones automated in the P1 storage fault matrix are `TestAccStorageV2HappyPath`, `TestAccStorageMetadataFailureKeepsStorage` and `TestAccStorageBooruAuthAndTLSFailure` (see [acceptance.md](acceptance.md#p1-storage-fault-matrix)). Stale-observation ordering by database read start time is covered by `TestStaleObservationSuperseded`, `TestFetchedAtFromTargetReadAt`, `TestConcurrentReadsOrderedByReadAt` and `TestIntegrationMetadataSupersededObservations`. Which scenarios have actually been run is recorded in acceptance.md, not here.

**Fixes from the P1 security review** ([security.md](security.md#recent-fixes)): never-sent storage uploads discarded after the retention (`TestIntegrationStorageDiscardNeverSent`, `TestIntegrationStorageDiscardKeepsSent`, `TestIntegrationStorageDiscardRacesRetry`, `TestJobStorageViewDiscarded`, `TestStagedUploadReleaseRules`), the per-principal staging quota (`TestUploadPrincipalQuota`, `TestUploadPrincipalQuotaRefusedAtCommit`, `TestReserveForPrincipal`, `TestIntegrationCreateStagedPrincipalQuota`), the metadata refresh cooldown (`TestRefreshMetadataCooldown`, `TestIntegrationMetadataRefreshCooldown`) and the `actor` field withheld from non-admin event streams (`TestStorageEventsHideActor`).

Not covered yet: network partitions between hosts, the role containers with TLS (`deploy/compose.tls.yaml` is only rendered), mTLS against real servers, Docker as the engine (every container run used Podman), and multi-host or high-availability operation (out of scope). External PostgreSQL and NATS are exercised by the topology matrix (cases with count 0).

## Automatic writeback acceptance

Use the tests and disposable fixture matrix in [Automatic tag writeback](writeback.md#verification).
Run the PostgreSQL-backed tests as well as the live guard v2 tests; fake
Booru tests alone cannot establish safe concurrent native edits. Verify
migration 0027 on a database already at 0026 and preserve old approvals,
origins and suppressions as audit records, without activating old requests.

## Rootless Podman CI and deployment matrix

The project exclusively targets Rootless Podman (Docker Daemon and rootful execution are unsupported). GitHub Actions (`.github/workflows/deployment-validation.yml`) runs:

1. **Fast Gate** (push/PR to `dev` and `integration/*`): `go build ./cmd/...`, `go test -count=1 ./...`, targeted `-race` tests (config, securityclient, coreclient, peertls, execution, api, coordinator, outbox, ratelimit, runtime), and Python unit tests (`tests/deployment/test_render_quadlets.py`, `tests/deployment/compose-native.py`, `scripts/test_ai_efficiency_report.py`, `tests/deployment/quadlet-lifecycle.sh`).
2. **Rootless Podman Quadlet Validation** (`tests/deployment/validate-quadlets.sh`): distinguishes static Quadlet + systemd user-unit generation checks from live Rootless Podman PG18 (`uid=999`, `/var/lib/postgresql`, read-only, `CapDrop=ALL`) and NATS 2.15.3 (`uid=65532`, read-only, `CapDrop=ALL`, `verify_and_map` + AES `NATS_JETSTREAM_KEY`) runtime verification. PostgreSQL runs with the command of its generated unit; `provision` and a role login succeed over `verify-full`, plaintext and an untrusted CA are refused, and a renewed certificate is served after `SIGHUP`.
3. **Live Rootless Podman Integration** (`tests/deployment/live-mtls-integration.sh`): disposable PG18 (`verify-full` passwordless cert auth, migrations through `0048`, untrusted client cert rejection), NATS 2.15.3 (`verify_and_map`, AES JetStream encryption/provisioning, per-role ACL enforcement, unauthorized JetStream admin rejection, untrusted client cert rejection), and the existing Go PostgreSQL and NATS integration suites (verified non-skipping).
4. **Legacy Compose Compatibility**: Rootless Podman with `COMPOSE_PROVIDER=docker-compose` (using the Docker Compose CLI plugin against Rootless `podman.socket` without Docker Daemon) and `COMPOSE_PROVIDER=podman-compose` (`1.6.0`), running `make test-deployment` and `make test-deployment-live`. Full-stack `make test-deployment-stack` scenarios run on manual `workflow_dispatch` and weekly `schedule`.

Run `make test-deployment-unit` first on a Linux host with Bash, GNU tools, make, jq, Python 3, PyYAML and python-dotenv; no container engine or Go is needed. The secret, core startup, AI recovery and lifecycle tests use disposable files and fake engines. This verifies orchestration and refusal paths, not the actual Compose provider or real service startup.

Run `make test-deployment CONTAINER_ENGINE=podman COMPOSE_PROVIDER=docker-compose` and `make test-deployment CONTAINER_ENGINE=podman COMPOSE_PROVIDER=podman-compose`. For live bootstrap and recovery verification in a disposable project, run `BOOELUO_BOOTSTRAP_LIVE_PROJECT=booeluo-deploy-test-<unique> make test-deployment-live CONTAINER_ENGINE=podman`. The test uses real PostgreSQL 18 and NATS 2.15.3 (with add-only `nats_jetstream_key` and per-role mTLS PKI from `deploy/nats-pki.sh`), verifies ordinary reruns, count-change refusal and explicit recovery, and tears down only its test projects. Hosted Ubuntu runners are not evidence of SELinux Enforcing acceptance. See [Operations](operations.md#selinux).

The full library lifecycle gate runs the documented `make install CHECK=1` / `make install INSTALL_CONFIRM=1` sequence (apply includes `verify` and records completion):

```bash
DEPLOY_LIVE_AI_SCENARIO=managed make test-deployment-stack CONTAINER_ENGINE=podman COMPOSE_PROVIDER=docker-compose
DEPLOY_LIVE_AI_SCENARIO=managed make test-deployment-stack CONTAINER_ENGINE=podman COMPOSE_PROVIDER=podman-compose
```

The legacy full-stack matrix exercises Rootless Podman with Docker Compose CLI and native `podman-compose` (pinned to 1.6.0), default Managed startup with no provider source on one and two PostgreSQL servers, and storage-only installation followed by explicit first enable. It checks static `INIT_KEY=1` planning, database-checked first enable, missing-key refusal and key preservation. Host lifecycle tests exercise the installation journal, interrupted startup, read-only resume planning, missing-volume refusal and verified completion. Fake-engine runtime tests cover auto source detection, explicit skip/require, existing-release preservation, missing/dangling source, rejected import preflight and CHECK without database or import side effects. The live empty-Registry matrix does not prove a real provider-file import. These jobs are acceptance gates, not a claim they have passed.

It needs the selected Compose provider, Buildx for Docker, jq, curl, Python 3, OpenSSL (and PyYAML/python-dotenv for the native adapter), free loopback ports 18580/55480/55481/54480 (override with `DEPLOY_LIVE_API_PORT`, `DEPLOY_LIVE_PG_PORT`, `DEPLOY_LIVE_BOORU_PG_PORT`, `DEPLOY_LIVE_NATS_PORT`) and enough RAM/disk for builds, Moebooru and ClamAV. It uses a randomly named disposable project, separate image tags, an isolated copy of the distributed dotenv template, private secrets and a test-only config with writeback disabled. The default local test is storage-only; the Managed scenarios leave the Registry empty and make no provider calls. It checks install, real scanner/Booru/metadata readiness, a unique generated PNG through `p1-storage-v2`, stored bytes and metadata, original read-back, reinstall refusal, stop/start and durable job/original/credential preservation. Its cleanup is scoped to that test project; `DEPLOY_LIVE_KEEP=1` keeps the test stack for inspection. The production lifecycle never removes volumes. No real provider call is made. The workflow also triggers on role/build source changes, not just deployment files.

For Fedora Docker with SELinux Enforcing, use a fresh dedicated checkout
(not an operator's library) and run the same full-stack acceptance with its
explicit SELinux gate:

~~~bash
getenforce
DEPLOY_LIVE_REQUIRE_SELINUX=1 BOOELUO_SELINUX_SUDO=1 make test-deployment-stack CONTAINER_ENGINE=docker
~~~

The gate refuses non-Enforcing hosts, Docker without SELinux integration and
a previously prepared NATS configuration. It verifies the managed labels
after the normal install, without disabling enforcement or bypassing scanning.
Omit the sudo opt-in if the current user is allowed to label the files.
A real Fedora run is required; the hosted Ubuntu CI and simulated tests
are not substitutes.

Record actual results in [Acceptance](acceptance.md). A new test definition is not a passing test. Successful full Podman storage acceptance still requires actual passing CI/host results. Enforcing SELinux, external topology, scanner rejection/failed-upload recovery, legacy YAML import and real/mock AI inference, writeback and verified backup/restore drills remain separate gates. Never point destructive fault tests at a live collection.

### Native adapter boundary

`tests/deployment/compose-native.py` exercises normalization, provider/project identity, optional dependencies, one-shot exit handling, readiness refusal and volume-preserving normal down without a daemon. The real-provider bootstrap render tests and full library acceptance are still required. The adapter is deliberately narrow: the documented local bundled model, single replicas, explicit Compose files, and the Make lifecycle verbs. Arbitrary Compose extensions and advanced scripts that invoke Compose directly are not implied by a passing local deployment matrix. Native backup/restore, SELinux Enforcing and real AI provider acceptance need dedicated live evidence.
