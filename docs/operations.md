# Operations

How to run the booeluo stack with Compose, what the one-shot `migrate` step does, and how to observe a running system. To install the stack for the first time, follow [installation.md](installation.md); this page is the reference behind it. Configuration keys are described in [configuration.md](configuration.md).

- [Daily operations step by step](#daily-operations-step-by-step)
- [Running with Compose](#running-with-compose)
- [Bootstrap](#bootstrap)
- [Processing database roles](#processing-database-roles)
- [Storage ingestion](#storage-ingestion)
- [Source metadata](#source-metadata)
- [AI services](#ai-services)
- [Rootless Podman](#rootless-podman)
- [Images](#images)
- [TLS in Compose](#tls-in-compose)
- [Local customization](#local-customization)
- [Database migrations](#database-migrations)
- [JetStream provisioning](#jetstream-provisioning)
- [Fixtures and provider profiles](#fixtures-and-provider-profiles)
- [Running a role outside Compose](#running-a-role-outside-compose)
- [Health and metrics](#health-and-metrics)
- [System health view](#system-health-view)
- [Monitoring (planned)](#monitoring-planned)
- [Acceptance test stack](#acceptance-test-stack)
- [Recovery](#recovery)
- [Backup and restore](#backup-and-restore)
- [Upgrading from P0](#upgrading-from-p0)
- [Known limits](#known-limits)

## Daily operations step by step

After finishing the [installation guide](installation.md), keep the same project, engine, local configuration and secret directory. For upload and job tracking commands, see [Getting Started](started.md). Ordinary users do not need the development acceptance commands later on this page.

### Start an existing library

```bash
# Use the engine selected in .env (or an explicit override).
make up
```

`make verify` is available whenever a separate live dependency probe is needed.

For a standard recorded library, `make up` starts core, Booru, ingestion and metadata before optional AI. If enabling Managed AI for the first time after a storage-only installation, use the [first-enable procedure](installation.md#existing-installation-first-enable-or-ai-configuration-changes) first. Advanced topologies can use the individual service targets.

The default API address is `http://127.0.0.1:8080`. For [HTTPS](#backend-http-tls-and-mtls), use the endpoint reported by `make tls-status`. An optional browser session may require signing in again after an API restart. Do not repeat bootstrap or database provisioning just to restart.

### Stop without losing images

```bash
make down
```

For a standard recorded library, `make down` stops and removes project containers and networks while keeping all data volumes and credentials. Advanced topologies can stop the individual services explicitly. Do not run a volume prune or use `down -v` unless you deliberately intend to erase the library.

### Apply a local setting change

See [Processing execution observation](processing-observability.md) for per-attempt phases, provider HTTP diagnostics, failure history and partial outcomes.

Back up local settings before editing them with `vi`. For Legacy provider-file/key changes or Managed deployment-policy changes, run `make ai-up` (includes validation). Managed Registry changes use its admin API/UI ([AI services](#ai-services)). For the API host port or TLS, [recreate the ingress](#apply-ingress-settings). For settings read from mounted YAML or TLS files, recreate the affected roles; simply editing a file does not reload it.

For an API-only change, use the same Compose overlays as the running stack:

```bash
ENGINE=$(make -s --no-print-directory container-engine) || exit 1
compose_files=(-f deploy/compose.yaml)
# If AI is enabled, add its overlay before the local override.
# compose_files+=(-f deploy/compose.ai.yaml)
if [ -f deploy/compose.override.yaml ]; then
  compose_files+=(-f deploy/compose.override.yaml)
fi
"$ENGINE" compose "${compose_files[@]}" up -d --no-deps --force-recreate --wait api
```

Use the same project and topology as the original installation. For database credentials, topology and storage changes, follow the relevant sections below. For browser hosting, see [UI development](ui-development.md).

## Running with Compose

The install sequence (`make application-secrets-init`, `make bootstrap`, `make compose-up`, checks, `make compose-down`) is in [installation.md](installation.md#4-installation). Start new local infrastructure with `make bootstrap` first. `make compose-up` requires the selected infrastructure credentials; it does not generate database or broker passwords, and it refuses an unrecorded stopped local PostgreSQL rather than starting a migration against an unprovisioned server. For existing volumes, restore the original secrets and review the bootstrap plan, then provision missing roles explicitly if needed (see [Processing database roles](#processing-database-roles)).

The deployment targets resolve `CONTAINER_ENGINE` (docker or podman) and `COMPOSE_PROVIDER` (auto, docker-compose or podman-compose) from the Make command line, then the shell, then the root `.env`. The legacy `deploy/.env` is not read; migrate existing settings without overwriting a root file. Make and the repository Compose adapter explicitly select the root file or `/dev/null` when absent; Compose-relative paths still use `deploy/`. Defaults are Podman and auto. Use `make -s container-engine` and `make compose-provider` to inspect the selection. Docker Compose v2.20.2+ works with Docker or Podman; native podman-compose 1.6.0+ is a local-Podman compatibility candidate through `deploy/compose-compat.sh` and its Python adapter. Native commands normalize the rendered provider model, handle optional inactive-profile dependencies explicitly, verify one-shot completion and use project/service labels for inspection and lifecycle operations. Direct raw Compose calls bypass that adaptation. Keep the engine and provider that own the deployment; installation journals guard the resolved provider. Do not use an arbitrary provider change as a repair for missing volumes. Advanced topologies, SELinux, and native backup/restore are separate acceptance gates.

### Complete library lifecycle

| Command | Scope / safety |
|---|---|
| `make install CHECK=1` / `make install INSTALL_CONFIRM=1` | Plan and apply fresh bundled installation; apply includes initialization, startup and verification; refuses existing libraries and custom/external topologies |
| `make install RESUME=1 CHECK=1` / `make install RESUME=1 INSTALL_CONFIRM=1` | Resume a journaled interrupted initial installation with matching settings; never adopt a library or recreate a missing data volume |
| `make doctor` | Optional advanced engine/model/topology diagnostic; not required before install |
| `make up` | Recorded installed library, checks existing volumes and credentials; core, Booru, ingestion, metadata, then optional AI; no automatic import |
| `make install` / `make ai-up` (default `IMPORT_AI=auto`) | For enabled Managed AI, select first import if the source is present; apply validates and publishes only if there is no active release |
| `IMPORT_AI=0` / `IMPORT_AI=1` | Skip import / require a valid source when a first release is pending; existing active release retained. `make up` defaults to 0 |
| `make ai-up INIT_KEY=1 CHECK=1` / `make ai-up INIT_KEY=1` | Explicit first enable on an installed compatible local library; apply verifies unused DB credential authority before creating a missing standard key; restore the original if already initialized |
| `make backup CHECK=1` / `make backup`; `make restore CHECK=1` / `make restore` | Existing backup/restore planners and guarded data protection operations; use the same reviewed arguments |
| `make redeploy` | Rebuild/restart compatible checked-out revision; preserve volumes and Registry |
| `make down` / `make restart` | Stop API/schedulers and workers before removing the project containers; volumes kept; restart causes downtime |
| `make status` / `make logs SERVICE=api LOG_TAIL=100` | All known profiles including stopped AI workers; logs may contain sensitive operational detail, redact before sharing |
| `make verify` | Required role readiness, Booru HTTP and ingestion/metadata feature probes; AI role readiness if configured; no test upload or provider request |
| `make sync CHECK=1` / `make sync SYNC_CONFIRM=1` | Review / synchronize pinned ClamAV and selected bundled PostgreSQL/pgvector and NATS images, rebuild Moebooru and Processing, stop old roles, then start and migrate the checked-out revision after backup/drain; no volume deletion, Git operation, credential rotation or implicit DB role provisioning |

Use the same engine, Compose project, state and secrets for every command. The standard installer can resume only its own recorded incomplete installation. Use `make install RESUME=1 CHECK=1` and `make install RESUME=1 INSTALL_CONFIRM=1` after correcting the reported failure. It checks the recorded bootstrap identity and required volumes/secrets before replaying runtime startup; no privileged provisioning is repeated after core startup has been attempted. If bootstrap was interrupted before writing topology, use the documented explicit bootstrap recovery. Missing volumes after an attempted data-bearing phase, an invalid journal, changed settings or an older unjournaled partial installation require investigation or granular recovery. Preserve both state files and credentials; do not edit the journal to bypass a refusal. The old granular commands are still supported for external or independently hosted components and recovery. If Compose cannot render, use the selected engine's project-filtered `ps -a` and logs to diagnose, rather than deleting resources. Keep `BOOTSTRAP_TRANSITION` and legacy settings out of ordinary lifecycle operations. A healthy core does not imply the scanner, Booru or paid AI providers work.

[deploy/compose.yaml](../deploy/compose.yaml) defines:

| Service | What it is |
|---|---|
| `postgres` | PostgreSQL 18 with pgvector 0.8.7 (profiles `bundled`, `bundled-postgres`), volume `postgres-data`, host port `127.0.0.1:${BOOELUO_POSTGRES_HOST_PORT:-5432}` |
| `postgres-booru` | second, independent PostgreSQL server reserved for Booru's native database (profile `bundled-postgres-booru`, only with `make bootstrap POSTGRES_INSTANCES=2`), volume `postgres-booru-data`, secret `booru_postgres_password`, host port `127.0.0.1:${BOOELUO_BOORU_POSTGRES_HOST_PORT:-5433}`; no Processing role connects to it |
| `nats` | NATS 2.15.3 with JetStream (profiles `bundled`, `bundled-nats`), volume `nats-data`, host port `127.0.0.1:${BOOELUO_NATS_HOST_PORT:-4222}`; monitoring is not published |
| `db-provision` | one-shot, profile `provision` only (never started by `up`): explicit privileged provisioning of the Processing database roles; run by `make processing-db-provision` / `make processing-db-check` and by `make bootstrap` on a new `postgres` volume |
| `migrate` | one-shot, as the migration role `booeluo_migrator`: migrations, profile seeding, fixture registration, JetStream provisioning; with the AI overlay also the AI state of the provider file (profiles, vector space, budget accounts) |
| `ingress` | Caddy, the single HTTP or HTTPS endpoint (default `127.0.0.1:8080`); waits for a healthy `api` |
| `api` | Private HTTP upstream at `api:8080` on the Compose network; no published host port |
| `coordinator` | scheduling role |
| `outbox` | outbox publisher |
| `worker-embedding` | embedding worker |
| `worker-ingestion` | storage ingestion worker, profile `ingestion` only (opt-in, `make ingestion-up`; [Storage ingestion](#storage-ingestion)) |
| `worker-metadata` | source metadata worker, profile `metadata` only (opt-in, `make metadata-up`; [Source metadata](#source-metadata)) |
| `worker-attributes` | attributes worker, profile `semantic` only: measures stored originals of the analysis plans and writes the derivative images the AI steps send ([AI services](#ai-services)) |
| `worker-vision` | vision worker, profile `semantic` only: the provider calls for vision, region detection and comparison; needs the AI overlay `deploy/compose.ai.yaml` and refuses to start without it |

The optional overlay [deploy/compose.ai.yaml](../deploy/compose.ai.yaml) adds the AI provider file, the provider key directory and the `BOOELUO_PROVIDERS_*` settings to `migrate`, `api`, `worker-vision` and `worker-embedding`. The Makefile adds it, and the profile `semantic`, when `BOOELUO_AI_ENABLED=true` ([AI services](#ai-services)).

- `make compose-up` runs `up -d --build --wait` with the profiles recorded by `make bootstrap` (see [Bootstrap](#bootstrap)) or, when nothing is recorded, `COMPOSE_PROFILES=bundled` (override with `COMPOSE_PROFILES=`, `bundled-postgres` or `bundled-nats`). Start order: `migrate` waits until the bundled `postgres` and `nats` are healthy; `api`, `coordinator`, `outbox` and `worker-embedding` wait until `migrate` exited 0 (`service_completed_successfully`) and until the bundled services they use are healthy. All dependencies on `postgres` and `nats` are `required: false`, so a disabled profile does not block anything. `--wait` accepts the exited one-shot `migrate` and returns once every long-running service reports healthy; a failed `migrate` or a role that never becomes healthy makes it fail.
- Every long-running role has a health check that runs the role binary itself, `/app -healthcheck`, because the scratch images contain no shell or HTTP client (see [Health and metrics](#health-and-metrics)). Interval 10s, timeout 8s, 3 retries, 60s start period.
- The Processing, Booru and storage startup targets bound readiness waits to 300 seconds by default (`DEPLOY_WAIT_TIMEOUT=600 make compose-up` changes the bound, not image build time). A failed wait is a startup failure, not a successful deployment.
- `make ingestion-check` and `make metadata-check` additionally require optional dependencies to be healthy. A running worker may report degraded scanner signatures or Booru connectivity; the feature check fails while the ordinary process readiness remains healthy. These checks do not upload anything or bypass the security gate.
- `make core-up` restores the core without AI; bootstrap, database provisioning and storage startup use the base Compose model and do not require provider files.
- PostgreSQL and NATS host ports stay on loopback. Only [Caddy with TLS](#backend-http-tls-and-mtls) may bind a specific private IPv4 address.
- `BOOELUO_FIXTURE_DIR` (default `testdata/fixtures`, a small generated synthetic image) is mounted read-only at `/var/lib/booeluo/fixtures` into `migrate`, which registers `BOOELUO_FIXTURE_REF` (default `images/gradient-4x4.ppm`), and into `worker-embedding`.
- The named volume `staging` is mounted at `/var/lib/booeluo/staging`, read-write in `api` and read-only in `worker-embedding` and `worker-ingestion`. Uploads are enabled in [deploy/config/booeluo.compose.yaml](../deploy/config/booeluo.compose.yaml).
- Role containers run as one replica each with a read-only root file system, no capabilities, `no-new-privileges`, as a non-root user (UID/GID 65532), with memory and PID limits and `restart: unless-stopped`. The bundled PostgreSQL and NATS containers also run with `no-new-privileges`, a PID limit and all capabilities dropped; PostgreSQL keeps only `CHOWN`, `DAC_OVERRIDE`, `SETUID` and `SETGID`, which its entrypoint needs to prepare the data directory before it drops to the `postgres` user (the server itself then has no effective capabilities), and NATS keeps none. Every stop grace period exceeds the configured `shutdown.timeout` (30s): 40s for the four roles, `migrate` and NATS, 60s for PostgreSQL. Configuration is mounted at `/etc/booeluo/config.yaml` (`BOOELUO_CONFIG_FILE` selects another host file) and passwords and tokens as Compose secrets under `/run/secrets/`.
- `make compose-down` stops and removes the containers with the same profiles (the recorded ones when present, so a second PostgreSQL server is not left running) and keeps the volumes. `podman compose --env-file .env -f deploy/compose.yaml down -v` deletes all data, including the database; use it only on purpose.
- Use `podman compose -p <name> -f deploy/compose.yaml ...` for an isolated project. Volume and network names are project-scoped, so a test project never touches the default project's data. The acceptance runner does this for you (see [Acceptance test stack](#acceptance-test-stack)).
- `make compose-config` validates the Compose file without profiles, with `bundled`, with a non-default schema, with the TLS overlay plus TLS variables, with the committed `.env.example` and `deploy/compose.override.example.yaml`, with the acceptance overlays, with the AI overlay plus the profile `semantic` (default and explicit provider paths), and then every bootstrap topology (`POSTGRES_INSTANCES` 0/1/2 × `NATS_INSTANCES` 0/1, through `deploy/bootstrap.sh render` with placeholder external hosts) (a local `deploy/compose.override.yaml` is included when present); it starts nothing.

To use external PostgreSQL or NATS instead of the bundled containers, see [configuration.md](configuration.md#external-services-and-compose-profiles).

## Bootstrap

A step-by-step walkthrough of the choices is in [installation.md](installation.md#bootstrap-choices); this section is the full reference. `make bootstrap` prepares the local infrastructure servers for the Compose stack: it validates how many local PostgreSQL and NATS servers you want, prints a redacted plan, creates missing secret files, starts only those servers, waits until they are healthy, provisions the Processing database roles when it has just initialized a new `postgres` volume (never on an existing one; see [Processing database roles](#processing-database-roles)) and records the topology. It does not run migrations or start the roles; `make compose-up` does that afterwards with the recorded profiles. The logic is in [deploy/bootstrap.sh](../deploy/bootstrap.sh).

```bash
make bootstrap-plan                          # show what would happen (changes nothing)
make bootstrap                               # default: 1 PostgreSQL, 1 NATS
make bootstrap POSTGRES_INSTANCES=2          # Processing and Booru PostgreSQL servers
make bootstrap POSTGRES_INSTANCES=0 NATS_INSTANCES=0   # external services only
make compose-up                              # migrate + roles, with the recorded profiles
```

### Counts

Counts are **local servers**, not databases, schemas, replicas or HA members.

| Count | Local servers | Compose profiles | Processing roles use | Booru (native DB, B2) uses |
|---|---|---|---|---|
| `POSTGRES_INSTANCES=0` | none | — | the configured external server (required) | an external server (configured when B2 enables Moebooru) |
| `POSTGRES_INSTANCES=1` (default) | `postgres` | `bundled-postgres` | `postgres:5432` | the same server, a separate database `moebooru` (B2), or an explicit external host |
| `POSTGRES_INSTANCES=2` | `postgres`, `postgres-booru` | `bundled-postgres`, `bundled-postgres-booru` | `postgres:5432` | `postgres-booru:5432`, database `moebooru` (B2) |
| `NATS_INSTANCES=0` | none | — | the configured external broker (required) | — |
| `NATS_INSTANCES=1` (default) | `nats` | `bundled-nats` | `nats://nats:4222` | — |

Only these values are accepted; anything else (`3`, `-1`, `one`, empty) is rejected before anything is read from the engine or created. `bundled` keeps meaning exactly `postgres` + `nats` and stays the default of `make compose-up` when nothing is recorded.

`postgres-booru` uses the same pinned image as `postgres`, its own volume `postgres-booru-data`, its own secret `booru_postgres_password` and its own loopback port `BOOELUO_BOORU_POSTGRES_HOST_PORT` (default 5433). Its image creates only the administrative superuser `booru_admin` with its maintenance database. Moebooru's own database `moebooru` and its non-superuser owner role are **not** created in B1: that provisioning is a separate, explicitly authorized step added with the Moebooru deployment (B2; the hook point is marked in `deploy/bootstrap.sh`), never an init script that only runs on an empty volume.

### Precedence

For each count, highest first: make command line > process environment > recorded state > default (1/1). The root `.env` is **not** read for counts: those specific topology variables are intentionally selected from the command line, shell, recorded state or defaults, not the deployment interpolation file. The plan shows the source of each count.

### Plan

`make bootstrap-plan` (and the first part of `make bootstrap`) prints: the counts and their source, the Compose project, the profiles, the state file, each local server with its loopback port and volume (existing or new), the effective PostgreSQL endpoint of every Processing role (baseline and `BOOELUO_<MODULE>_POSTGRES_HOST` overrides, with where each came from), the NATS URL of every role that uses it (credentials in URLs redacted), the Booru database endpoint, and the secret files by name (exists / will be created / missing external credential). Values are read from `compose config` of the selected profiles and from the mounted application config file (`BOOELUO_CONFIG_FILE`). Secret values are never printed.

Exit status: 0 ok, 2 invalid input, 3 refused (the plan then says `apply would be refused`).

### State and repeat safety

`make bootstrap` records the applied topology in `deploy/.bootstrap-state` (git-ignored, mode 0600; `BOOELUO_BOOTSTRAP_STATE` selects another file, relative to the repository root): project, counts, profiles, secrets directory and volume names. Rerunning with the same counts is idempotent: existing secrets are kept (never rotated or overwritten), `up --wait` leaves running servers and their volumes as they are, and the state file is not rewritten.

`make bootstrap` refuses, and changes nothing, when:

- the counts differ from the recorded state, or — with no state recorded — from what the project's existing volumes imply (`<project>_postgres-data`, `<project>_postgres-booru-data`, `<project>_nats-data`; volumes of other projects are never considered);
- a recorded server's volume has disappeared (starting it would create an empty database under existing clients);
- the state file belongs to another Compose project or another secrets directory;
- `POSTGRES_INSTANCES=0` but a Processing role's effective host is still a bundled service name (`postgres`, `postgres-booru`) or not configured; `NATS_INSTANCES=0` but a NATS URL still names `nats` or is missing;
- `POSTGRES_INSTANCES>=1` but the Processing baseline host is not the local `postgres` (use 0 for an external Processing database), or `NATS_INSTANCES=1` but the NATS URL points elsewhere; a module host override that differs only gets a warning (it must be an alias of the same logical database);
- a Processing role would connect to `postgres-booru`, or the Booru host (`BOOELUO_BOORU_POSTGRES_HOST` / `booru.postgres.host`) contradicts the count (an external Booru host with `POSTGRES_INSTANCES=2` would leave the local Booru server unused; `postgres-booru` without `POSTGRES_INSTANCES=2`);
- two services would publish the same host address and port, or a binding is outside loopback (except for TLS ingress on a specific private IPv4 address).

A deliberate topology change needs `BOOTSTRAP_TRANSITION=1` after you have made your own transition and backup plan. It only records the new topology and starts newly selected servers: no data is migrated, no volume is deleted, and servers that are no longer selected are not stopped (stop them with `make compose-down` **before** the change, while the old profiles are still recorded). Bootstrap never contacts external services, and an unreachable external server is never a reason to start a local replacement; `depends_on` with `required: false` does not start a service of a disabled profile.

### Secrets

For each selected local server, the secret file is created when missing with the same generator as `make secrets-init` (`postgres_password`, `nats_password`, and `booru_postgres_password` for `POSTGRES_INSTANCES=2`). With a local Processing server, the passwords of the migration and runtime roles (`postgres_migrator_password`, `postgres_app_password`) are created too, also next to an existing volume (a role that does not exist yet is created with them; an existing role is never given a new password, see [Processing database roles](#processing-database-roles)). For an external server bootstrap generates nothing and reports a missing file: put the external server's password there before `make compose-up` (`make compose-up` now refuses missing required credentials instead of generating them). Use `make application-secrets-init` for API tokens, the service key and the provider key directory. `make secrets-init` remains an explicit add-only generator of the complete base set; do not use it to replace lost live or external credentials. `BOOELUO_SECRETS_DIR` (absolute path; default `deploy/secrets`) moves the whole set; Compose, `make secrets-init` and `make bootstrap` all honor it. Export it in the shell rather than in `.env`, which `make` does not read for this variable.

### Compose targets with a recorded topology

When a state file exists, `make compose-up` first runs `make bootstrap-check` (the recorded topology is validated against the current environment exactly like a bootstrap rerun; e.g. an external-only topology whose roles still point at `postgres` is refused) and then uses the recorded profiles; `make compose-down` uses them too, so `postgres-booru` is stopped with the rest. An explicit `COMPOSE_PROFILES` still wins (with a warning when it differs). Without a state file `compose-up` retains its default profiles, but a stopped local PostgreSQL must be bootstrapped explicitly before the normal least-privilege startup.

### Per-module PostgreSQL variables

`BOOELUO_<MODULE>_POSTGRES_<FIELD>` (`HOST`, `PORT`, `DATABASE`, `USER`, `SCHEMA`, `SSLMODE`, `SSLROOTCERT`, `SSLCERT`, `SSLKEY`, their `_PEM` forms, `TLS_DIR`, `CNPG_SECRET_DIR`, `PASSWORD_FILE`, `MAX_CONNS`) is passed through only to the matching role: `API` → `api`, `COORDINATOR` → `coordinator`, `OUTBOX` → `outbox`, `EMBEDDING` → `worker-embedding`, `INGESTION` → `worker-ingestion`, `METADATA` → `worker-metadata`; `migrate` uses the top-level block only. `BOOELUO_BOORU_POSTGRES_*` and `BOOELUO_BOORU_MIGRATION_*` are never passed to a Processing role; only `worker-ingestion` and `worker-metadata` receive the Booru HTTP client variables (`BOOELUO_BOORU_ENDPOINT`, `..._AUTH_USERNAME`, ...). Nothing is set by default; see [configuration.md](configuration.md).

### Disposable test projects

Every input can be redirected, so a bootstrap can run beside a real stack without touching it: `COMPOSE_PROJECT_NAME` (volumes, networks and containers are project-scoped), the host ports `BOOELUO_POSTGRES_HOST_PORT`, `BOOELUO_BOORU_POSTGRES_HOST_PORT`, `BOOELUO_NATS_HOST_PORT`, `BOOELUO_SECRETS_DIR` and `BOOELUO_BOOTSTRAP_STATE`. For example:

```bash
export COMPOSE_PROJECT_NAME=booeluo-boot-test BOOELUO_SECRETS_DIR=/tmp/booeluo-boot-test/secrets \
  BOOELUO_BOOTSTRAP_STATE=/tmp/booeluo-boot-test/state \
  BOOELUO_POSTGRES_HOST_PORT=56432 BOOELUO_BOORU_POSTGRES_HOST_PORT=56433 BOOELUO_NATS_HOST_PORT=56422
make bootstrap POSTGRES_INSTANCES=2
make bootstrap                       # idempotent rerun
make bootstrap POSTGRES_INSTANCES=1  # refused: count change
COMPOSE_PROFILES=bundled-postgres,bundled-postgres-booru,bundled-nats \
  podman compose --env-file .env -f deploy/compose.yaml down -v   # removes only this project's volumes
rm -rf /tmp/booeluo-boot-test
```

The automated tests in [tests/bootstrap](../tests/bootstrap) do the same: `go test ./tests/bootstrap/` renders and plans all six topologies against the real `compose config` with a fake engine (nothing is started), and `BOOELUO_BOOTSTRAP_LIVE=1 go test -run TestBootstrapLive ./tests/bootstrap/` runs `make bootstrap` for real in projects `<BOOELUO_BOOTSTRAP_LIVE_PROJECT>-pg1`/`-pg2` (default `booeluo-b1boot`; the default project `booeluo` is refused) on loopback ports from `BOOELUO_BOOTSTRAP_LIVE_PORT_BASE` (default 56400), with state and secrets in `BOOELUO_BOOTSTRAP_LIVE_DIR`, and removes both projects with their volumes at the end.

### Cleanup

Use [Stop without losing images](#stop-without-losing-images) for ordinary shutdown. A fresh checkout does not remove previously built images, named volumes or shell exports. Before reinstalling, run `make bootstrap-plan` and `make booru-plan`, inspect the selected project and the engine's container and volume lists, and check whether any old host overrides are still exported:

```bash
ENGINE=$(make -s --no-print-directory container-engine) || exit 1
"$ENGINE" ps -a
"$ENGINE" volume ls
env | cut -d= -f1 | grep -E '^(BOOELUO_|BOORU_|COMPOSE_|POSTGRES_INSTANCES$|NATS_INSTANCES$)'
```

The last command prints variable names only. If switching back to bundled Moebooru storage, remove obsolete external settings from the shell and local configuration:

```bash
unset BOOELUO_BOORU_POSTGRES_HOST BOOELUO_BOORU_POSTGRES_PORT
unset BOOELUO_BOORU_CONFIG_FILE BOORU_DB_SERVER
unset BOORU_DB_ADMIN_USER BOORU_DB_ADMIN_SECRET
make bootstrap-plan
```

Do not unset settings that are still required. Review `.env` and mounted YAML too. Existing PostgreSQL data may require explicit role provisioning rather than replacement.

For an intentional destructive reinstall, first back up the collection and verify the exact project, engine, volume names and bootstrap state. Stop all roles with the original overlays and profiles. Remove only the selected project's explicitly identified data volumes, then remove its recorded bootstrap state after the corresponding volumes are gone. Never use a global volume prune. Keep the existing secret directory and provider keys unless credential rotation is deliberate. Re-run the plan before bootstrap. A changed image tag or obsolete migrate binary is not a reason to delete any data; `make ai-check` builds the current migrate image. See [Backup and restore](#backup-and-restore) before removing anything.

## Processing database roles

The Processing PostgreSQL uses three separate logins (implemented in [deploy/postgres/provision.sql](../deploy/postgres/provision.sql)):

| Login | Used by | Secret (host file / Compose secret) | Privileges |
|---|---|---|---|
| `booeluo_processing` (administrator; the image's bootstrap superuser) | the `postgres` server itself and the one-shot `db-provision` only | `postgres_password` | superuser; used for nothing else |
| `booeluo_migrator` (migration role) | `migrate` | `postgres_migrator_password` | `LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS`; `CONNECT` and `CREATE` on the database (`CREATE` only so that `migrate -create-schema` can create a new schema); `USAGE` and `CREATE` on `public` (or owner of a non-public `postgres.schema`); owns every Processing table, sequence, trigger function and `schema_migrations` |
| `booeluo_app` (runtime role) | `api`, `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion`, `worker-metadata` | `postgres_app_password` | the same attributes; `CONNECT`; `USAGE` on the schema and on `public`; `SELECT`, `INSERT`, `UPDATE`, `DELETE` on the tables, `USAGE`, `SELECT`, `UPDATE` on the sequences, `EXECUTE` on the routines; no `CREATE` anywhere, no `TRUNCATE`/`REFERENCES`/`TRIGGER`, owns nothing |

The runtime grants are also default privileges of the migration role (`ALTER DEFAULT PRIVILEGES FOR ROLE booeluo_migrator ... TO booeluo_app` for tables, sequences, routines and schemas), so objects created by later migrations, or a new schema created with `-create-schema`, are usable by the roles without a manual grant. The `vector` extension is created by provisioning (it needs the administrator); `0001_init`'s own `CREATE EXTENSION IF NOT EXISTS` is then a no-op. The Processing workload needs nothing else: row locks (`FOR UPDATE [SKIP LOCKED]`) are covered by `UPDATE`, the migration advisory lock needs no privilege, and nothing uses `TRUNCATE`, `LISTEN`/`NOTIFY`, temporary tables or `COPY`.

Inside every container `/run/secrets/postgres_password` is the password of that container's own login: the administrator's in `postgres`, the migration role's in `migrate`, the runtime role's in the four roles (Compose mounts the matching host file there). So the mounted configuration (`postgres.user: booeluo_app`, `postgres.password_file: /run/secrets/postgres_password`) is shared, `migrate` overrides the user (`BOOELUO_MIGRATE_POSTGRES_USER`, default `booeluo_migrator`), and no Processing role ever receives the administrator password or a Booru credential.

### Provisioning

```bash
make processing-db-provision                                   # create/enforce roles, grants, pgvector; verify; test both logins
make processing-db-provision ADOPT_OWNER=booeluo_processing    # also adopt an existing installation (below)
make processing-db-check                                       # read-only: verify the model and both logins
```

These targets come from the Make fragment [deploy/postgres/processing.mk](../deploy/postgres/processing.mk). They run the one-shot service `db-provision` (the pinned PostgreSQL image, `psql`, [deploy/postgres/provision.sh](../deploy/postgres/provision.sh)) against the server the roles use (`BOOELUO_POSTGRES_HOST/PORT/DATABASE/SCHEMA`, default the bundled `postgres`, which must already be running; `--no-deps` never starts a server). `make processing-db-provision` first creates missing `postgres_migrator_password` / `postgres_app_password` files (add-only).

- **Explicit and idempotent.** Everything runs in one transaction (all or nothing) under the migration advisory lock, so it never overlaps a `migrate` run. Rerunning changes nothing. It never drops, resets or deletes anything.
- **Passwords are never rotated.** A role is created with its secret file's password; an existing role keeps its password (its attributes are still enforced). Both logins are tested at the end; a mismatch (exit status 4) means the secret file is not the one the role was created with.
- **Existing objects are never taken over implicitly.** When Processing objects belong to another role, provisioning refuses (exit status 3, nothing changed) and names the owner; see [Adopting an existing installation](#adopting-an-existing-installation).
- **Verification.** Every expectation in the table above is checked and printed (`ok` / `FAILED`); `make processing-db-check` does only that.
- **`make bootstrap`** runs the same provisioning automatically only when its apply initialized a **new** `postgres` volume (nothing to adopt, administrator secret just created). On an existing volume it never provisions implicitly and prints the explicit command instead; for `POSTGRES_INSTANCES=0` it prints the external variant.
- **`make compose-up` preflight.** Topology validation, credential checks and the read-only Processing role check run in order, even with parallel Make. If recorded local PostgreSQL is stopped, the preflight starts only that database before checking the roles. If an unrecorded local PostgreSQL is stopped, the command refuses and asks for bootstrap. An engine inspection error or a failed role check prevents application startup. The database role check is skipped for external PostgreSQL, legacy mode or the explicit diagnostic switch `PROCESSING_DB_PREFLIGHT=0`; credential checks still apply.
- **External PostgreSQL.** Run `make processing-db-provision` with `BOOELUO_POSTGRES_HOST` (and `_PORT`, `_DATABASE`), `BOOELUO_POSTGRES_ADMIN_USER` and that server's administrator password in `postgres_password`, or run the script on a host with `psql` (`PROVISION_HOST=... PROVISION_ADMIN_PASSWORD_FILE=... deploy/postgres/provision.sh apply`; the variables are listed in its header), or have a DBA apply the equivalent of `provision.sql`. The administrator needs to create roles and the `vector` extension and to grant on the database (a superuser is simplest). Libpq TLS variables (`PGSSLMODE`, `PGSSLROOTCERT`, ...) apply.
- The role names follow the configuration: `BOOELUO_MIGRATE_POSTGRES_USER` (migration role) and `BOOELUO_POSTGRES_USER` (runtime role, default `booeluo_app` from the mounted config); they must differ from each other and from the administrator. Provisioning creates one runtime role: a per-module user override (`<module>.postgres.user`) needs the same grants applied by hand.

### Adopting an existing installation

An installation created before these roles existed (P0) has every object owned by the superuser `booeluo_processing`, and its roles log in with it. Updating such a checkout changes nothing in the database by itself; the new wiring cannot log in until the installation is adopted, and `make compose-up` refuses at its preflight (above). Choose one:

1. **Adopt (recommended).** Back up first (`make backup`, [Backup and restore](#backup-and-restore)); the whole P0 upgrade sequence, with rollback, is in [Upgrading from P0](#upgrading-from-p0). Then:

   ```bash
   make processing-db-provision ADOPT_OWNER=booeluo_processing   # creates the roles, moves ownership, grants
   make processing-db-check
   make compose-up                                               # migrate as booeluo_migrator, roles as booeluo_app
   ```

   Stop the four roles first (`podman compose --env-file .env -f deploy/compose.yaml stop api coordinator outbox worker-embedding`; `postgres` keeps running), as the tested procedure does: adoption takes the migration lock and short `ACCESS EXCLUSIVE` locks for the ownership changes. Adoption moves exactly the objects of the Processing schema owned by `ADOPT_OWNER` (tables with their indexes and identity sequences, standalone sequences, views, routines, types; extension members such as pgvector's are left alone) to `booeluo_migrator` with `ALTER ... OWNER TO`; nothing is copied, dropped or rewritten, and data stays as it is. It refuses when objects belong to any other role. `make compose-up` then recreates the roles with `booeluo_app`. `booeluo_processing` stays the administrator (it is the server's bootstrap superuser and cannot be removed).
2. **Legacy superuser mode (temporary).** `BOOELUO_LEGACY_SUPERUSER=1 make compose-up` (or `-f deploy/postgres/compose.legacy-superuser.yaml` on a direct compose command) keeps the old wiring: `migrate` and every role log in as `booeluo_processing` with `postgres_password`. Every `make` invocation then prints a warning, `make bootstrap-check`/`plan` report `LEGACY SUPERUSER MODE`, and there is **no** ownership isolation. Use it only until the adoption is done.

The adoption path is tested end to end by [tests/dbprivileges/adopt.sh](../tests/dbprivileges/adopt.sh) on a disposable project: P0 shape through the legacy wiring with real jobs, refused `make compose-up` and refused provisioning without `ADOPT_OWNER` (nothing changed), adoption, idempotent rerun and check, normal wiring with the earlier jobs intact, and the privilege tests against the live stack.

### Rotating database passwords

Not automated. For the migration or runtime role: generate a new value, set it in PostgreSQL as the administrator (`ALTER ROLE booeluo_app PASSWORD '...'`, e.g. through `psql` in the `postgres` container), replace the secret file, and recreate the containers that use it (`make compose-up`; roles read secrets at startup). For the administrator, change it in PostgreSQL first, then `postgres_password`. Provisioning never does this for you.

### Privilege tests

[tests/dbprivileges](../tests/dbprivileges) checks a provisioned, migrated database: the runtime role is no superuser, owns nothing and is denied `CREATE`/`ALTER`/`DROP`/`TRUNCATE`, triggers, schemas, extensions, roles, `SET ROLE`, `pg_authid`, `COPY ... PROGRAM` and `ALTER SYSTEM`, but can read and lock every table and verify the schema; the migration role owns every object, migrates and verifies, creates and migrates a new schema whose tables the runtime role can use at once through the default privileges, and is denied roles, databases and administration; in a live stack every long-running role is connected as the runtime role. The acceptance runner ([Acceptance test stack](#acceptance-test-stack)) provisions with `db-provision` and runs these tests after each end-to-end check.

## Storage ingestion

P1 B3. `worker-ingestion` stores storage-plan uploads (`POST /v1/uploads?plan=p1-storage-v1`) in Moebooru and verifies them; the algorithm, transformation and retention rules are in [booru.md](booru.md#storage-ingestion). It is opt-in: without the Compose profile `ingestion` the stack keeps the P0 behavior, and storage-plan jobs simply wait (the step is dispatched but nobody consumes it until the worker runs, then it is picked up; a step whose redispatch budget runs out ends `redispatch_exhausted` and can be retried).

Start it after the Processing stack and Moebooru; the commands are in [installation.md, section 4](installation.md#4-installation). `migrate` provisions its JetStream consumer (`worker-ingestion` on the `IMAGEGRAPH_JOBS` stream). `make ingestion-up` builds and starts `worker-ingestion` with the recorded profiles plus `booru,ingestion`; `make ingestion-down` stops and removes only that container.

`make ingestion-up` adds `deploy/compose.booru.yaml` (where the `moebooru` service lives) and refuses to start without `moebooru_service_api_key`. Moebooru is not a Compose dependency of the worker: with an external Booru set `BOOELUO_BOORU_ENDPOINT` (and `booru.tls.*` for https), and while the Booru is unreachable uploads are retried with backoff, never dropped.

What the container gets: one replica, the hardening and limits of `worker-embedding` (read-only root, no capabilities, 256 MiB, 256 pids), the staging volume **read-only**, the runtime login `booeluo_app` (`postgres_app_password`), `nats_password` and **only** the Booru secret `moebooru_service_api_key`. It never receives a Booru database or administrator secret or `BOOELUO_BOORU_POSTGRES_*`. Readiness: the loopback listener `127.0.0.1:9104` (`BOOELUO_INGESTION_HEALTH_ADDRESS`), probed by `/app -healthcheck`. Settings: the `ingestion:` and `booru:` sections of the mounted configuration, overridable with `BOOELUO_INGESTION_*`, `BOOELUO_INGESTION_POSTGRES_*` and the Booru client variables ([configuration.md](configuration.md#ingestion-worker-ingestion-role-only)).

Following a job: `GET /v1/jobs/<id>` shows the `storage` object (state — `pending` until the ingestion opens it, `failed` if the job ended before that —, post id, `upload_sha256`, `stored_sha256`, `booru_md5`, `transformed`, provenance, verification time, staging `retained`/`released`, unresolved reason) and the event stream reports `storage.uploading`, `storage.uncertain`, `storage.stored`, `storage.transformed`, `storage.unresolved` and `staging.released`.

### Reconciling uncertain or unresolved storage

A storage step whose outcome is unknown is never retried blindly: `POST /v1/jobs/<id>/retry` is refused while the storage is `uncertain` or `unresolved`. Before resolving one:

1. Read the job (`GET /v1/jobs/<id>`): the unresolved reason and evidence say whether sends were exhausted (`ingestion.max_sends`) or the evidence contradicted itself (md5 mismatch, deleted post, refused readback).
2. Fix the cause (Moebooru reachable, service account valid — `make booru-check`, the setup task's exit 3 —, post not deleted).
3. Re-run reconciliation explicitly with the **admin** token, acknowledging that a re-send may (in the worst case) create a second post for the same image:

```bash
ADMIN=$(cat deploy/secrets/api_admin_token)
curl -s -X POST http://127.0.0.1:8080/v1/jobs/$JOB/storage/reconcile \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"acknowledge_duplicate_risk": true}' | jq
```

The exact request and response are specified in [api/openapi.yaml](../api/openapi.yaml). The step is re-queued, looks the post up first, and only then may re-send within a fresh send budget; an upload whose post is already known (`verification_pending`) is only verified and bound. The action is recorded as a job event. A canceled job is never revived (`409 job_canceled`): its storage facts stay as recorded and its staged input stays retained. There is no API to dispose of such an input in B3; an operator who has checked Moebooru (the post, if one was created, stays there) removes the staged file and its record deliberately, by hand, as for other unreleased `staged_upload` inputs below. It is refused with `409 reconcile_not_applicable` when nothing can hide a created post (a `failed` or `pending` storage without any recorded send): retry such a job with `POST /v1/jobs/<id>/retry`. Nothing is ever deleted from Moebooru by booeluo; a duplicate post would have to be removed in Moebooru by hand.

**Deleted post: a dead end until you act.** Moebooru keeps a deleted post's md5, so uploading an image whose post was deleted in Moebooru is answered with that deleted post and the storage ends `unresolved` (`booru_post_deleted`); reconciling reaches the same deleted post again. booeluo never undeletes posts. Either restore (undelete) the post in Moebooru and then reconcile, or give up on that input (the job stays failed; remove its staged original deliberately, see below).

### Staging retention

Storage-plan originals stay in the staging volume until they are stored **and verified**, no job needs them and `api.uploads.cleanup.retention` (default 24h) has passed; transformed uploads (JPEGs whose metadata Moebooru stripped) are kept indefinitely unless `api.uploads.cleanup.release_transformed: true`. An upload that **never sent anything** to Moebooru (including one whose ingestion never opened its storage) is discarded after the same retention when all its jobs were canceled, but only after `api.uploads.cleanup.failed_unsent_retention` (default 168h) when one of them failed: a failure before any send usually means Moebooru credentials or endpoint were wrong, or no `worker-ingestion` ran until the attempts were exhausted, so fix the cause and retry (`POST /v1/jobs/<id>/retry`) within that window. A later retry answers `422 input_invalidated`. Uploads that sent anything (failed after a send, uncertain, unresolved) are never released automatically and have **no expiry**: they are retained until an operator removes them deliberately. Each non-admin principal is limited to its share of the staging quota (`api.uploads.max_bytes_per_principal`, `max_files_per_principal`). The staging volume and the staging quota therefore grow with such inputs and with transformed uploads: watch its free space, keep `api.uploads.quota_bytes` below it, resolve unresolved jobs, and remove inputs you have decided not to store. A full staging area refuses new uploads (507/503) instead of evicting anything. Back the staging volume up as long as it holds the only copy of unresolved uploads.

Inputs that pin a principal's staging share indefinitely, and what clears them (find them with `GET /v1/jobs/<id>`: `storage.state`, `storage.staging`):

- **Uncertain or unresolved** (a send was recorded, or the evidence contradicted itself): fix the cause, then reconcile with the admin token, `POST /v1/jobs/<id>/storage/reconcile` with `{"acknowledge_duplicate_risk": true}` ([above](#reconciling-uncertain-or-unresolved-storage)); once stored and verified the input is released after `cleanup.retention`. A plain retry answers `409 reconcile_required`.
- **Transformed** (stored and verified, Moebooru changed the bytes): kept while `api.uploads.cleanup.release_transformed` is `false`; set it to `true` (`BOOELUO_API_UPLOADS_CLEANUP_RELEASE_TRANSFORMED`) once your retention policy allows releasing the submitted originals, and the cleanup loop releases them after `cleanup.retention`.
- **Failed after a send** (Moebooru answered the upload with a definitive refusal, storage `failed`): no post can hide behind it, so reconcile answers `409 reconcile_not_applicable` (unless an operation already observed a post, which reconcile then verifies and binds); fix the cause and retry with `POST /v1/jobs/<id>/retry` (owner or admin, at most 10 retries per job), after which a stored and verified input is released as usual. If the upload is not wanted, remove the staged file and its record deliberately, by hand.
- **Canceled after a send**: reconcile and retry never revive a canceled job (`409 job_canceled`); after checking Moebooru for a post, remove the staged file and its record deliberately, by hand.

There is no API to delete a retained input.

## Source metadata

P1 B4. `worker-metadata` reads the original metadata of stored posts (tags, the tag types Moebooru reports, source, rating, status, dimensions, file size and format, MD5, upstream timestamps and change sequence) through the Booru API and records versioned snapshots; the model, states and rules are in [booru.md](booru.md#source-metadata). It runs the `metadata` step of two plans:

- `p1-storage-v2`: `ingestion` then `metadata` (the metadata step starts only after verified permanent storage). Select it per upload with `POST /v1/uploads?plan=p1-storage-v2`; it is the recommended storage plan. `p1-storage-v1` keeps its meaning (storage only; its jobs never gain a metadata step) and the default upload plan stays `p0-embedding-v1` (`api.uploads.default_plan`).
- `p1-metadata-refresh-v1`: one `metadata` step for an asset revision that is already stored, created only by the explicit, authorized refresh request (owner or admin) `POST /v1/jobs/{id}/metadata/refresh`. The request, its bounds and its responses are specified in [api/openapi.yaml](../api/openapi.yaml). Nothing refreshes automatically: there is no polling of the collection and no watchdog.

It is opt-in: without the Compose profile `metadata`, `p1-storage-v2` jobs store the image and then wait at the metadata step (storage stays `stored`; the step is picked up once the worker runs, or ends `redispatch_exhausted` and can be retried). AI workers are not needed for either plan.

Start it after the Processing stack and Moebooru, usually together with the ingestion worker ([installation.md](installation.md#4-installation)). `make metadata-up` builds and starts `worker-metadata` with the recorded profiles plus `booru,metadata`; `make metadata-down` stops and removes only that container.

`make metadata-up` adds `deploy/compose.booru.yaml` and refuses to start without `moebooru_service_api_key`. Moebooru is not a Compose dependency of the worker: with an external Booru set `BOOELUO_BOORU_ENDPOINT` (and `booru.tls.*` for https). While the Booru or PostgreSQL is unreachable the step is retried with backoff (`metadata.worker.retry_backoff_*`, at most 6 attempts); a failed metadata step never changes the storage result and never deletes or re-uploads anything.

What the container gets: one replica, the hardening, limits and health check of `worker-ingestion` (read-only root, no capabilities, 256 MiB, 256 pids), **no** fixture or staging mount (it never reads image inputs), the runtime login `booeluo_app` (`postgres_app_password`), `nats_password` and **only** the Booru secret `moebooru_service_api_key`, used for reads. It never receives a Booru database or administrator secret or `BOOELUO_BOORU_POSTGRES_*` / `BOOELUO_BOORU_MIGRATION_*`. Readiness: the loopback listener `127.0.0.1:9105` (`BOOELUO_METADATA_HEALTH_ADDRESS`), probed by `/app -healthcheck`. Settings: the `metadata:` and `booru:` sections of the mounted configuration, overridable with `BOOELUO_METADATA_*`, `BOOELUO_METADATA_POSTGRES_*` and the Booru client variables ([configuration.md](configuration.md#metadata-worker-metadata-role-only)).

Following a job: `GET /v1/jobs/<id>` shows a `metadata` object next to `storage` (availability state, metadata version, observation and last-success times, safe failure code and, for principals allowed to see it, the snapshot), and the event stream reports `metadata.*` events without tag or source content; the exact shapes are in [api/openapi.yaml](../api/openapi.yaml). States:

| State | Meaning | What to do |
|---|---|---|
| `not_acquired` | no metadata attempt has succeeded yet | wait, or start `worker-metadata` |
| `available` | a snapshot is current (it may have zero tags: an acquired empty tag list is available, not missing) | — |
| `stale` | available, but the last success is older than `api.metadata_stale_after` (default 30 days; derived by the API when read) | request a refresh if you need current data |
| `failed` | the last attempt failed (safe code); an earlier snapshot stays readable | fix the cause (Booru reachable, service account valid: `make booru-check`), then refresh |
| `content_conflict` | the post's reported MD5 differs from the verified stored content: the post was replaced in Moebooru. No snapshot is applied, storage stays as verified, the step fails with `metadata_content_conflict` | inspect the post in Moebooru by hand; booeluo does not handle content replacement in P1 (deferred), so neither a refresh nor a retry resolves it while the post differs |

## AI services

**Managed Mode:** the [unified lifecycle](dynamic-ai-provider-management.md#unified-managed-ai-lifecycle-and-legacy-yaml-import) is authoritative. Use `make up` (whole library), `make ai-up` (AI-only), `make verify` and `make ai-status`. Explicit `make install` and `make ai-up` default to `IMPORT_AI=auto`: detect the selected source and, if present, validate and publish only a pending first release. `IMPORT_AI=0` skips; `IMPORT_AI=1` requires the source if pending. Ordinary `make up` defaults to 0 and updates/restarts reject nonzero import policies. Import options are not read from dotenv; remove the former `BOOELUO_AI_IMPORT_ON_INIT` line. Direct `make ai-import` does the same; preview/review ID and draft-only are optional. An existing active release bypasses old files; ordinary admin registry edits do not require restarting roles. Import failures retain candidate/healthy roles; startup failures retain core recovery. The legacy YAML/key workflow below applies only to Legacy Mode or the initial import source.


AI is optional. The dev `.env.example` enables `BOOELUO_AI_ENABLED=true` when copied to `.env`; existing local files are not changed. Legacy Mode and an explicit first Managed import require the appropriate source file and key files; ordinary Managed startup does not; the first-time procedure is in [installation.md](installation.md#ai-providers) and every setting in [configuration.md](configuration.md#ai-providers). This section covers running it.

Which service does what:

| Service | AI work | Reads provider keys |
|---|---|---|
| `migrate` (one-shot) | applies migrations and provisions configured native accounts; Legacy Mode also provisions YAML profiles/spaces | never |
| Managed initial importer (one-shot) | reads reviewed v2 source only on explicit import, then validates/publishes first release | yes, confined source files |
| `api` | embeds text search queries, reranks text results, decides which upload plans can run, serves `GET /v1/system/ai` | yes |
| `worker-attributes` | prepares the reduced image copies (derivatives) that are sent; calls no provider | no |
| `worker-vision` | vision, region detection and comparison calls | yes |
| `worker-embedding` | image embedding and indexing calls | yes |

The analysis plans store the image first, so they also need Moebooru, `worker-ingestion` and, for the metadata step, `worker-metadata`. `make compose-up` and `make ai-up` never start those: use `make booru-up`, `make ingestion-up` and `make metadata-up`.

### Enable, restart and disable

| Goal | Commands | What happens |
|---|---|---|
| Validate the provider file | `make ai-check` | builds the current migrate image, then prints a non-secret summary or every problem; no database, no key, no provider call. Works with AI disabled too. |
| Start with AI | `make compose-up` (with `BOOELUO_AI_ENABLED=true`) | preflight of the provider file, key directory and Moebooru service key; `migrate` provisions the AI state; `worker-attributes` and `worker-vision` start with the rest |
| Apply a changed Legacy provider file or key | `make ai-up` | `migrate` runs again, then `api`, `worker-embedding`, `worker-attributes` and `worker-vision` are recreated so they read the current file and keys |
| Stop only the semantic workers | `make semantic-down` | stops `worker-attributes` and `worker-vision`; API and embedding keep their provider configuration |
| Restore the core without AI | `make core-up` or `make ai-down` (when AI is enabled) | stops semantic workers and starts the base Processing model, without provider mounts or provider execution |
| Disable AI persistently | set `BOOELUO_AI_ENABLED=false` in `.env`, then `make core-up` | keeps the base model on subsequent starts; preserves provider files, keys and database state |

For a new deployment, complete [Installation](installation.md#4-installation). `make ai-up` is not a replacement for first installation: it does not start coordinator or outbox, Moebooru, ingestion or metadata. On an existing compatible, running library, use `make ai-up CHECK=1` then `make ai-up`. First enable with a genuinely unused key authority adds `INIT_KEY=1`; explicit import overrides are described in [Optional arguments](installation.md#optional-arguments). Verify Registry state and plan availability afterwards.

For the multidimensional branch upgrade, take a verified backup, drain or settle jobs that reference profiles no longer served by the new config, merge the full provider template (do not overwrite existing local files), and use the full rebuild/upgrade procedure in [Installation](installation.md#upgrades-and-backups). In particular, apply migrations 0028--0030 and provision all new consumers; do not rely on `ai-up` alone to rebuild coordinator/outbox/other roles. Offline catalog readiness must include v5/v5-refresh and all five derived spaces; this does not prove actual upstream access. Named backends must route the enabled representation steps with worker-embedding; do not move an existing route revision in place. Preserve old vectors, budget history and approval state. A provider rollback does not undo schema migrations. v5 refresh cannot create new v3 subjects from old v1/v2 evidence. The adaptive request deadline, worker/provider timeouts and resource limits need live measurement. Keep test writeback off and use approved fixtures only.

Legacy Mode reads the provider file and keys at startup, so apply a Legacy change on the same binary/schema with `make ai-up`. Managed Mode instead reads the Registry and exact-revision encrypted credentials; edit via admin API/UI. Static deployment policy changes require `make ai-up`. `api` is restarted by `make ai-up`: browser sessions are kept in memory, and users sign in again.

With AI enabled, `make compose-up` checks the provider catalog before starting the AI-enabled stack. If the requested AI startup fails after core preflight, it attempts core-only recovery and still returns a nonzero exit status. `make ai-up` checks the catalog and applies migration/provider state before recreating the four affected roles with `--no-deps`; a failed precheck or provisioning step leaves running roles alone, and a failed role activation attempts core-only recovery. Inspect the reported error before retrying. The offline catalog check is not a provider connectivity or credential test.

`make core-up` is also available explicitly. It overrides the AI switch for that invocation only. Do not re-enable provider variables or mounts in a custom base Compose override; such overrides must preserve the base/AI separation. Direct Compose invocations do not provide the Makefile's recovery sequence.

After disabling AI, uploads that select an analysis plan are refused with `400 plan_unavailable` (`AI is disabled on this server`), and jobs already waiting at an AI step stay there until AI is enabled again or they are canceled. Stored results, vectors, the provider file, the keys and the budget history are kept.

### AI status

- `make ai-status` prints the Managed release, observations and budget summary. Use `make ai-status AI_STATUS_BUDGET_ONLY=1` for the original detailed native ledger report in either mode.
- `GET /v1/system/ai` (any signed-in principal) reports the capabilities, the plans that can run and the budget summary; the browser shows it under **System > AI** for administrators. A configured capability whose worker (`worker-vision`, or `worker-embedding` for embeddings) has no ready heartbeat is reported with `blocked_code` `worker_unavailable`.
- `GET /v1/system/health` (admin) shows the heartbeats of `worker-attributes` and `worker-vision` like those of every other role.

### AI budget

Every provider call is reserved against a budget account in PostgreSQL before it is sent and settled afterwards ([configuration.md](configuration.md#budget)). Nothing here reads a key or contacts a provider.

```bash
make ai-status AI_STATUS_BUDGET_ONLY=1  # full native ledger in either mode
make ai-unresolved    # reservations that hold money without a known outcome
```

Reading `make ai-status AI_STATUS_BUDGET_ONLY=1`:

| Field | Meaning |
|---|---|
| `cap_usd` | the configured cap |
| `settled_usd` | what finished calls cost |
| `in_flight_reserved_usd` | reserved by calls in flight |
| `unresolved_usd` | held by calls whose outcome is unknown |
| `remaining_total_usd` | `cap_usd` minus the three amounts above |
| `attempts`, `max_attempts`, `remaining_attempts` | calls admitted so far and the limit |
| `open_paid_reservations` | ids of paid reservations not yet settled: normally calls in flight |
| `unknown_reservations` | ids of reservations settled as unknown and not yet resolved |

**When calls are blocked for budget.** A job step that fails with `budget_refused` is not retried automatically. Raise the limit in the provider file (`make ai-check`, `make ai-up`) or resolve unknown reservations, then retry the job (`POST /v1/jobs/{id}/retry`, or the retry button).

**Resolving a reservation.** An unknown outcome (for example a connection lost after the request was sent) keeps its reserved amount held; nothing expires. To release it:

1. `make ai-unresolved` and note the `reservation_id`, model and creation time.
2. Find out what the provider charged for that request (its activity page or invoice). Use `0` when the request never ran.
3. Record it:

   ```bash
   ENGINE=$(make -s --no-print-directory container-engine) || exit 1
   "$ENGINE" compose --env-file .env -f deploy/compose.yaml -f deploy/compose.ai.yaml run --rm --no-deps migrate \
     -budget-resolve res-0123456789abcdef -actual-usd 0.0042 -note "provider activity page, 2026-12-08"
   ```

   Add `-f deploy/compose.override.yaml` after the AI overlay when you use a local override.

Expected result: a JSON document with `"resolved"` and the updated account. The stated amount is added to `settled_usd`, the held amount leaves `unresolved_usd`, and the note is stored with the resolution. A reservation is resolved exactly once.

A reservation listed as `open` normally belongs to a call in flight and settles by itself. If it stays `open` although no AI service is working (for example after a crash between reserving and settling), resolve it the same way. While it is open it occupies one of the account's `max_concurrent_paid` slots, so a stuck open reservation can make every further paid call wait.

**Lowering or raising a cap, and the opening balance:** see [configuration.md](configuration.md#budget). Usage is never reset by a restart, a recreated container, a replaced key or a changed limit.

### Rotating a provider key

Replace the key file under `deploy/secrets/ai/` (one line, mode 0644) and run `make ai-up`. Revoke the old key at the provider. The budget account is not affected.

## Rootless Podman

- Compose health checks (and therefore `up --wait`) are run by Podman through systemd user timers, and the default network's DNS (`aardvark-dns`) is started through the systemd user bus. Both need a normal logged-in systemd user session (`XDG_RUNTIME_DIR=/run/user/<uid>`). Without one, health checks never run (`up --wait` hangs until its timeout) and service names do not resolve; the acceptance runner's isolated mode exists for such environments, but it is a test setup, not a way to run the stack.
- `restart: unless-stopped` restarts crashed containers. Restarting containers after a reboot also requires `systemctl --user enable podman-restart.service`.
- Memory and PID limits (`deploy.resources.limits`) are honored by Docker Compose; under `podman compose` it depends on the compose provider and on cgroup delegation: the cgroup v2 `memory` and `pids` controllers must be delegated to the user (the default on current systemd distributions). The isolated acceptance run (Docker Compose provider against rootless Podman) verified that both limits reach the containers.
- Image references are fully qualified (`docker.io/...`, `localhost/...`), so Podman never relies on short-name resolution.

## Images

Role images are built from the shared [Dockerfile](../Dockerfile), selected with `--build-arg SERVICE=<role>` (`api`, `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion`, `worker-metadata` or `migrate`). The runtime image is `scratch`: one static binary, CA certificates, no shell, a non-root user and an exec-form entrypoint.

Compose always tags them explicitly as `localhost/booeluo/processing-<role>:${BOOELUO_IMAGE_TAG:-0.1.0-p0}`; `latest` is never used. The default tag has not changed since P0: when you update a checkout, build the new version under a new `BOOELUO_IMAGE_TAG` so that the images of the previous version stay available for a rollback ([Upgrading from P0](#upgrading-from-p0)). Third-party images (pgvector, NATS, the Go build image) are pinned by version tag and digest. No credentials are baked into an image.

## Backend HTTP, TLS and mTLS

Caddy serves `http://127.0.0.1:8080` by default. Enabling TLS replaces HTTP on
that port with HTTPS. Caddy terminates TLS and forwards requests over HTTP to
`api:8080` on the private Compose network. There is no separate redirect port.

### Choose the address

For a working IP example, see [HTTPS on a LAN](installation.md#https-on-a-lan).
In the repository-root `.env`, set `BOOELUO_INGRESS_TLS=true` and choose:

| Clients connect to | `BOOELUO_INGRESS_SERVER_NAME` | `BOOELUO_INGRESS_BIND_ADDRESS` |
|---|---|---|
| This host only | `127.0.0.1` | `127.0.0.1` (default) |
| LAN IP | `192.168.0.10` | `192.168.0.10` |
| LAN DNS name | `backend.home.arpa` | `192.168.0.10` |

For LAN access, use the host's private IPv4 address. For the DNS example, configure
the client's DNS or hosts file to resolve `backend.home.arpa` to that address.
Use the name in the URL, e.g. `https://backend.home.arpa:8080`. For an IP
certificate, clients can connect directly by IP even if they omit SNI.
The [binding rules](configuration.md#backend-ingress-settings) reject `0.0.0.0`.
Binding an address does not restrict client source addresses; allow only the
intended clients through the firewall on `BOOELUO_API_HOST_PORT` (TCP, default `8080`).

### Require client certificates (optional)

Ordinary HTTPS lets clients verify Caddy. To also require Caddy to verify
each client (mTLS), set the **path to the public client CA bundle** in `.env`.
Relative paths start at `deploy/`:

```dotenv
BOOELUO_INGRESS_CLIENT_CA_FILE=./secrets/tls/client-ca.pem
```

Arrange a client certificate and matching private key for each client before
enabling mTLS. `make tls-export` supplies the server trust anchor, not a client
identity. Protected API routes still require their usual authentication.

### Apply ingress settings

For a new deployment, set the values before [installation](installation.md#4-installation).
For a configuration-only change on an existing compatible library, run:

```bash
make ingress-check
make restart CHECK=1
# After reviewing the checks, during a maintenance window:
make restart
```

The full restart recreates the stack and interrupts service. `make restart SERVICE=ingress`
only restarts the existing container; it cannot change its environment or port mapping.

If also synchronizing images or upgrading the library, use the guarded sync
procedure **instead**. Review the plan, verify a backup, review migrations and
drain incompatible work before applying:

```bash
make sync CHECK=1
make sync SYNC_CONFIRM=1
```

Sync pulls and builds before stopping the whole stack, then runs normal startup
including migrations. Neither check-only command changes containers or issues
certificates. Caddy creates its internal CA in persistent storage on first HTTPS startup.

### Verify HTTPS and export the CA

Run `make tls-status` on the server. Check for `tls` or `mtls` and the expected
HTTPS endpoint. This checks Caddy's configuration, not a client handshake.
[Export `booeluo-ca.crt`](installation.md#export-the-ca-and-test-https) on the
server and run the health checks from the intended client. For mTLS, also pass
`--cert client.crt --key client.key` to each `curl` command.

For a frontend that needs the endpoint and CA in JSON, run:

```bash
make -s --no-print-directory tls-export > backend-connection.json
```

The JSON includes `endpoint`, `transport`, `server_ca_pem` and `server_ca_sha256`.
It contains no API tokens or private keys. Verify the fingerprint through a trusted
channel and configure the frontend with the endpoint and CA.

- **Connection refused or timed out:** check the host's current IP, published port and firewall. A loopback binding is unreachable from another device.
- **Unknown issuer:** supply the verified public CA with `--cacert` or install it in the client's trust store.
- **Name mismatch:** use the exact IP or DNS name in `BOOELUO_INGRESS_SERVER_NAME`. Do not disable certificate verification.

### Preserve trust and change transport

Caddy renews its managed server certificates; preserve `caddy-data` and
`caddy-config` through rebuilds. Do not run `down -v` or regenerate a lost CA.
Backups now include Caddy's PKI volume and therefore contain private signing
material: protect/encrypt them and restore the original authority before serving
an existing trusted deployment. A surviving policy marker refuses partial CA
loss. Deleting/replacing the entire volume also destroys that marker; recovery
must restore the backup and check the saved fingerprint, not accept a fresh root.
The frontend must never automatically trust a replacement root.

Replacing the client CA bundle requires sync/recreation. Planned trust rotation
uses old+new public CAs during a controlled overlap, client updates, then removal
of old trust. Per-client revocation/enrollment automation is not implemented.

To return from mTLS to TLS, unset `BOOELUO_INGRESS_CLIENT_CA_FILE`. For HTTP,
also set `BOOELUO_INGRESS_TLS=false` and restore `BOOELUO_INGRESS_BIND_ADDRESS=127.0.0.1`.
For either downgrade, pass `TLS_DOWNGRADE_CONFIRM=1` on **both** sync commands
(check and apply). A running ingress is checked before downtime; a stopped ingress is checked
again against its persistent policy at startup. No automatic downgrade occurs on
startup failure. Do not persist the acknowledgement in `.env`.

### API rate limiting

API rate limiting is independent of TLS. The default is 600 RPM with a burst of
60, separately per principal/class. `429` includes `Retry-After`; it does not
cancel durable work. For uncertain uploads, reconcile the existing receipt/key
before retrying. Limits are in memory per API process and reset on restart;
provider quotas, upload byte/concurrency caps and SSE connection caps remain
separate. Valkey and complete Identity/RBAC are deferred.

## TLS in Compose

The overlay [deploy/compose.tls.yaml](../deploy/compose.tls.yaml) bind-mounts `BOOELUO_TLS_DIR` read-only at `/run/tls` in `api`, `migrate`, `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion` and `worker-metadata` (the opt-in workers only when their profile is enabled; a Booru CA goes into `BOOELUO_BOORU_TLS_CA_FILE=/run/tls/...`). Reference the files by their `/run/tls/...` paths. The files, including private keys, must be readable by the container user 65532.

```bash
BOOELUO_TLS_DIR=$HOME/booeluo-tls \
BOOELUO_POSTGRES_HOST=db.internal BOOELUO_POSTGRES_SSLMODE=verify-full BOOELUO_POSTGRES_SSLROOTCERT=/run/tls/pg-ca.pem \
BOOELUO_NATS_URL=tls://nats.internal:4222 BOOELUO_NATS_TLS_CA_FILE=/run/tls/nats-ca.pem \
  podman compose --env-file .env -f deploy/compose.yaml -f deploy/compose.tls.yaml up -d --build --wait
```

The overlay is for role connections to PostgreSQL, NATS and Booru. Do not enable native `BOOELUO_API_TLS_*` in standard ingress Compose; it is deliberately rejected. Configure Caddy HTTPS above instead. Native API TLS remains a separate host-process/custom deployment capability. The connection TLS settings are described in [configuration.md](configuration.md#tls).

**For the Makefile installation:** setting `BOOELUO_TLS_DIR` alone does not load `compose.tls.yaml`. Add only the required read-only mounts to the Git-ignored `deploy/compose.override.yaml`, which Make loads automatically. The shipped TLS overlay covers the listed base roles; it does not cover every optional role. For external PostgreSQL or NATS, ensure each connecting role can read its own CA and, if needed, client certificate/key. Include `worker-attributes` and `worker-vision` when their connections require those files. For an external PostgreSQL provisioning container, use a role-specific mount and the appropriate libpq settings; for example:

```yaml
services:
  db-provision:
    volumes:
      - "${BOOELUO_TLS_DIR}/postgres-ca.crt:/run/tls/postgres-ca.crt:ro"
    environment:
      PGSSLMODE: verify-full
      PGSSLROOTCERT: /run/tls/postgres-ca.crt
```

Set the PostgreSQL connection variables as described under [Provisioning](#provisioning). The native Moebooru provision, setup and server containers need their own mounts and Booru database TLS settings; see [booru.md](booru.md#configuration). Do not mount administrator secrets or unrelated private keys into long-running roles. The provider overlay already mounts its separate key directory; place provider CA and client credentials there and reference them in the provider file.

Alternatives without the overlay:

- **TLS directories** (`tls.crt`, `tls.key`, `ca.crt`; the layout of a `kubernetes.io/tls` Secret): mount each directory in `deploy/compose.override.yaml` and set `BOOELUO_POSTGRES_TLS_DIR`, `BOOELUO_NATS_TLS_DIR` (see [compose.override.example.yaml](../deploy/compose.override.example.yaml)).
- **Inline PEM** from the invoking environment (for example a CI secret store): `BOOELUO_POSTGRES_SSLROOTCERT_PEM`, `_SSLCERT_PEM`, `_SSLKEY_PEM`, `BOOELUO_NATS_TLS_CA`, `_CERT`, `_KEY` are passed through to the containers. Do not put them into `.env` or a committed file. Environment values are visible through `podman inspect` / `docker inspect`, `/proc/<pid>/environ` and the output of `compose config`; fine for CA certificates, but mount private keys as files or a TLS directory instead.

A file setting always wins over a directory key, which wins over inline PEM; the role logs a warning naming the setting when more than one is configured.

## Local customization

Keep local changes out of the committed files: copy [.env.example](../.env.example) to `.env` (Compose knobs such as ports, image tag and `BOOELUO_CONFIG_FILE`), [deploy/config/booeluo.local.example.yaml](../deploy/config/booeluo.local.example.yaml) to `deploy/config/booeluo.local.yaml` (application settings; select it with `BOOELUO_CONFIG_FILE=./config/booeluo.local.yaml`) and, for extra mounts, [deploy/compose.override.example.yaml](../deploy/compose.override.example.yaml) to `deploy/compose.override.yaml`. All three copies are git-ignored; the Makefile picks up `deploy/compose.override.yaml` automatically. Precedence and merge rules: [configuration.md](configuration.md#local-compose-files).

## Database migrations

The schema is defined by versioned SQL files embedded in the binaries (`internal/infrastructure/postgres/migrations/NNNN_name.sql`). Migrations run only through the one-shot `migrate` command, never during application startup:

```bash
go run ./cmd/migrate -config configs/booeluo.example.yaml           # apply pending migrations
go run ./cmd/migrate -config configs/booeluo.example.yaml -verify   # check only; non-zero exit if not up to date
BOOELUO_POSTGRES_SCHEMA=booeluo_staging \
  go run ./cmd/migrate -config configs/booeluo.example.yaml -create-schema   # create a missing schema, then migrate
make migrate                                                        # build bin/migrate
```

- Each migration runs in its own transaction together with its `schema_migrations` record (version, name, SHA-256 checksum). A database-wide advisory lock serializes concurrent runs; re-running is a no-op. A migrator waits at most `-lock-timeout` (default 60s) for a concurrent run and then fails without applying anything.
- The migrator refuses to run (and `-verify` fails) when an applied migration's checksum differs from the embedded file, when the database records a migration the binary does not know, or when applied versions have a gap. Never edit an applied migration; add a new, higher-numbered file.
- Long-running roles verify the schema at startup. The api reports not ready until it passes; the other roles refuse to start.
- Migrations apply to the configured schema, `postgres.schema` (`BOOELUO_POSTGRES_SCHEMA`, default `public`; see [configuration.md](configuration.md#database-schema)), where `schema_migrations` lives as well. `0001_init` runs `CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public`, which is a no-op once the extension exists. In Compose the migration role `booeluo_migrator` is no superuser, so the extension is created beforehand by provisioning ([Processing database roles](#processing-database-roles)); elsewhere an administrator creates pgvector in `public` before the first run; see [configuration.md](configuration.md#database-schema).
- A schema that does not exist makes `migrate` fail with exit status 1 without changing anything (also with `-verify`). `-create-schema` (default off) creates it first with `CREATE SCHEMA IF NOT EXISTS`, under the migration lock; this needs the `CREATE` privilege on the database, and an existing schema is used as is. If a later migration fails, the new schema stays behind empty; that is harmless, and a retry uses it and applies the migrations. `-create-schema` cannot be combined with `-verify` (exit status 2). In Compose, set `BOOELUO_MIGRATE_CREATE_SCHEMA=true` for the run that creates a new schema; the `migrate` service always passes `-create-schema=${BOOELUO_MIGRATE_CREATE_SCHEMA:-false}`. The migration role has `CREATE` on the database for this; `make processing-db-provision` with `BOOELUO_POSTGRES_SCHEMA` set also creates the schema itself, owned by `booeluo_migrator`, so `-create-schema` is then not needed.
- `migrate -h` prints all flags.

The tables are summarized in [architecture.md](architecture.md#database-schema).

## JetStream provisioning

Streams and the consumer are created by an explicit one-shot step, never implicitly by long-running roles:

```bash
go run ./cmd/migrate -config configs/booeluo.example.yaml -provision-nats           # migrate, then create or check streams and consumer
go run ./cmd/migrate -config configs/booeluo.example.yaml -verify -provision-nats   # check only
```

Plain `migrate` never needs NATS. With `-provision-nats` it creates missing streams and consumers, accepts existing ones whose managed fields match (descriptions and server metadata are ignored), and fails with a list of differences on incompatible drift without changing anything. Changing a stream or consumer is a deliberate operator migration. Concurrent provisioners are safe. The outbox and the worker verify the topology at startup and refuse to run if it is missing or incompatible.

The desired configuration sets every behaviour-relevant field explicitly, including those left at their safe values: for streams the subjects, retention, storage, discard policy, all limits, duplicate window, replicas, compression, placement, mirrors/sources/transforms/republish, sealed, no-ack, rollup, deny delete/purge, direct get and message TTL/counter/batch/schedule features; for the consumer the durable name, filters, deliver/ack/replay policy, AckWait, MaxDeliver, backoff, MaxAckPending, MaxWaiting, pull request bounds, replicas, the absence of push settings, headers-only, memory storage, inactive threshold (never removed), rate limit, sampling, start position, priority settings and pause. The values are listed in [architecture.md](architecture.md#jetstream-topology).

## Fixtures and provider profiles

Fixtures are registered explicitly, never from message or request paths:

```bash
go run ./cmd/migrate -config configs/booeluo.example.yaml \
  -fixture-root testdata/fixtures -register-fixture images/gradient-4x4.ppm
```

- The reference must be a clean relative path inside the root. Traversal, symbolic links, non-regular files and files over `-fixture-max-bytes` (default 64 MiB) are rejected. The file's SHA-256 and size are verified and stored with the relative reference only.
- Re-registering identical content is a no-op; different content under the same reference is a conflict. Re-registering a reference whose revision was invalidated (or whose asset was deleted) fails with exit status 1 and does not revive it.
- Fixtures must be small, synthetic, non-private files.

`migrate -seed-profiles` registers the built-in `mock-embedding-v1` provider profile. It is idempotent; a different definition under the same ID fails, since profiles are immutable. Workers verify the profile at startup and refuse to start without it.

`-seed-profiles` also registers the reviewed AI profiles and their vector space; they are inert while AI is disabled. With AI enabled and a version-2 provider file, every `migrate` run additionally registers what the file declares, without a flag: its profiles, the vector space of its embedding profile and its budget accounts with their limits. This is idempotent; a profile or space that exists with another definition, or a new budget account on a database with earlier paid calls and no opening balance, makes `migrate` fail with the reason ([configuration.md](configuration.md#error-messages)). The long-running roles never write this state; they verify it at startup.

`migrate` also has four operator flags that run instead of a migration and exit: `-ai-check` (validate the provider file, print its non-secret summary; no database), `-budget-status`, `-budget-unresolved` and `-budget-resolve <reservation-id> -actual-usd <decimal> -note <text>` ([AI budget](#ai-budget)).

In Compose, the `migrate` service runs `-provision-nats -seed-profiles -fixture-root /var/lib/booeluo/fixtures -register-fixture ${BOOELUO_FIXTURE_REF:-images/gradient-4x4.ppm}`.

## Running a role outside Compose

Every role takes `-config <file>` (or `BOOELUO_CONFIG`). The example configuration points at the loopback ports of the bundled PostgreSQL and NATS and at the secrets in `deploy/secrets/`, so you can start only the infrastructure from Compose and run a role from the source tree:

```bash
make secrets-init
podman compose --env-file .env -f deploy/compose.yaml --profile bundled up -d postgres nats
go run ./cmd/migrate -config configs/booeluo.example.yaml -provision-nats -seed-profiles \
  -fixture-root testdata/fixtures -register-fixture images/gradient-4x4.ppm
go run ./cmd/api -config configs/booeluo.example.yaml
```

Keep in mind that the example file leaves `api.uploads` disabled and `worker.staging_root` unset, and that `worker.fixture_root` is the relative path `testdata/fixtures`.

## Health and metrics

The api serves on its main listener:

- `GET /health/live` (no authentication): 200 while the process serves.
- `GET /health/ready` (no authentication): 200 when no required check fails, otherwise 503 (see below). NATS is not a dependency of the api.
- `GET /metrics` (admin token): Prometheus text format 0.0.4.
- `GET /v1/system/health` (admin token): every role instance with its readiness checks and staleness, from the role heartbeats (see [System health view](#system-health-view)).
- `GET /v1/workers` (admin token): the worker instances (worker-embedding, worker-ingestion, worker-metadata) from their heartbeats, with the step leases each holds.

The coordinator, outbox and worker have no API. When `health.listen_address` (`BOOELUO_HEALTH_LISTEN_ADDRESS`) is set, each serves `GET /health/live` and `GET /health/ready` on that loopback-only address (disabled when unset, which is the default outside Compose); Compose sets 127.0.0.1:9101 (coordinator), :9102 (outbox), :9103 (worker-embedding), :9104 (worker-ingestion) and :9105 (worker-metadata) inside each container's own network namespace, and nothing is published. These listeners serve health only, no metrics.

**Live** means the role's main loop is making progress, whatever the state of its dependencies; a database or broker outage never makes a role "not live":

| Role | Live when |
|---|---|
| coordinator | the tick loop completed a tick (failed ticks count) within max(10 × `poll_interval`, 2m) |
| outbox | the relay loop completed an iteration (failed ones count) within max(10 × `poll_interval`, `claim_ttl` + 20s + 1m) |
| worker-embedding | every slot loop started a fetch cycle within `fetch_max_wait` + `handler_timeout` + 4 × `store_timeout` + 30s + 1m |

**Ready** (what the Compose health check, `service_healthy` and `up --wait` use) means that no *required* check fails. The checks are `internal/core/health` checkers implemented next to their adapters; each returns `ok`, `degraded` or `failing` with a fixed code:

| Check | Implemented in | Fails (code) |
|---|---|---|
| `coordinator_loop`, `outbox_loop`, `worker_slots` | `internal/core/health` (progress) | main loop stalled (`loop_stalled`); also the liveness checks |
| `postgres` | `internal/infrastructure/postgres` | no answer to a ping (`database_unavailable`) |
| `schema` | `internal/infrastructure/postgres` | configured `postgres.schema` missing (`schema_missing`), migrations in it missing or not matching (`schema_not_ready`), pgvector not installed (`pgvector_missing`), database unreachable (`database_unavailable`) |
| `profile` | `internal/infrastructure/postgres` | pinned provider profile not registered (`profile_missing`) or different (`profile_mismatch`) |
| `nats` | `internal/infrastructure/natsjs` | connection not established (`nats_disconnected`) |
| `jetstream` | `internal/infrastructure/natsjs` | streams or the consumer missing (`stream_missing`), incompatible (`stream_drift`) or JetStream not answering (`jetstream_unavailable`) |
| `staging` | `internal/infrastructure/staging` | staging directory not writable (`staging_not_writable`); degraded when less than 10% of the quota is left (`staging_quota_low`) or the file system has less free space than the unused quota (`staging_space_low`) |
| `fixtures`, `staging_inputs` | `internal/infrastructure/fixturefs` | input directory not readable (`fixtures_unreadable`, `staging_unreadable`) |

| Role | Required checks | Optional checks |
|---|---|---|
| api | `postgres`, `schema` | `staging` (when uploads are enabled) |
| coordinator | `coordinator_loop`, `postgres`, `schema` | — |
| outbox | `outbox_loop`, `postgres`, `schema`, `nats`, `jetstream` | — |
| worker-embedding | `worker_slots`, `postgres`, `schema`, `nats`, `jetstream` (streams and the durable consumer), `profile`, `fixtures`, `staging_inputs` (when a staging root is configured) | — |

The checks of a role run concurrently, each bounded by 2s (a check that does not answer in time fails with `check_timeout`), and the result is cached for one second, so frequent probes do not hammer PostgreSQL or the broker. A role opens its listener only after its startup checks passed, so before that it is not ready either.

Responses carry fixed check names only, never error text, versions, hosts or latencies:

```json
{"status":"ready"}
{"status":"not_ready","failing":["postgres","schema"]}
{"status":"ready","failing":["staging"]}
```

`failing` lists every failing check; a failing optional check (the api's `staging`) is listed while the role stays ready. `/health/live` answers `{"status":"live"}` or `{"status":"not_live","failing":["worker_slots"]}`. The details (code, duration, wrapped error) are logged by the role when a check changes state (`health check changed` as a warning, `health check recovered` as info), not on every probe.

The container health check is `/app -healthcheck`: the binary loads the same configuration, probes its own readiness URL on loopback (the api's `api.listen_address`, with `0.0.0.0` probed as `127.0.0.1` and HTTPS without certificate verification when the api serves TLS) and exits 0 or 1. Run it by hand with:

```bash
podman compose --env-file .env -f deploy/compose.yaml exec outbox /app -healthcheck && echo ready
curl -s http://127.0.0.1:8080/health/ready
curl -s http://127.0.0.1:8080/metrics -H "Authorization: Bearer $(cat deploy/secrets/api_admin_token)"
```

A role whose dependency is down keeps running and retries; it is reported unhealthy, but Compose does **not** restart a container for being unhealthy (`restart: unless-stopped` acts only when the process exits). Fatal conditions therefore still end the process with a non-zero exit so the restart policy applies: the NATS connection lost for longer than `nats.max_reconnects` attempts, an unusable broker topology in the outbox, a failed task, or an exceeded shutdown deadline. A wedged main loop is reported as not live and not ready, but is not restarted automatically; restart the container by hand. The coordinator, outbox and worker log a summary of their counters at shutdown; their state is visible through the durable-state gauges on the api's `/metrics`.

Metrics on `/metrics`:

- HTTP: `booeluo_api_http_requests_total{route,method,code}`, `booeluo_api_http_request_duration_seconds` (histogram by route pattern).
- Jobs: `booeluo_api_jobs_accepted_total`, `booeluo_api_jobs_replayed_total`, `booeluo_api_idempotency_conflicts_total`.
- SSE: `booeluo_api_sse_connections`, `booeluo_api_sse_events_sent_total`, `booeluo_api_sse_resets_total`, `booeluo_api_sse_rejected_total`.
- Durable state, read at scrape time: `booeluo_jobs{state}`, `booeluo_job_steps{state}`, `booeluo_outbox_pending`, `booeluo_outbox_dead`, `booeluo_outbox_oldest_pending_age_seconds`, `booeluo_job_steps_oldest_queued_age_seconds`, `booeluo_worker_lease_owners`, `booeluo_api_database_stats_up`.
- Uploads: `booeluo_api_uploads_accepted_total`, `booeluo_api_uploads_rejected_total{reason}`, `booeluo_api_upload_bytes_total`, `booeluo_api_upload_files_discarded_total`, `booeluo_api_upload_files_kept_total`.
- Staging: `booeluo_staging_used_bytes`, `booeluo_staging_reserved_bytes`, `booeluo_staging_quota_bytes`, `booeluo_staging_files`, `booeluo_staging_temp_files`, `booeluo_staging_unexpected_entries`, and the cleanup counters `booeluo_staging_cleanup_runs_total`, `booeluo_staging_cleanup_failed_runs_total`, `booeluo_staging_cleanup_temps_removed_total`, `booeluo_staging_cleanup_released_total`, `booeluo_staging_cleanup_released_files_removed_total`, `booeluo_staging_cleanup_orphans_removed_total`, `booeluo_staging_cleanup_inactive_removed_total`.

Labels are route patterns, methods, status codes, states and rejection reasons only; job, step, worker and request IDs never appear.

## System health view

Every long-running role process (api, coordinator, outbox, worker-embedding, worker-ingestion, worker-metadata) records its own readiness in PostgreSQL, table `service_heartbeats` (migration 0005, in the configured `postgres.schema`): once at startup and then every `health.heartbeat_interval` (default 10s). The heartbeat writer (`internal/runtime/heartbeat`) does not probe anything itself: it takes the role's readiness report — the same checks as `/health/ready` — and reuses the cached result when the checks already ran within the interval (for example because the container health check probed `/health/ready`), so it adds one small write per interval and at most one evaluation of the checks. Waiting for the report is bounded per beat (`min(heartbeat_interval, 5s)`): a report that takes longer (hung checks) skips the beat, so the row ages towards stale, and the next beat waits for the same pending evaluation instead of starting another. A failing write (database down, schema not migrated yet) is logged once (`heartbeat write failing`, then `heartbeat write recovered`), never ends or blocks the role, and is retried at the next beat. The heartbeat runs whether or not `health.listen_address` is set.

A row holds a random per-process instance ID (a UUID, never a host name), the role, the optional `health.instance_label`, the build version when known, `ready` / `not_ready` / `stopped`, the checks as name, required, status, fixed code and duration (no error text, hosts or values; the details stay in that role's log), the writer's `health.stale_after`, and `started_at` / `last_seen_at` / `stopped_at` in database time.

`GET /v1/system/health` (admin token; 401 without or with an unknown token, 403 for a client) returns, for each of the four roles in a fixed order, the role status, counts and the instances:

```bash
curl -s http://127.0.0.1:8080/v1/system/health -H "Authorization: Bearer $(cat deploy/secrets/api_admin_token)"
```

```json
{"status":"failing","generated_at":"2026-12-06T10:00:31Z","truncated":false,
 "roles":[{"role":"outbox","status":"failing","ready_instances":0,"not_ready_instances":1,"stale_instances":0,"stopped_instances":0,"truncated":false,
   "instances":[{"instance_id":"5c3a9d2e-1f4b-4e6a-8b7c-9d0e1f2a3b4c","role":"outbox","status":"not_ready","stale":false,
     "stale_after_ms":30000,"started_at":"2026-12-06T09:58:00Z","last_seen_at":"2026-12-06T10:00:29Z",
     "checks":[{"name":"nats","required":true,"status":"failing","code":"nats_disconnected","duration_ms":0}, ...]}]}, ...],
 "api":{"role":"api","status":"ready","checks":[...]}}
```

- **Staleness.** An instance is `stale` when it is not stopped and its last heartbeat is older than its own `stale_after` (`health.stale_after`, default 3 × `heartbeat_interval`, at least 2 ×): the process was killed or crashed, hangs, or cannot reach PostgreSQL. Staleness uses database time only.
- **Graceful shutdown.** When a role stops (SIGTERM), its writer marks the row `stopped` (bounded by 2s or half of `shutdown.timeout`), so a planned stop is not mistaken for a crash. The mark is written as soon as graceful shutdown begins, not when the process exits: a worker may still be draining in-flight attempts for up to `worker.drain_deadline`, so a `stopped` worker can show `active_steps` > 0 in `GET /v1/workers` meanwhile. The row is kept, not deleted, so the overview shows which instances went away and when.
- **Status.** A role is `failing` when it has no fresh (not stale) ready instance, `degraded` when a fresh instance is not ready, `ok` otherwise; stale and stopped instances alone do not change it, so a restarted role is `ok` again as soon as its new instance reports ready while the old row stays listed as stale or stopped. Only `worker-ingestion` and `worker-metadata` are optional (they serve only the P1 storage and metadata plans and run in the opt-in `ingestion` and `metadata` Compose profiles): with no recorded instance at all such a role is `ok` (not deployed), so a stack without those profiles is not reported as failing; once an instance was recorded the rules above apply (a dead ingestion or metadata worker is `failing` until its stale row is removed after `health.retention`). `worker-embedding` stays required, as in P0: a storage-only stack that runs without the embedding worker reports `worker-embedding` as `failing` and the overall `status` as `failing`. That is expected for such a stack (it cannot run P0 embedding jobs); judge it by the other roles' entries. The overall `status` is the worst role status. The `api` entry is this API process's own readiness, evaluated at request time.
- **Bounds.** The counts cover every row. Each role lists at most 50 `instances` (not stopped first, then newest `last_seen_at` first), so a role with many rows, such as a crash-looping one, never hides another role's instances; a role's `truncated` says it has more, the top-level `truncated` that some role has.
- **Retention.** Rows whose `last_seen_at` is older than `health.retention` (default 24h, at least 2 × `stale_after`) are deleted by the coordinator's heartbeat writer, at most 1000 rows per run and at most once a minute. The coordinator is the only owner of this cleanup; without a running coordinator old rows stay until it runs again.
- **Workers.** `GET /v1/workers` lists the worker-embedding instances from the same rows (idle workers too), each with `lease_owner` (`worker-embedding-<instance_id>`), `active_steps` and, while it holds leases, `oldest_started_at` and `lease_expires_at`. Lease owners holding active steps without a recorded instance are listed under `unattributed_leases`.

Each process reads its own settings, so roles may use different intervals (Compose passes `BOOELUO_HEALTH_HEARTBEAT_INTERVAL`, `BOOELUO_HEALTH_STALE_AFTER`, `BOOELUO_HEALTH_RETENTION` and `BOOELUO_HEALTH_INSTANCE_LABEL` through to every role; see [configuration.md](configuration.md#health)).

## Monitoring (planned)

Not implemented. Today every role writes structured JSON logs to stdout, and the api exposes admin-only `/metrics` in Prometheus text format; the coordinator, outbox and worker expose only liveness and readiness, no metrics. The planned direction is a Prometheus-based setup (scraping the api's `/metrics` and, later, per-role metrics, with dashboards and alerting), but no Prometheus, Grafana, Loki or Alertmanager service, scrape configuration or additional metrics endpoint exists yet.

## Acceptance test stack

[tests/acceptance/](../tests/acceptance) holds three runners (Compose stack, P0 fault injection and the P1 storage fault matrix); [tests/topology/](../tests/topology) adds the P1 topology matrix and TLS/authentication runners and [tests/backup/drill.sh](../tests/backup/drill.sh) the backup/restore drill, all described in [testing.md](testing.md#suites-and-gates-at-a-glance). The three acceptance runners need an explicit test project name, `BOOELUO_ACC_PROJECT=booeluo-acc-<name>`, refuse any other name (including the default project `booeluo`) and remove only what they created. The results of the latest runs are recorded in [acceptance.md](acceptance.md).

**Compose stack** ([stack.sh](../tests/acceptance/stack.sh)): builds the images under their own tag (`0.1.0-p0-acc`), starts `deploy/compose.yaml` as project `<name>` with test-only random secrets in `${TMPDIR:-/tmp}/booeluo-acc/<name>/secrets` (never `deploy/secrets/`), starts PostgreSQL and NATS, provisions the database roles with the one-shot `db-provision` (as `make bootstrap` does on a new volume), starts the rest, runs the end-to-end check followed by `db-provision check` and the privilege tests ([tests/dbprivileges](../tests/dbprivileges)), restarts the roles and re-runs `migrate`, checks again (earlier jobs must still be there), and removes the project with `down -v`, which deletes only that project's volumes. BOOELUO_* variables of your shell are ignored.

```bash
# Normal environment: service DNS and engine health checks (`up --wait`).
BOOELUO_ACC_PROJECT=booeluo-acc-mine make acceptance                       # podman compose
BOOELUO_ACC_PROJECT=booeluo-acc-mine make acceptance CONTAINER_ENGINE=docker

# Step by step (the same script):
export BOOELUO_ACC_PROJECT=booeluo-acc-mine
tests/acceptance/stack.sh up        # build, start, wait healthy
tests/acceptance/stack.sh e2e       # seed (migrate) is part of up; submit, observe, assert
tests/acceptance/stack.sh status    # or: logs [lines]
tests/acceptance/stack.sh restart   # stop roles, migrate again, start, wait healthy
tests/acceptance/stack.sh down      # remove containers, network and this project's volumes
```

The end-to-end check waits 20s first (longer than the worker drain deadline), submits the registered fixture over HTTP, follows the SSE stream to its end, resumes it from the middle and compares, checks the snapshot (succeeded, result available, dimension 8), compares the stored vector with the mock embedding of the fixture bytes, replays the request, uploads a generated PNG and checks its vector, replay (200) and conflicting content (409), and reads `/metrics`. Host ports default to 18090 (api), 55450 (PostgreSQL) and 54240 (NATS), all on 127.0.0.1; change them with `BOOELUO_ACC_API_PORT`, `BOOELUO_ACC_PG_PORT` and `BOOELUO_ACC_NATS_PORT`. `BOOELUO_ACC_KEEP=1` leaves the project running after `run`.

**Isolated mode** (`make acceptance-isolated`, `BOOELUO_ACC_MODE=isolated`) is only for environments without container DNS or health check scheduling, such as rootless Podman without a systemd user session. It adds [compose.isolated.yaml](../tests/acceptance/compose.isolated.yaml): host networking with loopback-only ports, engine health checks removed and dependencies on `postgres`/`nats` relaxed to "started". The script then starts PostgreSQL and NATS first, waits with the same probes the health checks use (`pg_isready`, NATS `/healthz`), starts the rest and runs `/app -healthcheck` in every role container itself. Everything else, including the images, read-only roots and secrets, is the same. For example, with a separate Podman API socket and the standalone compose binary:

```bash
DOCKER_HOST=unix:///path/to/podman.sock BOOELUO_ACC_COMPOSE=docker-compose BOOELUO_ACC_PROJECT=booeluo-acc-mine make acceptance-isolated
```

**Fault injection** ([faults.sh](../tests/acceptance/faults.sh), `make test-acceptance`): builds the role binaries, starts a dedicated PostgreSQL and NATS container named `<name>-pg` and `<name>-nats` on loopback ports 55450 and 54240, and runs the scenarios of [faults_test.go](../tests/acceptance/faults_test.go) against real processes. Each scenario creates its own database and resets the JetStream streams; at the end exactly those two containers are removed with their anonymous volumes. They are never shared with `make test-integration` or `make test-e2e`. `RUN=<regexp>` selects scenarios, `BOOELUO_ACC_ENGINE` the container CLI (default `$(CONTAINER_ENGINE)`), `BOOELUO_ACC_KEEP=1` keeps the containers. With `BOOELUO_POSTGRES_SCHEMA=<schema>` every scenario runs in that schema instead of `public` (the roles inherit the variable, `migrate` runs with `-create-schema`, and the test reads the same schema).

```bash
BOOELUO_ACC_PROJECT=booeluo-acc-faults make test-acceptance
BOOELUO_ACC_PROJECT=booeluo-acc-faults make test-acceptance RUN='^TestAccNATSOutage$'
```

**Storage fault matrix** ([storage.sh](../tests/acceptance/storage.sh), `make test-storage-acceptance`, P1): the role binaries including worker-ingestion and worker-metadata as processes against `<name>-pg`, `<name>-nats` and a disposable Moebooru (Compose project `<name>`, image from `make booru-image`) behind an in-test Booru fault proxy; loopback ports 55460, 54250, 18310, 55461 and 18311. Scenarios and assertions: [tests/acceptance/STORAGE.md](../tests/acceptance/STORAGE.md); how to run: [testing.md](testing.md#storage-acceptance-p1).

```bash
make booru-image BOOELUO_MOEBOORU_IMAGE_TAG=<tag>
BOOELUO_ACC_PROJECT=booeluo-acc-storage BOOELUO_ACC_MOEBOORU_IMAGE_TAG=<tag> make test-storage-acceptance
```

## Recovery

If an accepted upload remains entirely `pending` with zero attempts, first check `GET /v1/system/health` using the admin token and confirm that coordinator and outbox have ready instances. The API can accept jobs when those roles are absent. Check the container list and coordinator/outbox logs (using the same Compose project and overlays as the deployment). For storage plans also verify Moebooru, ClamAV, ingestion and metadata; for semantic plans verify attributes, vision and embedding. A role with zero ready instances may be reported as `ok` when optional. Finish the full [installation sequence](installation.md#4-installation) if services were omitted. Do not re-upload an accepted job just to restart processing; the coordinator resumes persisted work. See [Processing](started.md#processing) for status and event commands.

What to do after common failures of a running stack. All of these keep the durable state in PostgreSQL; none of them needs deleting a volume.

- **A role crashed or was killed.** `restart: unless-stopped` restarts it. `GET /v1/system/health` shows the old instance as stale and the new one as ready. Work it held is recovered from the database: an expired worker lease is reclaimed by the coordinator and retried, an outbox claim expires after `outbox.claim_ttl` and the row is republished with the same message ID, an interrupted scheduling or acceptance transaction rolled back entirely. Clients replay requests with the same `Idempotency-Key` and get the existing job.
- **NATS was unavailable.** Jobs are still accepted and readable. Outbox rows stay pending with recorded attempts and backoff and are published when the broker returns (a row that exhausts `outbox.max_attempts` is marked dead and the coordinator redispatches the step within its redispatch budget); outbox and worker report unhealthy meanwhile and reconnect on their own (up to `nats.max_reconnects`, then they exit and are restarted).
- **PostgreSQL was unavailable.** Every role reports unhealthy and retries; nothing is acknowledged as done while the database is down. When it returns, interrupted attempts are reclaimed after their lease expires.
- **A job failed.** Inspect `GET /v1/jobs/<id>` (step error category and code) and retry it explicitly with `POST /v1/jobs/<id>/retry` once the cause is fixed. A storage job that is `uncertain` or `unresolved` is reconciled instead ([Reconciling uncertain or unresolved storage](#reconciling-uncertain-or-unresolved-storage)).
- **Moebooru was unavailable or worker-ingestion crashed mid-upload.** Uploads that had not been sent are retried with backoff; a send whose outcome is unknown is recorded as `uncertain` and reconciled by md5 lookup (and, after `booru.http.upload_timeout` + `ingestion.visibility_window`, a bounded tagless re-send) on later attempts. Staged originals are kept throughout.
- **Moebooru or PostgreSQL was unavailable during metadata acquisition, or worker-metadata crashed.** The metadata step is retried with backoff; an interrupted attempt's lease expires and the coordinator reclaims it, and a stale attempt cannot commit (fencing). Storage stays `stored` throughout; a step that exhausted its attempts leaves the metadata `failed` (an earlier snapshot stays readable) and is retried with `POST /v1/jobs/<id>/retry` or refreshed later. An unavailable or missing post is never taken as a deleted original.
- **Restarting everything.** `make compose-down` then `make compose-up` keeps all volumes; `migrate` runs again and is idempotent.

## Backup and restore

P1 B5. A coordinated, **quiesced** backup of one Compose installation, and a restore that only ever creates a **new** project. There is no point-in-time recovery, no continuous archiving and no zero-loss claim: a restore returns the installation to the **backup point**, and everything accepted after it is not in the backup. The tools are [deploy/backup/backup.sh](../deploy/backup/backup.sh) and [restore.sh](../deploy/backup/restore.sh), run through the Make targets below. The detailed reference (every backed-up part, quiesce internals, directory layout, manifest fields, restore steps, the drill) is [deploy/backup/README.md](../deploy/backup/README.md).

### What a complete backup is

A database dump alone is not a backup of an image collection. One backup holds, from one quiesced point: a `pg_dump -Fc` of **every** database on the bundled PostgreSQL servers (the Processing database with all its tables, including the storage tables of 0007 and the metadata snapshots of 0008, and the Moebooru database `moebooru` on `postgres-booru` or the shared `postgres`); a file copy of every project volume (Moebooru originals `moebooru-data`, retained uploads `staging`, any later volume); and a manifest with the row count and a content fingerprint of every table, the migrations, state summaries (jobs, steps, outbox, storage, metadata), a source-metadata summary, the image IDs and per-file sha256 sums. Secret files, the bootstrap state and local configuration go into a **separate** bundle that is never stored with the data. JetStream (`nats-data`) is not backed up: PostgreSQL is the source of truth, `migrate -provision-nats` re-creates streams and consumers on the restored stack, pending outbox rows are republished and a dispatch that existed only in the old broker is redispatched by the coordinator (after `coordinator.stale_dispatch_after`, default 15m; one use of the redispatch budget).

### Quiesce and downtime

`make backup` stops `api` first (no uploads, no staging writes), waits until no step is running and no outbox row is pending (`BACKUP_DRAIN_TIMEOUT`, default 120s; a timeout is recorded, `BACKUP_REQUIRE_DRAINED=1` aborts instead), then stops **every** other long-running role that is running — coordinator, outbox, worker-embedding and the opt-in `worker-ingestion` and `worker-metadata` (generic: any service that is not infrastructure, Moebooru or a one-shot) — then `moebooru`. A role that was not running is recorded as such and left alone. PostgreSQL and NATS keep running while the databases are dumped and the volumes copied; afterwards exactly the stopped containers are started again (also when the backup fails). The manifest lists what was stopped (`quiesce.stopped`) and what was not running (`quiesce.not_running`). Uploads are refused for the whole window (drain plus copy).

### Taking a backup

```bash
export BACKUP_DIR=/srv/backup/booeluo                    # private, outside the repository
export BACKUP_SECRETS_OUT=/srv/backup-secrets/booeluo    # private, NOT inside BACKUP_DIR (other media)
make backup CHECK=1                                      # what would be stopped and copied (read-only)
make backup                                              # prints the directory …/bk-<UTC time>-<random> and the backup digest
make backup-secrets BACKUP_ID=bk-…                       # separate secrets/config bundle, paired by id
make backup-verify BACKUP_PATH=$BACKUP_DIR/bk-… BACKUP_EXPECT_SHA256=<digest>
```

`BACKUP_PROJECT` defaults to `COMPOSE_PROJECT_NAME`, else `booeluo`. Both tools refuse output directories inside the repository and a secrets directory inside `BACKUP_DIR`. A directory they create is mode 0700, every file 0600; an existing parent directory is not changed. Secret values are never printed.

- **Record the backup digest out of band.** `make backup` prints `backup digest (sha256 of SHA256SUMS…)`. `SHA256SUMS` covers `manifest.json` and every dump and archive, so this one value pins the whole backup. Keep it somewhere other than the backup medium (a ticket, a password manager). Without it, the checksums inside the directory only detect accidental damage, not a deliberate rewrite, and the restore has to trust the directory as it is.
- **AI files are not in either artifact.** The secrets bundle copies the files directly inside the secrets directory, `.env`, `deploy/compose.override.yaml`, `deploy/config/booeluo.local.yaml` and the bootstrap state. It does **not** include the provider key directory `deploy/secrets/ai/` or the provider file `deploy/config/providers.yaml`. Keep your own protected copy of the provider file, and keep the provider keys in your password manager (or issue new ones after a restore). The budget ledger, the registered profiles and the vectors are tables of the Processing database and are part of the data backup.
- **Protect both artifacts.** The data backup contains the private images and the Moebooru database (user password hashes and the service account's API key). The secrets bundle contains every password and token. Neither is encrypted by these tools: encrypt them (e.g. `gpg --encrypt`) and store them apart.

### Restoring (into a new project only)

```bash
export COMPOSE_PROJECT_NAME=booeluo-restore1            # NEW project
export BOOELUO_SECRETS_DIR=/srv/restore1/secrets BOOELUO_BOOTSTRAP_STATE=/srv/restore1/bootstrap-state
export BOOELUO_API_HOST_PORT=18080 BOOELUO_POSTGRES_HOST_PORT=15432 BOOELUO_NATS_HOST_PORT=14222 \
       BOOELUO_BOORU_POSTGRES_HOST_PORT=15433           # two-server backups only
make restore CHECK=1 BACKUP_PATH=$BACKUP_DIR/bk-… BACKUP_EXPECT_SHA256=<digest> \
                    RESTORE_SECRETS=$BACKUP_SECRETS_OUT/bk-…-secrets.tar
make restore        BACKUP_PATH=$BACKUP_DIR/bk-… BACKUP_EXPECT_SHA256=<digest> \
                    RESTORE_SECRETS=$BACKUP_SECRETS_OUT/bk-…-secrets.tar
make restore-verify BACKUP_PATH=$BACKUP_DIR/bk-…
```

**Refused** (exit 3, nothing changed): the default project `booeluo`; the backup's source project; any project that already has containers, volumes or networks (including a project restored earlier); an existing or non-empty secrets directory or state file, and the repository's `deploy/secrets`; a missing, default (8080, 5432, 5433, 4222, 3000) or busy host port; a backup that fails its checksums or does not match `BACKUP_EXPECT_SHA256`; a manifest with invalid database, owner, schema, volume or path names; a backup directory that contains anything but regular files; a secrets bundle with a member that is not a regular file or directory (symbolic or hard links, devices) or that has an absolute or `..` path; a backup of an external broker; and a backup whose `localhost/` images are not present locally. The restore never builds or pulls: build the recorded git SHA first. The restore runs `pg_restore` as the superuser of the **new** project's own server only, and the source installation is never touched. Restoring over a running collection is not possible with these tools. Replacing a production installation is a manual decision you make after a verified restore.

The restore does **not** inherit this checkout's local Compose context. `deploy/compose.override.yaml` and the root `.env` are ignored by the restore runtime (Compose and its internal Make calls select an explicit, empty env file and only `deploy/compose.yaml` + `deploy/compose.booru.yaml`), so pass what the restored stack needs as `BOOELUO_*` variables, e.g. `BOOELUO_CONFIG_FILE` if the source used a custom configuration (its copy is in the secrets bundle under `config/`).

`restore` copies the secret files, runs `make bootstrap` with the backup's topology on new volumes (provisioning the Processing roles), `make booru-provision` (Moebooru roles and database; only when the backup has the Booru), `pg_restore --single-transaction` of every database and extracts every volume. Then, **before anything writes**, it compares the row count and content fingerprint of every table of every database, all migrations and the sha256 list of every volume with the manifest, and stops on any difference. Only after that does it start the services that were running at the backup point (`migrate` re-provisions JetStream). `restore-verify` (read-only, re-runnable) checks the running project: migrations; for every `stored` asset revision its post, md5 and original sha256 in Moebooru; every `booru_posts` row has its post; every retained staged input with its hash; the source metadata (`booru_posts.current_metadata_version` is each post's newest snapshot, every available `asset_metadata` row has its snapshot, the summary and the metadata tables against the backup point); `processing-db-check` and `booru-check`; JetStream; every service healthy. A backup without the Booru (e.g. a P0 installation) is restored and verified without the Moebooru parts. Choose restore ports outside the kernel's ephemeral range when possible: a port inside it can be taken by an outgoing connection between the check and the start. If that happens, remove the half-created project with `podman compose -p <project> down -v` and retry with other ports.

After a restore, services that were stopped at the backup point are not started. Old role instances appear as stale in `GET /v1/system/health` until the heartbeat retention removes them. Set `BOOELUO_COORDINATOR_STALE_DISPATCH_AFTER` (minimum 30s) on the restored stack if jobs that were queued at the backup point should be redispatched sooner than after 15 minutes.

**Verified** by the drill [tests/backup/drill.sh](../tests/backup/drill.sh) (`POSTGRES_INSTANCES=2` and `=1`, one bundled NATS, rootless Podman). Its source collection has stored, transformed, unresolved and pending uploads and a `p1-storage-v2` job whose metadata reached version 2 through a Moebooru tag edit and an explicit refresh. After the restore into a new project, the drill checks that table contents, metadata versions and digests, `asset_metadata` states, `current_metadata_version`, storage, job, step and event state, posts and files are identical to the backup point. It also refreshes to metadata version 3 and stores new images on the restored stack. Not verified: an external PostgreSQL server, an external broker or an external Moebooru (back those up with their own tools, in the same quiesce order); a non-`public` Processing schema; a different host, engine or PostgreSQL major version. See the reference for the full list of limitations.

## Upgrading from P0

How to move a running P0 installation (the stack built from the P0 sources, images `localhost/booeluo/processing-*:0.1.0-p0`, schema migrations 0001–0006, every role logging in as the PostgreSQL superuser `booeluo_processing`) to this version in place. Your data stays where it is. The procedure was exercised on a disposable copy of a P0 install with fixture and upload jobs and their embeddings. Afterwards the P0 data was unchanged (jobs, steps, events, assets, embeddings), P0 jobs and idempotency replays still worked, and a `p1-storage-v2` upload was stored in Moebooru with its metadata.

**Point of no return.** Everything up to and including step 5 can be undone by checking out the P0 commit again and starting it: P0 images keep working after the adoption, because they log in as the superuser. Step 6 runs migrations 0007, 0008 and 0009. After that the P0 binaries refuse the database (`schema is incompatible: database has migration 0009_staging_principal_quota unknown to this binary`), and the only way back is the backup from step 2 (see [Rollback](#rollback)).

`make booru-image` (step 7) builds the Moebooru image under its default tag unless `BOOELUO_MOEBOORU_IMAGE_TAG` is set; `make bootstrap` (step 5) may recreate a bundled server container with the new definition (same volume).

1. **Prepare the new version in a separate directory; do not change the running checkout yet.** The P0 containers bind-mount `deploy/config/` of the checkout they were started from, and any restart of a P0 role (the backup in step 2 restarts them, and so does a host reboot) reads that file again. The new configuration has sections the P0 binaries refuse (`field ingestion not found in type config.Config` and similar), so updating the running checkout in place first leaves the P0 roles crash-looping until step 6. Instead:

   ```bash
   P0=/path/to/p0-checkout                                      # where the P0 stack was started; note its commit for a rollback
   git -C "$P0" fetch && git -C "$P0" worktree add "$P0-p1" <new version>   # or a separate clone
   cd "$P0-p1"
   ```

   For a non-default project or ports, export `COMPOSE_PROJECT_NAME` and the `BOOELUO_*_HOST_PORT` variables of the P0 stack in every following step.
2. **Back up** the running P0 stack with this version's tools, from the new directory, pointing at the P0 secrets (they work on a P0 installation; no Moebooru needed):

   ```bash
   make backup BACKUP_DIR=/srv/backup/booeluo BOOELUO_SECRETS_DIR="$P0/deploy/secrets"   # note the printed directory and backup digest
   make backup-secrets BACKUP_ID=bk-… BACKUP_DIR=/srv/backup/booeluo BACKUP_SECRETS_OUT=/srv/backup-secrets/booeluo BOOELUO_SECRETS_DIR="$P0/deploy/secrets"
   make backup-verify BACKUP_PATH=/srv/backup/booeluo/bk-… BACKUP_EXPECT_SHA256=<digest>
   ```

   The P0 roles are stopped for the drain and copy and started again afterwards (`podman start` of the existing containers, so they keep the P0 checkout's configuration).
3. **Keep the P0 images.** The default image tag is still `0.1.0-p0` (`BOOELUO_IMAGE_TAG`), so `make compose-up` would build the new version **under the same tag** and overwrite the only P0 images. Choose a new tag for every following step, e.g. `export BOOELUO_IMAGE_TAG=0.2.0-p1` (or put it into `.env`), or retag the P0 images first (`podman tag localhost/booeluo/processing-<role>:0.1.0-p0 localhost/booeluo/processing-<role>:p0-rollback` for each of the five roles).
4. **Stop the P0 roles; keep PostgreSQL and NATS running; then update the checkout.** Stop the role containers directly (with the `unless-stopped` restart policy, `podman compose stop` did not reliably stop a role that was restarting):

   ```bash
   for r in api coordinator outbox worker-embedding; do podman stop "${COMPOSE_PROJECT_NAME:-booeluo}-$r-1"; done
   git -C "$P0" checkout <new version>                          # deploy/secrets/ is git-ignored and stays as it is
   cd "$P0" && git worktree remove "$P0-p1"               # the temporary directory is no longer needed
   ```

   Run every following step in the P0 checkout, now at the new version.

5. **Secrets, topology and roles.**

   ```bash
   make secrets-init                                            # adds postgres_migrator_password, postgres_app_password (add-only)
   make bootstrap-plan                                          # adopts the existing volumes (1 PostgreSQL, 1 NATS)
   make bootstrap                                               # records deploy/.bootstrap-state; never provisions on an existing volume
   make processing-db-provision ADOPT_OWNER=booeluo_processing  # creates the roles, moves ownership to booeluo_migrator
   make processing-db-check
   ```

   `make bootstrap` brings the bundled servers up with the new service definitions; it may recreate the `nats` container (same volume; it did in one exercise and not in another) and keeps `postgres` running. Without the adoption, `make compose-up` refuses at its preflight and changes nothing ([Adopting an existing installation](#adopting-an-existing-installation)).
6. **Start the new version** (point of no return):

   ```bash
   make compose-up
   ```

   `migrate` runs as `booeluo_migrator`, applies 0007 (storage), 0008 (source metadata) and 0009 (index for the per-principal staging quota), keeps the existing JetStream streams and adds the consumers of the new workers (`-provision-nats`). The roles connect as `booeluo_app`. Check:

   ```bash
   curl -s http://127.0.0.1:8080/v1/system/health -H "Authorization: Bearer $(cat deploy/secrets/api_admin_token)" | jq .status   # "ok"
   ```

   Existing jobs are readable with their results, P0-style jobs (`POST /v1/jobs`, plain `POST /v1/uploads`, default plan `p0-embedding-v1`) keep working, and replaying a P0 `Idempotency-Key` returns the existing job.
7. **Opt in to the Booru and the P1 workers** (optional; P0 behavior is unchanged without them). See [booru.md](booru.md#quick-start-local):

   ```bash
   make booru-plan && make booru-secrets-init && make booru-image
   make booru-provision          # database moebooru and its roles on the shared postgres server
   make booru-up
   make ingestion-up             # worker-ingestion (profile ingestion)
   make metadata-up              # worker-metadata (profile metadata)
   ```

   Then `POST /v1/uploads?plan=p1-storage-v2` stores the image in Moebooru and records its source metadata. Earlier P0 jobs get no storage or metadata (their `storage` and `metadata` stay `null`), and nothing is uploaded to the Booru retroactively. A separate Booru server (`POSTGRES_INSTANCES=2`) is a topology change of an existing installation (`BOOTSTRAP_TRANSITION=1`, [Bootstrap](#bootstrap)) and was not part of the exercise.
8. **Take a new backup** of the upgraded installation. Backups taken before the upgrade restore the P0 state only.

### Rollback

- **Before step 6:** stop the new containers, check out the P0 commit and start it with the P0 images (`BOOELUO_IMAGE_TAG` pointing at them; `make compose-up` of the P0 checkout). The adoption, the extra roles and secrets and `deploy/.bootstrap-state` do not disturb P0 (it logs in as the superuser and ignores them). Verified with the P0 images on an adopted, unmigrated database: existing and new jobs succeed.
- **After step 6:** the P0 images refuse the migrated schema, and the migrations have no down steps. Restore the step-2 backup into a **new** project with this version's tools, without starting it, and then start that project from the P0 checkout:

  ```bash
  export COMPOSE_PROJECT_NAME=booeluo-p0back BOOELUO_SECRETS_DIR=/srv/p0back/secrets BOOELUO_BOOTSTRAP_STATE=/srv/p0back/state \
         BOOELUO_API_HOST_PORT=18080 BOOELUO_POSTGRES_HOST_PORT=15432 BOOELUO_NATS_HOST_PORT=14222
  make restore BACKUP_PATH=/srv/backup/booeluo/bk-… BACKUP_EXPECT_SHA256=<digest> \
       RESTORE_SECRETS=/srv/backup-secrets/booeluo/bk-…-secrets.tar RESTORE_START=0
  # in the P0 checkout (its deploy/secrets holds the same secret values), with the P0 image tag:
  COMPOSE_PROJECT_NAME=booeluo-p0back BOOELUO_IMAGE_TAG=0.1.0-p0 BOOELUO_API_HOST_PORT=18080 \
    BOOELUO_POSTGRES_HOST_PORT=15432 BOOELUO_NATS_HOST_PORT=14222 make compose-up
  ```

  Verified: the restored P0 project had the same jobs, steps, assets and embeddings as before the upgrade and processed new jobs. Everything accepted after the backup point is not in it (uploads, Moebooru posts, metadata). Switching clients back to it, and retiring the upgraded project, is your decision.
- The P0 images must still exist (step 3). Without them, build the P0 commit under its own tag first; the restore never builds.

## Known limits

- Every role runs as a single replica. Multiple coordinators or outbox publishers are safe by design and tested, but multi-host operation and high availability are not claimed. Scaling the api would additionally need shared staging storage.
- Each `/metrics` scrape runs exact `GROUP BY` counts over `jobs`, `job_steps` and `outbox`. It is admin-only and bounded by `api.request_timeout`, but scrape it at a modest interval.
- `/health/ready` is unauthenticated. Its checks (including a PostgreSQL query) run at most once per second per role: the report is cached for one second, so frequent probes reuse it instead of hitting the database. It is reachable wherever the ingress is reachable; mTLS still requires a client certificate.
- The system health view is only as current as the heartbeats: a role's state is up to `health.heartbeat_interval` old, and an instance that cannot reach PostgreSQL can only be seen as stale, not with its failing checks (those are in its log and on its `/health/ready`).
- An admin listing filtered by `state` across all principals has no matching index and scans `jobs` by creation time.
- Authentication attempts are not rate limited.
- There is no automatic retention for job events or results.
- The staging volume has no size limit of its own; `api.uploads.quota_bytes` must stay below the free space of its file system. Storage-plan uploads that are transformed or unresolved stay in it until a retention policy releases them or an operator resolves them ([Staging retention](#staging-retention)).
- Storage ingestion makes no exactly-once claim: Moebooru has no idempotency key, so a lost response is resolved by md5 lookup and a bounded tagless re-send (see [booru.md](booru.md#retries-and-reconciliation)). worker-ingestion runs as a single replica.
- Source metadata is refreshed only on request (no polling, no watchdog). Tag types are passed through as Moebooru reports them, from its cache, so a recent type change may show up to a day late. A post replaced in Moebooru (different MD5) is recorded as `content_conflict` and not handled further: content replacement is deferred beyond P1 B4. worker-metadata runs as a single replica.
- External PostgreSQL and NATS (including provisioning the database roles on the external server with `make processing-db-provision`) are exercised by the topology matrix ([acceptance.md](acceptance.md#p1-topology-matrix)); TLS to them is exercised only by the host-process TLS/auth runner, not with the role containers and the TLS overlay.
- Database password rotation is manual ([Rotating database passwords](#rotating-database-passwords)).
- Backups are full, quiesced copies with upload downtime: no point-in-time recovery, no incremental backups, no retention or rotation, and only bundled servers ([Backup and restore](#backup-and-restore)). Schema migrations have no down steps; going back to an earlier version after its migrations ran means restoring a backup ([Upgrading from P0](#upgrading-from-p0)).

## Automatic writeback upgrade and recovery

Follow [Automatic tag writeback](writeback.md) for a non-destructive upgrade. Do not reset volumes or bypass the guard to recover a blocked request. The global switch is durable and changing the settings revision invalidates older unsent work.

## SELinux

Docker and Podman use the same local Compose model. File-backed Compose
secrets are individually mounted read-only. The Compose secret `mode`, `uid`
and `gid` fields do not reliably change file-backed source permissions.
`deploy/secret-files.sh` prepares managed local credentials: private parent
0700, ordinary files normally 0644 (or 0444), no symlinks, no empty files, no
secret values in output. Existing credentials are not overwritten or made
more permissive. New files are published add-only. On Enforcing or Permissive
SELinux hosts the individual files receive the shared `container_file_t:s0`
label; no recursive relabel of the entire secrets directory is required.

For ordinary mounts, `deploy/bind-files.sh` now inspects the effective Compose
model and prepares the built-in shared read-only sources before bootstrap,
provisioning and role startup. This covers NATS, Processing and Moebooru
configuration, PostgreSQL provisioning scripts, fixtures, ClamAV and the
default AI provider file and key directory. On SELinux hosts, relying on
Compose alone can leave a long-form bind labeled `user_home_t` (see
[Compose issue #13396](https://github.com/docker/compose/issues/13396)).
The helper checks the resulting `container_file_t:s0` label; it does not
read the contents of keys, change DAC permissions or follow symlinks.
Only exact built-in checkout paths qualify for automatic labeling, with
ordinary files/directories checked individually; a custom source is reported
but left unchanged. This is local-host preparation, not remote-daemon support.
`make install CHECK=1` (and compatibility diagnostics `doctor` / `install-plan`) remains read-only.

From the repository root (with the same engine and absolute custom secrets
path as the installation):

```bash
# If the current user is permitted to set the file labels:
make deployment-prepare
# Explicit alternative when host SELinux policy requires sudo for chcon:
BOOELUO_SELINUX_SUDO=1 make deployment-prepare
```

The opt-in elevates only the targeted `chcon` command, not Make, the engine,
other shell commands or the entire repository. `make deployment-prepare`
prepares both managed secrets and the built-in mounts selected by the library
and enabled AI models. Run it after creating/replacing the selected files,
including provider configuration and keys if AI is enabled. The secret directory must be
private and dedicated to this project. A custom mount/secret source defined
in an override is the operator's responsibility; do not relabel system
paths, a home directory, or unrelated service credentials. On SELinux hosts
copy non-dedicated TLS/config/credential material into a dedicated directory
first. The managed ordinary host binds use `bind.selinux: z` and
`create_host_path: false` (shared label, read-only, no silent directory
creation); named volumes and per-role secret authorization are unchanged.
Existing `compose.override.yaml` is never rewritten: merge `:ro,z` or the
long-form `bind.selinux: z` into only dedicated bind entries if needed. Direct
Compose invocations bypass the Makefile preparation; prepare files first.
For acceptance scripts with separately generated credentials, see Testing.

After a host reboot, an engine's restart policy can start ClamAV before
the host bind preparation has run. A scanner that failed to open
`/etc/clamav/clamd.conf` or `/etc/clamav/freshclam.conf` can remain running but
unhealthy even after the host labels have been repaired. This error alone
does not distinguish access failure from invalid configuration; a reboot
does not normally erase SELinux labels.

`make up` (through `ingestion-up`) prepares the managed binds and secrets first.
Label mismatches identify the host path, actual context and expected shared
context. If the selected Compose project's single scanner is already
running and unhealthy, or becomes unhealthy during a failed ingestion
startup, the startup helper attempts one targeted
`up --no-deps --force-recreate --wait` for ClamAV, then completes the normal
ingestion startup. The named signature database volume, other services and
credentials are not removed. Healthy scanners are not forcibly recreated;
unrelated startup failures are not retried. Recovery failure returns
nonzero, with no automatic loop or malware-scanning bypass. Custom mounts
remain operator-managed. If explicit sudo authorization is required for
the existing label preparation, use the same engine as the installation:

```bash
BOOELUO_SELINUX_SUDO=1 make up CONTAINER_ENGINE=docker
make logs SERVICE=clamav CONTAINER_ENGINE=docker
make verify CONTAINER_ENGINE=docker
```

Use the configured engine instead of Docker for a Podman installation.
Inspect AVC records and actual file permissions if preparation or recovery
fails; do not assume the scanner error proves SELinux was responsible.

If a container says `Permission denied`, inspect the actual host mount path,
file permissions and security context without printing a secret:

```bash
ENGINE=$(make -s --no-print-directory container-engine) || exit 1
$ENGINE logs --tail 100 booeluo-postgres-1
$ENGINE logs --tail 100 booeluo-nats-1
$ENGINE inspect booeluo-nats-1 --format '{{json .Mounts}}'
stat -c '%a %U:%G %C %n' deploy/nats/nats-server.conf
stat -c '%a %U:%G %C %n' "${BOOELUO_SECRETS_DIR:-deploy/secrets}/postgres_password"
getenforce
sudo ausearch -m AVC,USER_AVC -ts recent
```

Do not disable SELinux, use privileged containers, add a blanket policy
exception, or chmod a secrets directory to 777. Replaced files can acquire
a new label; run preparation again. `chcon` is a local label change, not a
persistent policy rule. A deployment administrator may set persistent file
contexts for the dedicated mounts using `semanage fcontext`/`restorecon`
under their distribution's policy. Remote daemons and non-local filesystems
are not automatically relabeled by the local host helper.

## Interrupted first bootstrap

Use this only for a failed **initial** bootstrap, with no state file and no
active application workload. The `bootstrap-plan` must match the intended
engine, project, counts, credentials and volume topology. Fix the original
failure first (e.g. the SELinux label), and keep the original credentials.
Continue with the same engine in `.env` or the explicit shell/Make override used for the initial bootstrap; do not change engines during recovery.

```bash
make bootstrap-plan POSTGRES_INSTANCES=1 NATS_INSTANCES=1
# After reviewing the plan and quiescing this test/initial deployment:
make bootstrap-recover POSTGRES_INSTANCES=1 NATS_INSTANCES=1
```

Use your actual counts, not necessarily 1/1. Recovery is explicit: it uses
`up --force-recreate --no-deps --wait` only on selected local PostgreSQL/NATS
services, keeps named volumes, and runs idempotent Processing role
provisioning against the local PostgreSQL service if selected. It forces
empty `PROVISION_ADOPT_OWNER`; it never adopts an old schema owner or
provisions external PostgreSQL. It writes the topology state only after
health and provisioning succeed. Normal bootstrap continues to refuse
implicit provisioning of a pre-existing volume. If topology is inconsistent
(e.g. a second database volume is missing), do not use the transition flag
just to bypass recovery; review the topology/backup with the administrator.
If state already exists, recovery refuses. Use the recorded topology and
normal operational restart/provisioning procedures instead.

After recovery, continue the regular installation; no `down -v`, volume
removal, fresh password generation for existing servers or re-bootstrap of
an established deployment is required. If health still fails, inspect logs
rather than repeatedly restarting without fixing the cause.

References: [Compose bind syntax](https://docs.docker.com/reference/compose-file/services/#volumes), [Compose secrets](https://docs.docker.com/compose/how-tos/use-secrets/), [Podman volume labels](https://docs.podman.io/en/latest/markdown/podman-run.1.html).


## Deployment validation and lifecycle

The selected Docker/Podman engine and effective Compose provider/model are
checked before deployment and container-management operations. The Go build
image is pinned to the version in go.mod; a host Go installation is required
for developer checks, not normal container deployments. The gate reports
stable step IDs, failures and blocked dependencies without dumping secrets or
the rendered Compose model. It is not evidence of real container readiness.

Run the same static/engine checks without applying changes:

```bash
make install CHECK=1
make install RESUME=1 CHECK=1   # only for an incomplete installer journal
make up CHECK=1
make ai-up CHECK=1
make ai-up INIT_KEY=1 CHECK=1   # only for explicit first enable
make redeploy CHECK=1
make restart SERVICE=api CHECK=1
make down CHECK=1
```

Bootstrap resolves and validates the requested PostgreSQL/NATS counts and
profiles before running the common gate. `make bootstrap CHECK=1` and
`make bootstrap-recover CHECK=1` validate that exact plan, including the
recovery guard, without applying it.

CHECK=1 must be used with an explicitly supported target. It cannot create
containers, pull/build images, initialize credentials or journals, run migrations
or perform a live smoke test. Backup/restore CHECK=1 reuses their read-only planners,
which may query the running database or inspect backup archives without applying changes. An unsupported goal is rejected, including mixed goals.
Normal deployment still runs the existing database, credential, AI and
health/readiness gates. Static checks cannot prove ports, external service
connectivity, live DNS or mount permissions; use the isolated
test-deployment-live / test-deployment-stack and make verify separately.

```bash
make help
make status
make status FORMAT=json
make logs SERVICE=api
make stats
make stop SERVICE=worker-embedding
make start SERVICE=worker-embedding
make restart SERVICE=api
make redeploy
```

`make help-advanced` lists component, deep diagnostic, compatibility and recovery targets. `install-plan`, `bootstrap-plan`, `backup-plan`, `restore-plan` and `ai-managed-key-init-existing` remain available to existing scripts; prefer the unified public commands in new operator instructions. `make ai-check` is a deep one-shot diagnostic which can build an image and create a temporary container, unlike static `make ai-up CHECK=1`.

Start/stop and targeted restart select only existing long-running project
services, never one-shot provisioning or migration services. Disabled semantic
workers are excluded from start/restart; use up to apply configuration changes
rather than restarting a container with old settings. Rebuild and redeploy
are whole-library operations and reject SERVICE. The previous
whole-library restart behavior is retained. Rebuild builds images without
restarting containers; redeploy rebuilds then uses the guarded down/up path,
preserving data. Git checkout/fetch is an explicit separate step. For a reviewed compatible fast-forward, use `git pull --ff-only`, `make redeploy`, `make verify`. A full image sync or schema/cross-version upgrade instead requires verified backup, image/release review and drain. Run `make sync CHECK=1` to list selected upstream image references, then `make sync SYNC_CONFIRM=1`. Pull and build complete before downtime. The runtime images remain digest-pinned (ClamAV, selected bundled PostgreSQL/pgvector and NATS); new versions require reviewed pin changes in the checkout. Sync does not pull local-only Moebooru/Processing images, update external servers, change tags to latest, or refresh the ClamAV signature database manually (FreshClam manages that separately). The legacy upgrade target remains a deprecated alias. These update commands and restart reject nonzero import policies; a first import may be requested separately after startup. No YAML-to-existing-Registry synchronization is supported. Never use a different engine/context to manage the same
installation. A failed deployment is not automatically rolled back or
cleaned up; inspect status/logs and recover according to the existing guide.

Destructive reset/cleanup are deliberately plan-only pending dedicated
backup/restore and deletion acceptance; make reset CHECK=1 and
make cleanup CHECK=1 list configured volumes and project containers without
deleting anything. The apply commands fail closed. Do not use a global prune
or remove external/shared storage. Existing backup/restore procedures remain
the authoritative data-protection paths.
