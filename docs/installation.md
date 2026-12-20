# Installation

Install and configure booeluo with Docker or Podman. This `dev` guide covers the current alpha development preview, including permanent image storage and the AI-enabled v6 pipeline. The reviewed `main` baseline (`v0.1.0-alpha.1`) has its own installation guide. Neither is a production-stable release. For an existing installation, read [Upgrades and backups](#upgrades-and-backups) first.

## 1. Requirements

- Linux x86_64, approximately 8 GB of RAM or more, and sufficient disk space for images and containers.
- One of: Docker with Docker Compose v2.20.2+ and Buildx; Podman with Docker Compose v2.20.2+ as its external provider; or local rootless Podman with native `podman-compose` v1.6.0+ and Python 3 (PyYAML and python-dotenv available to `python3`). The native adapter is a development compatibility candidate; see [Acceptance](acceptance.md#native-compose-provider-compatibility) for evidence.
- Git, GNU Make, Bash 4+, curl, jq, OpenSSL, GNU coreutils, util-linux (`flock`) and vi. The API examples in [Getting Started](started.md) additionally use file; use curl 7.76 or later for `--fail-with-body`. The lifecycle commands use jq to inspect the effective Compose model without printing it.

Caddy, PostgreSQL, NATS JetStream and Moebooru are provided by the container stack. A separate database installation, Go and frontend build tools are not required for this guide. Python is required only for the native Podman Compose adapter (and developer tests).

By default, Caddy serves the API at `http://127.0.0.1:8080` on this host only.
To connect from another device, follow [HTTPS on a LAN](#https-on-a-lan).
Caddy manages the certificates and forwards requests to the private Go API.

## 2. Download

```bash
git clone -b dev https://github.com/sukanemoero/booeluo.git
cd booeluo
```

Choose one engine/provider pair for this deployment. The deployment CI matrix includes all three combinations. The Makefile defaults to Podman and `COMPOSE_PROVIDER=auto`. A Make command-line assignment overrides the shell, which overrides `.env`. No repeated shell export or change to global Podman configuration is required when the provider is selected explicitly.

<a id="3-create-local-configuration-files"></a>
<a id="step-2-choose-your-settings"></a>

Create local configuration files:

```bash
# Fresh installation only (for an existing library migrate its settings below).
cp -n .env.example .env
cp -n deploy/config/booeluo.compose.yaml deploy/config/booeluo.local.yaml
```

For an existing library created before the dotenv move, preserve the original
settings: from the repository root, use `cp -n deploy/.env .env` if the root
file does not yet exist. If it already exists, review and merge settings
manually. Make and the Compose adapter ignore `deploy/.env` unconditionally;
there is no fallback, warning or conflict error. Do not recreate a library
or switch its container engine because the old settings are no longer read.
Only the dotenv location changes: relative bind paths still resolve against
`deploy/`, and project names, volumes and secret paths are unchanged.

Edit the root `.env` and select exactly one pair:

| Engine | Provider | Local settings |
|---|---|---|
| Docker | Docker Compose | `CONTAINER_ENGINE=docker`, `COMPOSE_PROVIDER=docker-compose` |
| Podman | Docker Compose | `CONTAINER_ENGINE=podman`, `COMPOSE_PROVIDER=docker-compose` |
| Podman | native podman-compose | `CONTAINER_ENGINE=podman`, `COMPOSE_PROVIDER=podman-compose` |

For native Podman, install podman-compose 1.6.0 or newer and make sure the provider executable is on PATH. Install PyYAML and python-dotenv using your distribution's packages or a virtual environment that supplies both `python3` and `podman-compose`. Docker Compose is not required for this pair. For example:

~~~dotenv
CONTAINER_ENGINE=podman
COMPOSE_PROVIDER=podman-compose
~~~

`COMPOSE_PROVIDER=auto` preserves the engine's normal provider discovery (including the existing `PODMAN_COMPOSE_PROVIDER` override for Podman); explicit selection applies to booeluo's own Compose calls. Docker cannot use native podman-compose. Preserve the engine **and provider** used by an existing library. Unset conflicting shell overrides (`unset CONTAINER_ENGINE COMPOSE_PROVIDER`) when using the file settings.

Run the remaining commands from the repository root. Preserve existing local configuration. With rootless Podman, use a normal logged-in systemd user session rather than mixing rootless and sudo commands. Verify the selected engine before creating data. Use `make install CHECK=1` after configuring the deployment to validate the complete fresh-install plan. `make doctor` remains an optional advanced diagnostic, not a required installation step. Deployment targets also run the mandatory preflight automatically. See [Deployment validation and lifecycle](operations.md#deployment-validation-and-lifecycle).

Optional engine diagnostics (the standard installer checks these automatically):

```bash
ENGINE=$(make -s --no-print-directory container-engine) || exit 1
"$ENGINE" info >/dev/null
make compose-provider
# make install CHECK=1 also validates the selected provider capabilities.
# Docker only: verify the builder used by make booru-image.
if [ "$ENGINE" = docker ]; then docker buildx version; fi
```

Do not switch an existing deployment's engine or provider merely by changing these settings. New installation journals record the resolved provider family; a mismatch is refused. Older journals without a provider field are treated as Docker Compose installations. Use a reviewed migration procedure and verified backup before changing either component.

The shared deployment adapter preserves the Docker Compose path and normalizes native podman-compose's rendered YAML into the internal JSON inspection contract. Native startup explicitly orders dependencies and verifies each service's readiness or successful one-shot exit. To bridge native 1.6.0's null-to-scalar environment merge restriction for the shipped Managed and legacy-superuser overlays, the adapter may create a mode-0600, unexpanded temporary sibling of the base Compose file in `deploy/`. It removes the copy after the command, leaves the tracked YAML and dotenv unchanged, and retains the original relative path base and the overlay's actual setting. The checkout must be writable for these native commands; normal CHECK never starts a container or writes installation state. It also adapts status and stop/start operations; normal down keeps every named volume. The native candidate targets the bundled, local, single-host library with the documented Compose files, not arbitrary Compose extensions, external/remote engines, or every advanced developer acceptance runner. Use `make install CHECK=1` to check the selected configuration before applying; it does not build, start or initialize resources. Relative application bind paths are resolved against the Compose project directory. For native inspection the adapter resolves bare service environment names from the selected dotenv and shell (shell wins), matching the provider's runtime environment; use `KEY=value` assignments rather than bare dotenv declarations.

On SELinux hosts keep Enforcing enabled. The deployment commands explicitly prepare and verify individual file-backed secrets and the built-in shared read-only bind sources before startup, rather than relying on Compose to apply the labels. If the normal user cannot set the labels, explicitly allow only the labeling command to use sudo in your shell:

```bash
export BOOELUO_SELINUX_SUDO=1
```

Never run the entire Makefile under sudo. See [SELinux](operations.md#selinux) for custom mounts and existing credentials.

## 3. Configuration

Change only the settings relevant to your installation. The examples below are excerpts to merge into the existing files, except for the complete provider file.

| File | Purpose |
|---|---|
| `.env` | Deployment switches, published ports and configuration paths |
| `deploy/config/booeluo.local.yaml` | Application and service connections |
| `deploy/config/providers.yaml` | AI connections, models and budgets |
| `deploy/compose.override.yaml` | Optional custom container mounts |
| `deploy/secrets/` | Passwords, API tokens and provider keys |

### Environment variables

```bash
vi .env
```

```dotenv
# Keep the engine/provider pair selected in section 2.
# CONTAINER_ENGINE and COMPOSE_PROVIDER already set above.
BOOELUO_CONFIG_FILE=./config/booeluo.local.yaml

# Published ports (loopback by default; only HTTPS ingress can bind a LAN IP)
BOOELUO_API_HOST_PORT=8080
BOOELUO_POSTGRES_HOST_PORT=5432
BOOELUO_NATS_HOST_PORT=4222

# For a separate bundled Moebooru PostgreSQL server
#BOOELUO_BOORU_POSTGRES_HOST_PORT=5433

```

Choose AI settings in [AI configuration and lifecycle](#ai-providers). Existing `.env` files are preserved by `cp -n`.

Relative Compose paths are resolved against `deploy/`. See [the environment template](../.env.example) for additional options. The invoking environment can override supported values in this file.

### Secrets

By default, credentials live in `deploy/secrets/`. To use another directory, export an absolute path before any Make command, in every terminal used for this deployment (do not set this variable only in `.env`):

```bash
# Optional: export BOOELUO_SECRETS_DIR=/path/to/secrets
SECRETS_DIR="${BOOELUO_SECRETS_DIR:-deploy/secrets}"
```

For a standard fresh install, the installer creates and validates its required secrets add-only. Do not initialize them manually except when preparing the optional [AI import source](#prepare-the-provider-source) or following the granular procedure.

The installer creates missing credentials in the selected private secrets directory, preserves existing values, validates file permissions and prepares shared SELinux labels where active. External database and broker credentials must be supplied explicitly when using the advanced path. For an existing installation restore the original credentials (including Moebooru's service key and password salt) before running either initialization command. After restoring or replacing a managed file, use `make deployment-prepare`. Do not commit secrets or put their values in YAML or `.env`.

### PostgreSQL

Skip this section when using the bundled PostgreSQL server.

```bash
vi deploy/config/booeluo.local.yaml
```

```yaml
postgres:
  host: postgres.example.com
  port: 5432
  database: booeluo_processing
  user: booeluo_app
  schema: public

  # disable | allow | prefer | require | verify-ca | verify-full
  # Prefer verify-full for external connections.
  sslmode: verify-full
```

```bash
vi "$SECRETS_DIR/postgres_password"
vi "$SECRETS_DIR/postgres_migrator_password"
vi "$SECRETS_DIR/postgres_app_password"
```

The external server must support pgvector. The administrator, migration and runtime roles have separate passwords; the containers mount their own role's password at `/run/secrets/postgres_password`. Complete [database provisioning](operations.md#processing-database-roles) before starting the application. If using `make processing-db-provision`, set its connection and administrator variables explicitly as documented there; it does not read the application YAML. For a private CA, see [TLS for external PostgreSQL and NATS](#tls-for-external-postgresql-and-nats).

### NATS JetStream

Skip this section when using the bundled NATS server.

```bash
vi deploy/config/booeluo.local.yaml
```

```yaml
nats:
  url: tls://nats.example.com:4222
  user: processing
```

```bash
vi "$SECRETS_DIR/nats_password"
```

The external server must have JetStream enabled.

### Moebooru

Skip this section when using the bundled Moebooru and its bundled database. To connect Moebooru to an external PostgreSQL server, create a local copy of its configuration:

```bash
cp -n deploy/moebooru/booeluo.booru.compose.yaml \
  deploy/config/moebooru.local.yaml

vi deploy/config/moebooru.local.yaml
```

```yaml
booru:
  postgres:
    host: postgres.example.com
    port: 5432
    database: moebooru
    user: moebooru_app
    sslmode: verify-full
```

```bash
vi "$SECRETS_DIR/moebooru_app_password"
vi "$SECRETS_DIR/moebooru_owner_password"
vi .env
```

```dotenv
BOOELUO_BOORU_CONFIG_FILE=./config/moebooru.local.yaml
```

Select external database provisioning and provide that server's administrator credentials (replace the example values with your own). Keep the same settings for the relevant Make commands:

```bash
export BOOELUO_BOORU_POSTGRES_HOST=postgres.example.com
export BOORU_DB_SERVER=external
export BOORU_DB_ADMIN_USER=postgres
export BOORU_DB_ADMIN_SECRET=moebooru_db_admin_password
vi "$SECRETS_DIR/moebooru_db_admin_password"
```

Processing and Moebooru use separate databases and roles, even on a shared PostgreSQL server. For existing collections, custom roles, external Booru connections and TLS, follow [Moebooru deployment](booru.md). Do not change an existing Booru instance ID.

### Upload settings (optional)

Change upload limits only if needed. To select an AI processing plan, follow [AI readiness and upload-plan selection](#verify-ai-readiness-and-select-the-upload-plan).

```bash
vi deploy/config/booeluo.local.yaml
```

```yaml
api:
  uploads:
    # 16 MiB per image
    max_bytes: 16777216
    max_pixels: 16777216
    allowed_formats: [png, jpeg, ppm]
```

Adjust existing keys without duplicating YAML sections. When increasing limits, also review the security gate, scanner and worker limits in [Configuration](configuration.md).

### TLS (optional)

#### HTTPS on a LAN

Skip this step for local HTTP. For HTTPS, run `ip -br -4 addr` on the machine
running booeluo. If its LAN interface shows `192.168.0.10/24`, use `192.168.0.10`
without the suffix. Replace both example addresses in the repository-root `.env`
with **your server's IP**:

```dotenv
BOOELUO_INGRESS_TLS=true
BOOELUO_INGRESS_SERVER_NAME=192.168.0.10
BOOELUO_INGRESS_BIND_ADDRESS=192.168.0.10
BOOELUO_API_HOST_PORT=8080
```

`BOOELUO_INGRESS_SERVER_NAME` is the IP or DNS name clients verify.
`BOOELUO_INGRESS_BIND_ADDRESS` is the host IP where Caddy listens.
For local HTTPS only, use `127.0.0.1` for both. Leave
`BOOELUO_INGRESS_CLIENT_CA_FILE` unset for ordinary HTTPS. Caddy manages the
certificates; standard Compose rejects `api.tls` settings.

- **New installation:** continue with [Installation](#4-installation), then return here to export the CA.
- **Existing installation, settings only:** run `make ingress-check` and `make restart CHECK=1`. If both pass, run `make restart` during a maintenance window. This restarts the whole stack. For an upgrade, [use sync instead](operations.md#apply-ingress-settings).

#### Export the CA and test HTTPS

On the server, confirm that the active transport is `tls` and export the public CA:

```bash
make tls-status
make -s --no-print-directory tls-export \
  | jq -er '.server_ca_pem' \
  | openssl x509 -out booeluo-ca.crt
```

Copy `booeluo-ca.crt` (Caddy's public root CA) to the client. Compare the
SHA-256 fingerprint with `make tls-status` on the server before trusting it.
From the client, use the same IP and port as above:

```bash
openssl x509 -in booeluo-ca.crt -noout -fingerprint -sha256
curl --fail --cacert booeluo-ca.crt https://192.168.0.10:8080/health/live
curl --fail --cacert booeluo-ca.crt https://192.168.0.10:8080/health/ready
```

Both checks should return HTTP 200. For a browser, import the verified CA into
the client's trusted roots. For DNS names, mutual TLS (mTLS) or connection
problems, see [Backend HTTP, TLS and mTLS](operations.md#backend-http-tls-and-mtls).

#### TLS for external PostgreSQL and NATS

These settings protect connections **from** the application to external services.
Merge the relevant settings into `deploy/config/booeluo.local.yaml`.
For AI endpoints, see [Provider TLS](#provider-tls).

```yaml
postgres:
  sslmode: verify-full
  sslrootcert: /run/tls/postgres-ca.crt

  # Mutual TLS
  # sslcert: /run/tls/postgres-client.crt
  # sslkey: /run/tls/postgres-client.key

nats:
  url: tls://nats.example.com:4222
  tls:
    ca_file: /run/tls/nats-ca.crt

    # Mutual TLS
    # cert_file: /run/tls/nats-client.crt
    # key_file: /run/tls/nats-client.key
```

These paths require the corresponding read-only mounts in **every** role using the connection, not just the API. Follow [TLS in Compose](operations.md#tls-in-compose) for migration, provisioning, workers and external Moebooru. Do not disable verification to fix a certificate error.

<a id="5-initialize-and-start-services"></a>
<a id="quick-install"></a>

## 4. Installation

### Bootstrap choices

The default standard local library uses one bundled PostgreSQL server (separate Processing and Moebooru databases) and one bundled NATS JetStream server. Use `POSTGRES_INSTANCES=2` for a separate local Moebooru PostgreSQL server. `POSTGRES_INSTANCES=0` or `NATS_INSTANCES=0` requires the granular guide and external credentials. Use the same counts, engine/Compose context, project, configuration and secrets directory throughout.

### Standard local installation (short path)

For a **new** bundled library using the standard Compose files, first choose an [AI mode](#choose-ai-mode) and, if wanted, [prepare the provider source](#prepare-the-provider-source). Then run the same two commands for every mode. Enabled Managed AI automatically attempts a first import if the selected provider YAML exists; otherwise it starts an empty Registry. For exceptions see [Optional arguments](#optional-arguments).

~~~bash
make install CHECK=1
~~~

Review the project, database endpoints, NATS endpoint, secret directory, volume/state checks and AI mode. Stop on any refusal or unexpected resource. Then apply the same plan:

~~~bash
make install INSTALL_CONFIRM=1
~~~

The default counts are `POSTGRES_INSTANCES=1 NATS_INSTANCES=1`. For two PostgreSQL servers append `POSTGRES_INSTANCES=2` to both commands.

The installer validates the selected engine and Compose model, bootstraps PostgreSQL/NATS, initializes missing application/Booru credentials and the configured standard Managed master key, builds and provisions Moebooru, starts Processing, storage and metadata, starts optional AI, and runs live dependency verification. It retries verification for initializing dependencies (normally for `DEPLOY_WAIT_TIMEOUT` seconds; override with `INSTALL_VERIFY_TIMEOUT`, or 0 for a single attempt). Success records the completed installation. No separate `doctor`, `bootstrap`, secret initializer, `booru-up`, `ai-up` or `verify` is required after successful standard install. `make verify` remains available for subsequent diagnostics. A healthy deployment is not proof of a successful upload or live provider inference; follow [Verify installation](#5-verify-installation) and Getting Started for feature acceptance.

For AI mode selection, provider preparation and first import, follow [AI configuration and lifecycle](#ai-providers). No additional AI startup command is required after a successful standard install; an empty Registry is not the same as a configured provider release.

Fresh install refuses recorded topology, existing project resources, custom Compose overrides, external databases and nonstandard volume ownership. Do not remove data merely to pass a check.

### Resume an interrupted standard installation

The installer writes a private, forward-only journal next to the bootstrap state (`deploy/.bootstrap-state.install` by default). It records the effective project, engine selection, resolved Compose provider, paths, counts, AI mode/key path/import intent, bootstrap state fingerprint and highest attempted phase. Keep it, the original bootstrap state, volumes and secrets. Correct the reported error first, then:

~~~bash
make install RESUME=1 CHECK=1
~~~

Review the recorded phase and remaining work; if the plan passes:

~~~bash
make install RESUME=1 INSTALL_CONFIRM=1
~~~

Use the same settings and options as the original install (including nondefault counts and the resolved import choice, shown as `initial import=0` or `1` in the plan). If the source appeared or disappeared since the initial install, append `IMPORT_AI=0` or `IMPORT_AI=1` matching the recorded choice to both resume commands. Restore a missing source if the journal requires import; do not change the journal. Use the same engine connection; do not switch contexts or concurrently mutate the library. Resume repeats still-needed initialization/provisioning and the runtime startup/verification chain, never resets data or regenerates a previously initialized missing secret. A missing data volume after its first attempted start is ambiguous and is refused, even if that first start may not have created the volume. Restore or investigate with the granular recovery guide; never create a blank replacement. An interrupted bootstrap that did not record topology requires the documented explicit bootstrap recovery if resources already exist. Older/granular partial installs without this journal cannot be adopted automatically. Completed or pre-existing libraries use `make up`, not resume. Do not edit the journal or delete it as a workaround.

### Granular installation / advanced topology

This section is **advanced/recovery only**. Skip it when the standard installer completed. For a new granular local topology, first run `make bootstrap CHECK=1` with the chosen counts; continue only after reviewing a successful plan:

```bash
make bootstrap POSTGRES_INSTANCES=1 NATS_INSTANCES=1 &&
make application-secrets-init &&
make booru-secrets-init
```

Use the same counts in both commands. The topology is recorded in `deploy/.bootstrap-state`. Do not delete it to change the server layout. If the first bootstrap fails after creating volumes but before writing state, fix the reported cause and review the [interrupted first bootstrap recovery](operations.md#interrupted-first-bootstrap). The explicit `make bootstrap-recover` target restarts the selected local infrastructure and provisions missing Processing roles without resetting data or adopting a legacy owner.

The infrastructure-only `bootstrap` command never creates or replaces an AI credential authority. For a genuinely new, empty Managed registry using the standard master-key path, run `make ai-managed-key-init` once before application startup, then protect a backup of that key. For an already installed local library use the [database-checked first-enable procedure](#existing-installation-first-enable-or-ai-configuration-changes); restore an original key if the authority was initialized. The guarded `make install` path above performs the new-library initialization automatically.

External PostgreSQL requires explicit [Processing database provisioning](operations.md#processing-database-roles) before `make compose-up`, and the corresponding [Moebooru database provisioning](booru.md#database-provisioning-and-privileges) before starting Moebooru.

### Start services (granular path only)

Run these commands in order, stopping if any command fails. The standard installer already runs this sequence and verification; do not repeat it after a successful `make install`.

```bash
make core-up &&
make booru-image &&
make booru-plan
```

Verify the Booru database and administrator role in the plan, then continue:

```bash
make booru-provision &&
make booru-up &&
make ingestion-up &&
make metadata-up
```

The first start downloads and builds images, applies database migrations, starts the required services and prepares the malware scanner. Do not skip bootstrap on a new local installation: `make core-up` runs `compose-up` with AI disabled for this invocation, checking the infrastructure credentials and the Processing database roles before starting application services. If a recorded local database was stopped, it restarts that database before the read-only role check. Docker's `make booru-image` uses Buildx with `--load` because the Moebooru services require a local image; a missing image is reported before provisioning or startup. Keep AI startup separate until Booru and storage workers are ready. Check the database target from `make booru-plan` before provisioning, especially with external databases. `make ai-up` is not a first-install command: it does not start the entire Processing and storage stack. Check [Operations](operations.md) if a command fails.

After the storage workers start, verify the feature dependencies separately:

```bash
make ingestion-check &&
make metadata-check
```

Only after those checks pass, follow [AI startup for a granular installation](#granular-installation-ai-startup) if AI is enabled. For an intentional storage-only installation, run `make verify` without `ai-up`.

These read-only checks report degraded dependencies even when the worker containers are healthy. If the scanner is initializing or its signatures are unavailable, retry after resolving that condition; do not disable the upload security gate. Startup readiness waits default to 300 seconds and can be adjusted with `DEPLOY_WAIT_TIMEOUT` on the Make command line.

### Standalone frontend (optional)

The default Compose YAML and local example now enable the authenticated,
read-only Booru BFF. For an existing custom backend YAML, merge (do not
replace) these keys into the existing `api` section if needed:

```yaml
api:
  booru:
    enabled: true
    edits: "off"
```

The base Compose file mounts `moebooru_service_api_key` with or without AI.
No frontend-specific override is required. `make secrets-init` creates the
service key add-only; supply/restore the matching key first for an existing
or external Booru. No Booru administrator or database secret is mounted.
Moebooru itself remains opt-in; until it is reachable the BFF may return
`booru_unavailable`. Set `api.booru.enabled: false` in a custom YAML if the
BFF is not wanted. Run `make compose-up` to apply the change.
The standalone frontend uses a loopback bearer gateway: it does not require
mkcert, TLS mounts, browser sessions, or the backend's embedded `web/` build.
Follow that frontend repository's Live Mode instructions with the actual API
URL and absolute token-file paths.

<a id="ai-providers"></a>

## 5. AI configuration and lifecycle (optional)

AI is an optional layer on top of the complete Processing and storage library. This section owns the AI setup, provider configuration, first import, startup, validation and ongoing operations. For a new installation read the mode and provider preparation subsections **before** running section 4 if you intend to import during install. For an already installed compatible library choose the applicable existing-library path below; do not reinstall.

### Choose AI mode

| Mode | What it means |
|---|---|
| Storage only | AI disabled; image storage and metadata remain available |
| Managed, empty Registry | AI roles enabled; no provider release yet; storage plan remains available |
| Managed, configured Registry | A versioned provider release is published; plan availability depends on the configured capabilities and live role readiness |
| Legacy | Runtime reads the v2 provider YAML and key files directly; no Managed import |

For intentional storage-only operation, set these values in `.env`:

~~~dotenv
BOOELUO_AI_ENABLED=false
BOOELUO_API_UPLOADS_DEFAULT_PLAN=p1-storage-v2
~~~

For Managed Mode (recommended for the dynamic Registry), set:

~~~dotenv
BOOELUO_AI_ENABLED=true
BOOELUO_AI_MODE=managed
BOOELUO_AI_MASTER_KEY_FILE=/run/secrets/ai-managed/master.key
BOOELUO_API_UPLOADS_DEFAULT_PLAN=p1-storage-v2
~~~

The copied dev `.env.example` enables AI by default, but does not create a provider release or approve external transfers. An empty Managed Registry needs neither a provider YAML nor provider API keys. Keep the standard key path when importing authenticated providers; an explicitly empty key path is keyless and cannot store authenticated credentials. For Legacy Mode set `BOOELUO_AI_MODE=legacy`, keep AI enabled and prepare its provider source and key files; retain the storage default until the desired plan is verified. Exported variables override dotenv settings.

### Prepare the provider source

Skip preparation for storage-only or an intentionally empty Managed Registry. For a first Managed import or Legacy runtime configuration:

1. Review the destination, allowed upstreams, billing policy and expected capabilities. For Managed Mode merge the exact approved destinations and any applicable native budget policy into the **selected application YAML** (normally `deploy/config/booeluo.local.yaml`).
2. Prepare one reviewed v2 `deploy/config/providers.yaml` and the corresponding key files. Use the [OpenRouter example](#openrouter-full-development-example) or the [alternative endpoint example](#alternative-openai-compatible-endpoint) below, not both complete provider files. Set worker deadlines to cover the chosen provider timeouts.
3. Keep secrets outside tracked files. The default provider key directory is `deploy/secrets/ai/` (or the `ai` child of the exported `BOOELUO_SECRETS_DIR`). If `BOOELUO_AI_SECRETS_DIR` is overridden, use its actual host directory in the examples. Preserve original keys on existing installations.

For a new library preparing provider key files before install, initialize the application secret directory once:

~~~bash
make application-secrets-init
~~~

For an existing library, retain or restore its original application credentials and key directory rather than regenerating them. Set the host directory variable used by all provider examples:

~~~bash
AI_SECRETS_DIR="${BOOELUO_SECRETS_DIR:-deploy/secrets}/ai"
~~~

If you configured an alternate AI key directory, use that actual host path instead.

A prepared provider file is only a first-release source in Managed Mode. The default `make install` and `make ai-up` detect the selected path (`BOOELUO_AI_CONFIG_FILE`, default `deploy/config/providers.yaml`). If it exists, apply checks the authoritative Registry and validates the source before first publication; an active release always takes precedence. An invalid or unreadable source, missing required keys, disallowed destination or conflicting draft fails a pending import rather than silently starting an empty Registry. If there is no source, the Registry remains unchanged. See [Managed AI lifecycle](dynamic-ai-provider-management.md#unified-managed-ai-lifecycle-and-legacy-yaml-import) for the full contract.

### Apply AI

For every command pair, stop if `CHECK=1` fails. Review the plan before apply. The check does not start containers, initialize credentials or publish a release; the typed source, key, destination and candidate checks are performed during apply against the migrated database.

#### Fresh installation with provider import

Use the standard install in section 4 after preparing the optional source:

~~~bash
make install CHECK=1
make install INSTALL_CONFIRM=1
~~~

The installer initializes the configured standard Managed key create-only, starts the library and imports the prepared source if present. No separate AI startup or import is needed after success.

<a id="existing-installation-first-enable-or-ai-configuration-changes"></a>
<a id="existing-storage-only-library-first-enable-managed-ai"></a>

#### Existing library: start or configure AI

Confirm the complete compatible library is running and the selected AI settings are enabled. Prepare the optional source and run:

~~~bash
make ai-up CHECK=1
make ai-up
~~~

This also handles an existing Managed Registry with revision 0: a present source is validated and imported; an active release is retained without mounting the old YAML. Legacy Mode reads its provider file directly.

<a id="existing-managed-ai-empty-registry-import-providers-now"></a>

### Optional arguments

Append the same arguments to the check and apply commands unless noted.

| Situation | Argument | Effect |
|---|---|---|
| Normal first install or explicit AI start | none (`IMPORT_AI=auto`) | Import a present source only when Managed AI has no active release |
| Intentionally start an empty Registry even if a source exists, or never import | `IMPORT_AI=0` | Skip the import entirely |
| Require first-release import | `IMPORT_AI=1` | If no active release exists, the source must be present and valid; never overwrite an active release |
| First Managed enable after a complete storage-only install, with no initialized key authority | `INIT_KEY=1` | Database-checked create-only standard key initialization on `ai-up`; import remains automatic |
| Resume interrupted installation | `RESUME=1` | Use recorded topology and resolved import choice; see section 4 |

For first enable on an installed library with no initialized credential authority:

~~~bash
make ai-up INIT_KEY=1 CHECK=1
make ai-up INIT_KEY=1
~~~

To explicitly require a source for that same first enable, add `IMPORT_AI=1`; to skip import even if a source exists, add `IMPORT_AI=0`.

The `INIT_KEY=1` option checks the recorded library and queries the actual migrated Processing database before creating a missing key. `CHECK=1` validates static prerequisites and reports that the authoritative database probe is deferred to apply; it does not create a key or run a one-shot container. It refuses if the immutable credential authority, any credential (including revoked ones) or audit history exists, or if it cannot verify the database. Restore the original key in those cases; do not run the low-level initializer as a workaround. It preserves and validates an existing key. Back up the master key separately from the database. Ordinary `make ai-up` never generates a missing key. For advanced/external topologies verify authority and mounts through the granular procedure.

The import options are invocation-local Make arguments, not dotenv variables. Do not permanently export them. Explicit `IMPORT_AI=1` requires enabled Managed AI. Ordinary `make up`, restart, redeploy and sync do not automatically import. A compatible running library can explicitly request first import with `make up IMPORT_AI=1` (or `IMPORT_AI=auto`); update commands reject nonzero import policies. A different draft must not be replaced. Actual external transfer approval and provider inference readiness remain separate.

#### Granular installation: AI startup

Complete the granular storage start and dependency checks in section 4 first. For a genuinely fresh, empty Managed Registry, initialize the standard key during granular bootstrap preparation. Never replace a lost key on an initialized library. Run the same `make ai-up CHECK=1` / `make ai-up` pair above, with optional arguments only as needed.

AI-only startup does not create the whole library; it does not start the coordinator, outbox, Moebooru, ingestion or metadata. If AI startup fails, keep the storage stack and original credentials, correct the reported problem and retry. Failed role recreation attempts core-only recovery and returns nonzero even if recovery succeeds. Do not rerun provisioning or overwrite credentials to retry AI.

### Verify AI readiness and select the upload plan

After applying an enabled-AI path (skip this subsection for storage-only mode):

~~~bash
make ai-status
make verify
~~~

For a configured Managed Registry, confirm a nonzero active configuration revision, expected profiles, strategies and bindings, expected budget accounts (where configured), and current role observations. Revision 0 with empty definitions means no release has been published, not an upstream connectivity error. An intentionally empty Registry may remain at revision 0. `runtime_verified: false` in a status summary is not itself proof that a provider request failed.

Check the actual API capability report with the client token. For [LAN HTTPS](#https-on-a-lan), replace `BASE_URL` with your HTTPS URL and add `--cacert booeluo-ca.crt` to `curl`:

~~~bash
BASE_URL=http://127.0.0.1:8080
SECRETS_DIR="${BOOELUO_SECRETS_DIR:-deploy/secrets}"
CLIENT_TOKEN=$(cat "$SECRETS_DIR/api_client_token")
curl --fail-with-body -sS "$BASE_URL/v1/system/ai" \
  -H "Authorization: Bearer $CLIENT_TOKEN" | jq .
~~~

Confirm `enabled: true`, the required ready roles and the desired available plan in the capability report. A provider release does not guarantee all eleven capabilities or all semantic plans will be available. Use the actual backend report rather than a plan name alone.

Only after `p2-semantic-v6` is reported available, optionally change the upload default in `.env`:

~~~dotenv
BOOELUO_API_UPLOADS_DEFAULT_PLAN=p2-semantic-v6
~~~

Then apply the setting without importing again:

~~~bash
make ai-up CHECK=1
make ai-up
~~~

Keep `p1-storage-v2` if the desired AI plan is unavailable. Continue to [Getting Started](started.md) for approved test uploads, processing progress, AI results and search. Readiness is not end-to-end inference acceptance; verify the upstream on authorized non-private, non-adult fixtures.

### Provider examples

The following examples are for a Legacy configuration or a reviewed first Managed import source, not for updating an active Managed release.

#### OpenRouter (full development example)

For Managed import, explicitly review and merge this policy into the selected application YAML (not the provider YAML). Do not duplicate the `providers:` section. The following example permits the exact routes from the shipped provider file; change it to match your reviewed configuration. Free billing remains denied unless explicitly approved.

```yaml
providers:
  managed:
    enabled: true
    destinations:
      - base_url: https://openrouter.ai/api/v1
        public: true
        allowed_upstreams: [venice/fp8, google-ai-studio, nvidia]
        allow_free_billing: false
```

For a new isolated development library, use the complete shipped provider file:

```bash
cp -n deploy/config/providers.example.yaml deploy/config/providers.yaml
vi deploy/config/providers.yaml
# Use AI_SECRETS_DIR from the provider-source preparation above.
# Create the key file only if it does not already exist; never overwrite a key.
if [ ! -e "$AI_SECRETS_DIR/openrouter_api_key" ]; then
  (umask 077; set -C; : > "$AI_SECRETS_DIR/openrouter_api_key")
fi
vi "$AI_SECRETS_DIR/openrouter_api_key"
chmod 644 deploy/config/providers.yaml "$AI_SECRETS_DIR/openrouter_api_key"
```

Keep the parent secrets directory private. If the key file already exists, keep it and skip the creation command. No provider API key belongs in `.env` or in a tracked file. The default template uses registry `version: 2`, Qwen4 35B A3B on the Venice FP8 route, ordinary v3 Vision with `repair-vision-v1`, independent content rating with `detail_contract: v2`, `conditional-v2` preprocessing, and a new 1536-dimensional visual space with all five derived representation bindings. These are the v6 configuration prerequisites, not a promise of upstream availability or quality. The Vision auto limit and prices are operator-supplied snapshots; verify them before use. Test each capability on approved non-private, non-adult fixtures. The optional free reranker is not for private or confidential material; omit its profile or choose a verified suitable provider for those deployments.

For an existing deployment, **merge** the settings after draining or otherwise safely settling jobs that still bind old profile IDs; do not overwrite `providers.yaml`. The [version-2 compatibility example](../deploy/config/providers.legacy.example.yaml) preserves the old reviewed definitions. The previous full-v5 template remains available in the [pre-v6 revision](https://github.com/sukanemoero/booeluo/blob/a07af282c3c506bc057d996d467729a84076df69e8a32e8094d77ca1229e57c3/deploy/config/providers.example.yaml). Never repurpose a profile ID, discard old vectors or reset the budget ledger. A config rollback is not a schema downgrade. See [upgrades](#upgrades-and-backups).

For this example's 5m connection timeout, merge longer worker deadlines into the active `deploy/config/booeluo.local.yaml` before starting the stack (do not duplicate sections):

```yaml
worker:
  handler_timeout: 6m
vision:
  worker:
    handler_timeout: 6m
```

These are initial evaluation settings, not latency guarantees. The handler must leave time for preparation and settlement beyond the provider deadline. The API search deadline is separately bounded. If changing provider limits or preprocessing, see [Vision completion limits](vision-auto-completion.md), [Conditional preprocessing](conditional-analysis-preprocessing.md) and [AI reliability](ai-reliability-patch-series.md); the example deliberately preserves the current effective Vision bound, with no `completion_cap` override.

No Compose override is required for ordinary key-file authentication. With AI enabled the Makefile uses base Compose, the AI overlay, then a local override (if present). External PostgreSQL/TLS overrides are optional and must use separate runtime and migration credentials and cover every role; do not copy the placeholder override unchanged. See [provider examples](configuration.md#provider-examples) for mixed and partial self-hosted configurations.

#### Alternative OpenAI-compatible endpoint

Save the following complete full-v5 example in `deploy/config/providers.yaml` (or the selected provider-source path) for an endpoint that actually supports all declared capabilities, including image-plus-text and image batches. Replace the example endpoint, model aliases, embedding dimensions and estimated prices with your service's verified values. Remove unsupported optional profiles and disable dependent representations; `p2-semantic-v5` will then be unavailable rather than silently substituting another modality. Use one complete provider file, not both examples. This alternative remains v5; to use v6, add a distinct compatible `profiles.content_rating` profile, keep ordinary Vision content rating off, and verify v6 availability before selecting it as the upload default. Otherwise set `BOOELUO_API_UPLOADS_DEFAULT_PLAN=p2-semantic-v5` explicitly.

```yaml
version: 2

budget:
  accounts:
    default:
      # Cumulative spending cap in USD, not a monthly allowance.
      cap_usd: "5.00"

connections:
  primary:
    # openai_compatible | openrouter
    dialect: openai_compatible

    # openai | groq | litellm | ollama | vllm | custom | openrouter
    target: litellm
    base_url: https://ai.example.com/v1

    auth: api_key
    api_key_file: primary_api_key
    budget_account: default

    # reported: OpenRouter only
    # estimated: use the configured model prices
    # free: no provider charges
    billing: estimated

    # Declare only the request types the endpoint supports.
    capabilities:
      - vision
      - embedding.text
      - embedding.image
      - embedding.mixed
      - rerank.text

profiles:
  vision:
    id: vision-understanding-v3
    connection: primary
    model: vision-model
    analysis_version: v3
    max_tokens: 8192

    # USD per million tokens; replace these example estimates.
    prices:
      prompt_per_m: "1.00"
      completion_per_m: "3.00"
      snapshot: operator-estimate

  embedding:
    id: embedding-v1
    connection: primary
    model: embedding-model
    space: multimodal-1536-v1
    dimensions: 1536
    prices:
      prompt_per_m: "0.20"
      image_per_m: "0.50"
      snapshot: operator-estimate

  rerank:
    id: rerank-v1
    connection: primary
    model: rerank-model
    prices:
      request_usd: "0.001"
      snapshot: operator-estimate

  regions:
    id: regions-v1
    connection: primary
    model: vision-model
    prices:
      prompt_per_m: "1.00"
      completion_per_m: "3.00"
      snapshot: operator-estimate

  compare:
    id: compare-v1
    connection: primary
    model: vision-model
    prices:
      prompt_per_m: "1.00"
      completion_per_m: "3.00"
      snapshot: operator-estimate

representations:
  semantic: {enabled: true}
  affective: {enabled: true}
  subject: {enabled: true}
  region: {enabled: true}
  enriched: {enabled: true}
```

#### Authentication

```bash
if [ ! -e "$AI_SECRETS_DIR/primary_api_key" ]; then
  (umask 077; set -C; : > "$AI_SECRETS_DIR/primary_api_key")
fi
vi "$AI_SECRETS_DIR/primary_api_key"
chmod 644 deploy/config/providers.yaml "$AI_SECRETS_DIR/primary_api_key"
```

Put the API key on one line in the file named by `api_key_file`. The container must be able to read the file; keep the parent secrets directory private (mode 0700). Do not store the key in the provider YAML.

#### Multiple providers

To use another endpoint for reranking, add a connection under the existing `connections` map:

```yaml
  secondary:
    dialect: openai_compatible
    target: custom
    base_url: https://rerank.example.com/v1
    auth: api_key
    api_key_file: secondary_api_key
    budget_account: default
    billing: estimated
    capabilities:
      - rerank.text
```

Replace the existing `profiles.rerank` block:

```yaml
  rerank:
    id: rerank-secondary-v1
    connection: secondary
    model: rerank-model
    prices:
      request_usd: "0.001"
      snapshot: operator-estimate
```

```bash
vi "$AI_SECRETS_DIR/secondary_api_key"
chmod 644 "$AI_SECRETS_DIR/secondary_api_key"
```

Both connections use the same cumulative budget. Use a different account under `budget.accounts` if separate caps are needed.

#### Notes

- Change the profile ID when changing a model, connection identity or inference parameters. Use a new vector space for an incompatible embedding definition. Do not reuse old profile IDs for changed definitions.
- Image and text search must use the same compatible embedding space. A text-only embedding model is not a replacement for an image embedding model.
- A declared capability does not guarantee that an endpoint implements the required request format. Non-loopback provider endpoints require HTTPS; container loopback is not the host.
- Estimated costs are not a guarantee of the provider's final bill. Keep provider-side spending controls as well. Budget history is stored in PostgreSQL and survives restarts and key rotation.
- OpenRouter requires its own routing settings. See [provider examples](configuration.md#provider-examples) for other configurations and [AI reference](configuration.md#ai-providers) for every supported field.

#### Provider TLS

For a provider's private CA, add the following to its connection in `providers.yaml` and place the referenced files in the selected AI key directory:

```yaml
    tls:
      ca_file: provider-ca.crt

      # Mutual TLS
      # cert_file: provider-client.crt
      # key_file: provider-client.key
```

Keep private keys in protected host directories and make them readable only as required by their container users. See [TLS configuration](configuration.md#tls).

### Advanced AI diagnostics and acceptance tuning

The optional `make ai-check` target builds the current migrate image and performs an offline configuration check. In Managed Mode its success is not proof that a Registry release exists or that providers are ready; use `make ai-status` and the live capability endpoint in [Verify AI readiness](#verify-ai-readiness-and-select-the-upload-plan). `make ai-import-check` performs the mounted-source, credential-authority and candidate checks on a compatible migrated database without publishing a release or making provider requests. In Legacy Mode `"ok": true` means the provider file can be loaded; for the full example also require `plans["p2-semantic-v5"].available == true`, `plans["p2-semantic-v5-refresh"].available == true` and five distinct `representation_spaces` (`semantic`, `affective`, `subject`, `region`, `enriched`) in addition to the visual space. The check validates enabled representation routes with the base embedding worker's routes; on a named backend, move the enabled steps together and increase the route revision when changing its meaning. For v6 also confirm the independent content-rating profile is listed. The offline summary currently enumerates plans only through v5, so verify v6 in authenticated `GET /v1/system/ai` after the full stack starts. The `make ai-check` step is an offline configuration check, not endpoint connectivity or a credential test, and sends no provider request. The `make ai-up` step applies the configuration only after the check succeeds.

For isolated adaptive-search acceptance, merge the following settings into your existing local application YAML (do not duplicate its sections):

```yaml
api:
  request_timeout: 120s
  write_timeout: 150s
worker:
  handler_timeout: 6m
vision:
  worker:
    handler_timeout: 6m
```

The base API deadline is only 10s; up to six sequential query embeddings, exact distance completion and optional rerank share it. 120s is the current API request-timeout maximum and may still be insufficient for a slow provider. Measure latency; reduce roles/window or adjust verified provider timeouts before retrying. The ordinary defaults and resource limits are intentionally unchanged. Keep the paid-call budget and per-asset approval checks. For isolated uploads choose `?plan=p2-semantic-v6&external_transfer=approve&writeback=false` explicitly on an authorized non-private, non-adult fixture (see [Getting Started](started.md)). No transfer approval is implied by the configured v6 default or by installing the provider file.

<a id="ai-usage"></a>

### AI operations and updates

For ordinary startup or a compatible deployment-policy change, after the key already exists:

~~~bash
make ai-up CHECK=1
make ai-up
~~~

For a running library, `make ai-down` restores the core-only runtime without deleting Registry data. To retain storage-only mode on future full starts, also set the storage-only dotenv values under [Choose AI mode](#choose-ai-mode). Keep the original master key and database; do not regenerate credentials.

~~~bash
# Registry, role observations and budget status
make ai-status

# Unresolved reservations
make ai-unresolved
~~~

For Managed Mode the provider file is a one-time source, not a sync mechanism. To change connections/models/profiles/strategies or bindings, use versioned Registry administration and validate/activate the exact candidate; rotate credentials via generation CAS. A deployment policy change uses `make ai-up` on a compatible running library. Legacy Mode still applies provider YAML or file-key edits with `make ai-up`. See [Operations](operations.md#apply-a-local-setting-change). Keep the original master key and budget ledger; back up the master key separately from the database. See [AI services](operations.md#ai-services) and [Managed AI lifecycle](dynamic-ai-provider-management.md#unified-managed-ai-lifecycle-and-legacy-yaml-import). For code/schema changes, follow [Upgrades and backups](#upgrades-and-backups).

<a id="5-verify-installation"></a>

## 6. Verify installation

The example uses the default local HTTP endpoint. For [LAN HTTPS](#https-on-a-lan),
[export and verify the CA](#export-the-ca-and-test-https), set `BASE_URL` to your
HTTPS URL (e.g. `https://192.168.0.10:8080`) and add `--cacert booeluo-ca.crt` to
both `curl` commands unless the CA is already trusted.

```bash
BASE_URL=http://127.0.0.1:8080
SECRETS_DIR="${BOOELUO_SECRETS_DIR:-deploy/secrets}"
ADMIN_TOKEN=$(cat "$SECRETS_DIR/api_admin_token")

curl --fail-with-body -sS "$BASE_URL/health/ready"
curl --fail-with-body -sS "$BASE_URL/v1/system/health" \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

The API readiness endpoint must succeed. In the system health response, verify that `api`, `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion` and `worker-metadata` each have at least one ready instance. With AI enabled, also verify `worker-attributes` and `worker-vision` and follow [Verify AI readiness](#verify-ai-readiness-and-select-the-upload-plan). Check that Moebooru and ClamAV are running and healthy using the selected engine:

```bash
ENGINE=$(make -s --no-print-directory container-engine) || exit 1
"$ENGINE" ps -a --filter name=booeluo
```

Use your actual Compose project name instead of `booeluo` if customized. The one-shot migration and setup containers can exit successfully; the long-running services must remain running. A role marked `ok` with zero ready instances is not proof that it is running. If any required service is missing, follow [Operations](operations.md#recovery) before uploading. Once the required services are ready, continue to [Getting Started](started.md) for feature acceptance.

<a id="6-operations"></a>

## 7. Operations

### Start and stop

For an installed local library with its recorded topology, original secrets and data volumes:

```bash
make up
make status
make verify
make logs SERVICE=api LOG_TAIL=100
make down
```

`make restart` performs a full stop/start (service interruption). `make down` stops the API/schedulers, then workers, then removes the Compose containers/network while keeping every volume and image. `make up` checks the recorded topology, secrets and original/staging volumes, starts core and storage before optional AI, and never runs a privileged provisioner. If AI activation fails, the command is nonzero and the core-only recovery path remains available. `make verify` is a dependency probe, not end-to-end acceptance. Advanced/remote storage layouts retain the individual `compose-*`, `booru-*`, `ingestion-*` and `metadata-*` targets.

After a verified backup, review of release/image/migration notes and draining incompatible work, use `make sync CHECK=1` to preview, then `make sync SYNC_CONFIRM=1`. Sync pulls the exact digest-pinned ClamAV image and the bundled PostgreSQL/pgvector and NATS images for the recorded topology, builds the checked-out revision (Moebooru and Processing), stops the complete old library without removing volumes, and then runs the normal startup path (including migration). Pull or build failure stops the operation before downtime. Image pins are not changed automatically; select a reviewed checkout with new pins to update their versions. External database/broker servers and local-only application images are not pulled. The old `make upgrade UPGRADE_CONFIRM=1` spelling is a deprecated compatibility alias. Expect downtime. Do not use ordinary `make up` or `make redeploy` as a substitute for a cross-version upgrade. It does not fetch or merge Git commits, restore data, rotate credentials or bypass a failed migration.

### Update code or settings

Git is not managed by Make. Review the selected branch/tag and clean working
tree before fetching or checking out the desired revision. For a compatible
same-version change, e.g. a reviewed fast-forward on the current branch:

```sh
git pull --ff-only
make redeploy
make verify
```

For a cross-version/schema change, first take and verify a backup, review
the selected release/migrations and drain incompatible work, then use
`make sync SYNC_CONFIRM=1` followed by `make verify`. Do not use
redeploy or ai-up to bypass a required upgrade. No update command imports
YAML; nonzero import policies are rejected on redeploy/sync/restart.

### Upgrades and backups

Before upgrading, back up the databases, original images, local configuration, secrets and Caddy volumes (`caddy-data` and `caddy-config`). Provider configuration and provider key files need a separate protected backup. See [Backup and restore](operations.md#backup-and-restore). Do not use `down -v`, volume removal or secret regeneration to troubleshoot a failed start.

For the current dev revision, verify migrations 0028 through 0036 and the JetStream consumer on a disposable populated copy before upgrading any real library. See [Image deduplication, relationships, and job recovery](image-dedup-job-recovery.md) for migrations 0033–0036. Stop/drain older Processing roles before migrating; mixed-version workers are unsupported, especially across the exact-upload identity and receipt lifecycle changes. Settle/drain incompatible in-flight jobs before changing their served profile definitions. Keep old local settings and secrets, merge relevant new settings (the provider YAML is not a Managed Registry update), then use `make sync SYNC_CONFIRM=1` for a compatible recorded local installation or the full granular rebuild sequence for custom topologies, followed by `make verify`. The new migrate binary must provision the profiles/spaces and JetStream consumers before API/worker admission. `make ai-up` is for Legacy provider/key or Managed deployment-policy changes on an already compatible running stack, not a replacement for a cross-version upgrade. Refresh v5 uses existing v3 vision evidence and derivatives; it does not rerun Vision or upgrade historical v1/v2 snapshots. Use a supported new analysis/recovery path after verifying its prerequisites, not blind duplicate uploads. See [Testing](testing.md) for the separate live acceptance gates.

<a id="7-documentation"></a>

## 8. Documentation

| Document | Purpose |
|---|---|
| [Getting Started](started.md) | Upload, processing progress, analysis and search |
| [Configuration](configuration.md) | Complete settings, defaults and supported values |
| [Moebooru](booru.md) | Image storage and advanced database deployment |
| [Operations](operations.md) | Service management, troubleshooting, backups and upgrades |
| [Security](security.md) | Credentials, privacy and safe deployment |
| [OpenAPI](../api/openapi.yaml) | API reference |
| [Acceptance](acceptance.md) | Verified deployment paths and remaining limitations |

The current AI configuration and native budget ledger have been verified with mock providers and disposable infrastructure. The full AI-enabled Compose stack and real-provider behavior for this configuration path still require live acceptance. See [Acceptance](acceptance.md#ai-provider-configuration-2026-12-08).

For automatic tag writeback and upgrading existing installations without deleting data, see [Automatic tag writeback](writeback.md). The bundled Booru image must include guard v2; the installation builds it with `make booru-image`.
