# Configuration

This document is the reference for every booeluo configuration setting: how the YAML file, environment variables and secrets are resolved, each section's keys, defaults and allowed ranges, TLS, and how Compose passes settings to the containers. For a first installation follow [installation.md](installation.md) and come back here only to change a setting.

All booeluo binaries read one YAML file, given with `-config <file>` or the `BOOELUO_CONFIG` environment variable. [configs/booeluo.example.yaml](../configs/booeluo.example.yaml) is a commented example for local runs, and [deploy/config/booeluo.compose.yaml](../deploy/config/booeluo.compose.yaml) is the file mounted into the Compose containers.

- [Backend ingress settings](#backend-ingress-settings)
- [Where to change settings](#where-to-change-settings)
- [How configuration is loaded](#how-configuration-is-loaded)
- [Local Compose files](#local-compose-files)
- [Secrets](#secrets)
- [Sections](#sections)
- [Cross-section rules](#cross-section-rules)
- [AI providers](#ai-providers)
- [TLS](#tls)
- [External services and Compose profiles](#external-services-and-compose-profiles)

## Backend ingress settings

These deployment settings belong in the repository-root `.env`; relative host
paths resolve against `deploy/`. For a step-by-step example, see
[HTTPS on a LAN](installation.md#https-on-a-lan). Caddy is always deployed.
Secret contents never belong in dotenv.

| Setting | Default | Meaning |
|---|---|---|
| `BOOELUO_INGRESS_TLS` | `false` | Explicit `true` enables HTTPS with the persistent Caddy internal CA. |
| `BOOELUO_INGRESS_SERVER_NAME` | empty | Required for TLS. The DNS name or IPv4 address clients use in the URL, without scheme, port, CIDR suffix or wildcard. |
| `BOOELUO_INGRESS_CLIENT_CA_FILE` | empty | Path to a public PEM CA bundle for verifying client certificates. Leave unset for HTTPS. Setting it requires TLS and makes client certificates mandatory (mTLS); an invalid bundle fails validation. |
| `BOOELUO_API_HOST_PORT` | `8080` | TCP port published by Caddy for either HTTP or HTTPS. |
| `BOOELUO_INGRESS_BIND_ADDRESS` | `127.0.0.1` | Host IP to listen on. Bootstrap allows loopback or, with TLS, a specific private IPv4 address (`10.0.0.0/8`, `172.16.0.0/12` or `192.168.0.0/16`). Use one address, not a subnet or `0.0.0.0`. |
| `BOOELUO_API_RATE_LIMIT_RPM` / `api.rate_limit_rpm` | `600` | Token refill per minute, per configured principal and admission class; `0` explicitly disables this limiter, not authentication/upload/SSE guards; maximum 600000. |

Rate-limit burst is derived as `max(1, min(120, rpm / 10))`; the default burst is
60. General API, media and SSE establishment have separate buckets. Anonymous
traffic has one global bucket with the same rate/burst. This is token-bucket
admission, not an exact fixed-window request count or a bandwidth limit. A shared
frontend service token is one principal, not a separate identity for each browser.

Standard Compose reserves `BOOELUO_API_PLAIN_HTTP_ONLY=true` (application key
`api.plain_http_only`) to reject native `api.tls` settings, including YAML and
inline secrets. It defaults to false for native/non-ingress API deployments.
Do not override it or publish `api.ports` to bypass ingress.

Caddy issues and renews server certificates using its persistent internal CA.
Using a DNS name does not enable public ACME. Standard Compose does not accept
a custom server key pair or issue client certificates. The runtime's Caddy/Go
defaults permit hybrid post-quantum key exchange when the peer negotiates it; no PQC-only flag or
post-quantum certificate-signature promise is introduced.

See [Operations](operations.md#backend-http-tls-and-mtls) for apply/export/recovery.

## Where to change settings

For the normal installation, copy the environment and application templates as described in [Installation](installation.md#3-create-local-configuration-files). Edit only the settings relevant to your deployment. Create a Compose override only for additional mounts or advanced settings. The optional browser templates and setup are documented in [UI development](ui-development.md#local-web-ui-step-by-step).

| File | Purpose | Common changes |
|---|---|---|
| `.env` | Host-side choices | Published ports, [Caddy HTTPS](#backend-ingress-settings), chosen application YAML, the AI switch `BOOELUO_AI_ENABLED` |
| `deploy/config/booeluo.local.yaml` | Application settings | Login policy, storage limits, internal service connections |
| `deploy/compose.override.yaml` | Optional container mounts | Certificates, extra secrets, advanced deployment or optional browser hosting |
| `deploy/config/moebooru.local.yaml` | Optional native Booru configuration | External Moebooru database, selected with `BOOELUO_BOORU_CONFIG_FILE` |
| `deploy/secrets/` (or exported `BOOELUO_SECRETS_DIR`) | Private credential files | Generated passwords and login tokens; never commit them |
| `deploy/config/providers.yaml` | AI provider file (optional; exists only when you use AI) | Connections, models, routing, budget caps; see [AI providers](#ai-providers) |
| `ai/` inside the selected secrets directory (or `BOOELUO_AI_SECRETS_DIR`) | Provider API key files (optional) | One file per key, named by `api_key_file` in the provider file |

<a id="example-change-the-browser-port"></a>

### Example: change the API port

Open `.env` with `vi` and change `BOOELUO_API_HOST_PORT=8080` to `BOOELUO_API_HOST_PORT=8090`. [Recreate the ingress](operations.md#apply-ingress-settings) and use `http://127.0.0.1:8090` with the default HTTP settings, or the HTTPS endpoint reported by `make tls-status`. Do not change the internal API listen port or the database hostnames.

### Example: allow administrator sign-in

After configuring the optional browser interface in [UI development](ui-development.md#local-web-ui-step-by-step), open `deploy/config/booeluo.local.yaml` and change only `api.session.allow_admin` from `false` to `true`. Recreate the API with the same Compose files; use the private admin token to sign in. The default client token is sufficient for normal library use. Keep secure cookies enabled.

### Example: image upload limits

The normal limit is 16 MiB and 16,777,216 pixels. The API upload limit, security-gate limit, scanner stream limit, decoder bounds and worker input limit must remain compatible. Do not increase just the API limit; see the role settings and [Cross-section rules](#cross-section-rules). Large-image support should be planned, not achieved by bypassing the scanner.

### Example: enable or disable AI

The library works without AI. A fresh copy of the dev `.env.example` enables `BOOELUO_AI_ENABLED=true`; the Makefile fallback without an explicit setting is still false. In Managed Mode, the enable switch starts the AI runtime but does not configure a provider release. An empty Registry needs no provider YAML or API key. For a first import, prepare a reviewed v2 provider source and key files, explicitly configure approved destinations in the selected application YAML, and run the standard `make install` or `make ai-up` pair. Legacy Mode continues to read the provider file and key files directly. The configuration procedure is in [installation.md](installation.md#ai-providers); for an existing library follow [AI services](operations.md#ai-services). Environment values override the relevant `.env` settings. Export an absolute `BOOELUO_SECRETS_DIR` in the shell, not just in `.env`; the default AI key directory follows it. Every AI setting is described under [AI providers](#ai-providers).

Enabling AI does not by itself spend money or send an image anywhere: paid calls reserve an estimate against the configured budget before dispatch, and an image is sent to a provider only when external transfer was approved for it. New eligible semantic work inherits automatic additive writeback. Guard v2 is mandatory in every environment, independently of external AI transfer approval. See [Automatic tag writeback](writeback.md).

### Root configuration preview

The version-2 root configuration example ([configs/booeluo.v2.example.yaml](../configs/booeluo.v2.example.yaml)) is a preview for the read-only `booeluoctl config`, `validate` and `plan` commands (`make booeluoctl`, then `make config`, `make validate`, `make plan`). These commands install, start and change nothing, and no service reads that file: its `ai.enabled` key does not enable AI. The supported deployment path is `.env`, the application YAML under `deploy/config/` and, for AI, the provider file. See [ADR 0002](adr/0002-root-config-w1-slice.md).

The "version 2" of the root configuration preview and the `version: 2` of the [provider file](#provider-file-version-2) are unrelated numbers of two different files.

## How configuration is loaded

- The file is decoded strictly: unknown keys, multiple YAML documents and files over 1 MiB are rejected.
- Built-in defaults apply to keys the file leaves out; they are listed in the tables below. Connection settings (host, database, user, URL, passwords, API principals) have no defaults and must be configured.
- **Environment over file.** The loader starts from the built-in defaults, applies the YAML file and then applies environment variables, so a variable always wins over the same key in the file. Every key listed below can be overridden with an environment variable named `BOOELUO_` plus the upper-cased path, for example `BOOELUO_POSTGRES_HOST`, `BOOELUO_WORKER_CONCURRENCY` or `BOOELUO_API_SSE_MAX_DURATION`. Durations use Go syntax (`30s`, `5m`), lists are comma-separated (`BOOELUO_API_UPLOADS_ALLOWED_FORMATS=png,jpeg`). The API principal list itself is YAML only; each principal's token can be overridden with `BOOELUO_API_PRINCIPAL_<NAME>_TOKEN_FILE` or `BOOELUO_API_PRINCIPAL_<NAME>_TOKEN` (name upper-cased).
- A variable that is set but empty is an error, so a typo cannot silently fall back to a default.
- Each role resolves and validates only what it needs. `api`, `coordinator` and `migrate` use PostgreSQL; `outbox` and `worker-embedding` use PostgreSQL and NATS; `worker-ingestion` and `worker-metadata` use PostgreSQL, NATS and the Booru HTTP client (`booru:`); `migrate -provision-nats` also loads NATS. The `providers` section is read by `api`, `worker-vision`, `worker-embedding` and `migrate` only; every other role ignores it. Role sections (`outbox:`, `coordinator:`, `worker:`, `ingestion:`, `metadata:`, `api:`, and `health:` for the roles without an HTTP API) are validated only for the roles that use them, so one shared file can hold all of them.
- All validation errors are reported together at startup, and the process exits non-zero.

## Local Compose files

Three git-ignored files customize the Compose stack, and a fourth exists when AI is used; each has a committed template:

| File (template) | Holds | Not for |
|---|---|---|
| `.env` ([.env.example](../.env.example)) | deployment/Compose knobs: `CONTAINER_ENGINE`, `BOOELUO_CONFIG_FILE`, `BOOELUO_IMAGE_TAG`, `BOOELUO_API_HOST_PORT`, `BOOELUO_POSTGRES_HOST_PORT`, `BOOELUO_BOORU_POSTGRES_HOST_PORT`, `BOOELUO_NATS_HOST_PORT`, `BOOELUO_FIXTURE_DIR`, `BOOELUO_FIXTURE_REF`, `BOOELUO_TLS_DIR`, `COMPOSE_PROFILES`, `BOOELUO_MIGRATE_CREATE_SCHEMA`, `BOOELUO_MIGRATE_POSTGRES_USER`, `BOOELUO_POSTGRES_ADMIN_USER`, `BOOELUO_POSTGRES_SCHEMA`, `BOOELUO_INGESTION_HEALTH_ADDRESS`, `BOOELUO_METADATA_HEALTH_ADDRESS`, and the AI switch `BOOELUO_AI_ENABLED`, `BOOELUO_AI_CONFIG_FILE`, `BOOELUO_AI_SECRETS_DIR` ([Deployment switch](#deployment-switch-env)) | secrets, application settings |
| `deploy/config/booeluo.local.yaml` ([booeluo.local.example.yaml](../deploy/config/booeluo.local.example.yaml)) | application settings (the YAML file of this page), selected with `BOOELUO_CONFIG_FILE=./config/booeluo.local.yaml` in `.env` | secret values |
| `deploy/compose.override.yaml` ([compose.override.example.yaml](../deploy/compose.override.example.yaml)) | structural Compose changes: extra mounts (a secret directory, a TLS directory), extra environment of a service | settings that fit the two files above |
| `deploy/config/providers.yaml` ([providers.example.yaml](../deploy/config/providers.example.yaml)), only with AI | the [AI provider file](#provider-file-version-2): connections, models, budget accounts | keys (they are files under `deploy/secrets/ai/`) |

The repository-root `.env` is the sole default deployment dotenv. The
Makefile explicitly passes `--env-file .env` to Compose (or
`--env-file /dev/null` if the root file is missing). The repository's
Compose adapter follows the same rule. The old `deploy/.env` is ignored
even when the root file is absent. Relative bind paths still resolve
against `deploy/`, the project directory of `-f deploy/compose.yaml`.
The Makefile adds the selected AI overlay when `BOOELUO_AI_ENABLED=true`
and then `-f deploy/compose.override.yaml` when the file exists (the
override comes last and therefore wins). For raw Compose commands run
from the repository root and explicitly pass `--env-file .env` (or
`--env-file /dev/null` if missing), plus the required overlays. Do not
rely on the raw provider's implicit dotenv discovery. The isolated
acceptance runner (`tests/acceptance/stack.sh`) and restore runtime
deliberately use explicit private empty files instead.

The base and Booru Compose files define 17 unique services: 13 long-running
roles/infrastructure services (including the optional second PostgreSQL
server and optional AI workers) and 4 one-shot services. Sixteen have
environment-variable-backed settings; ClamAV has fixed image/configuration
and signature storage. The dotenv is a host interpolation/selection input,
not a file mounted into all containers. Each service receives only its
declared environment, mounted configuration and authorized secret files.
`CONTAINER_ENGINE` and `COMPOSE_PROVIDER` are host deployment settings,
not application credentials.

Override merge rules ([Compose merge reference](https://docs.docker.com/reference/compose-file/merge/)): mappings such as `environment:` merge key by key; `volumes:` and `secrets:` entries merge by container target (same target replaces, others are appended) and `ports:` by host IP, published port, target and protocol; other lists are appended. To replace a whole list, tag it with `!override` (`!reset` removes it). Both tags need Docker Compose v2.24.4 or later as the provider (it bundles compose-go v2.0.0-rc.3, which introduced `!override`).

Precedence, highest first:

1. variables of the invoking shell (Compose interpolation and the `BOOELUO_*` pass-through variables),
2. `.env`,
3. the YAML configuration file,
4. built-in defaults.

Within the application configuration (items 1 to 3), a role's `<module>.postgres` settings and `BOOELUO_<MODULE>_POSTGRES_*` variables outrank the top-level `postgres` settings and `BOOELUO_POSTGRES_*` variables; see [Module overrides](#module-overrides-modulepostgres).

For AI the same order applies in two steps: on the host, `BOOELUO_AI_ENABLED`, `BOOELUO_AI_CONFIG_FILE` and `BOOELUO_AI_SECRETS_DIR` are taken from the shell first and from `.env` second; in the containers, the overlay sets `BOOELUO_PROVIDERS_*` variables, which override the `providers` section of the mounted YAML file. The provider file itself has no environment overrides: what it says is what is used.

Within one secret setting a file always wins over a direct value (see below). A Makefile variable given on the command line (`make compose-up COMPOSE_PROFILES=`) is an environment variable of the compose process and therefore beats `.env`; note that the Makefile sets `COMPOSE_PROFILES=bundled` by default.

## Secrets

Every secret setting accepts both a **file** and a **direct value**:

| Secret | File (recommended) | Direct value | Directory |
|---|---|---|---|
| PostgreSQL password | `postgres.password_file` / `BOOELUO_POSTGRES_PASSWORD_FILE` | `postgres.password` / `BOOELUO_POSTGRES_PASSWORD` | `password` of `postgres.cnpg_secret_dir` (lowest, see below) |
| NATS password | `nats.password_file` / `BOOELUO_NATS_PASSWORD_FILE` | `nats.password` / `BOOELUO_NATS_PASSWORD` | |
| API bearer token | `api.principals[].token_file` / `BOOELUO_API_PRINCIPAL_<NAME>_TOKEN_FILE` | `api.principals[].token` / `BOOELUO_API_PRINCIPAL_<NAME>_TOKEN` | |
| PostgreSQL CA, client certificate, client key | `postgres.sslrootcert`, `sslcert`, `sslkey` / `BOOELUO_POSTGRES_SSLROOTCERT`, `_SSLCERT`, `_SSLKEY` | `postgres.sslrootcert_pem`, `sslcert_pem`, `sslkey_pem` / `BOOELUO_POSTGRES_SSLROOTCERT_PEM`, `_SSLCERT_PEM`, `_SSLKEY_PEM` | `ca.crt`, `tls.crt`, `tls.key` of `postgres.tls_dir` / `BOOELUO_POSTGRES_TLS_DIR` |
| NATS CA, client certificate, client key | `nats.tls.ca_file`, `cert_file`, `key_file` / `BOOELUO_NATS_TLS_CA_FILE`, `_CERT_FILE`, `_KEY_FILE` | `nats.tls.ca`, `cert`, `key` / `BOOELUO_NATS_TLS_CA`, `_CERT`, `_KEY` | `ca.crt`, `tls.crt`, `tls.key` of `nats.tls.dir` / `BOOELUO_NATS_TLS_DIR` |
| Native API listener certificate and key (outside standard Compose) | `api.tls.cert_file`, `key_file` / `BOOELUO_API_TLS_CERT_FILE`, `_KEY_FILE` | `api.tls.cert`, `key` / `BOOELUO_API_TLS_CERT`, `_KEY` | `tls.crt`, `tls.key` of `api.tls.dir` / `BOOELUO_API_TLS_DIR` |

Provider API keys for AI are not settings of this file: they are referenced from the provider file by `api_key_file` or `api_key_env`, where configuring both is an error instead of a precedence ([Authentication and secret references](#authentication-and-secret-references)).

Rules (implemented once, in `internal/core/secrets`, for every setting and for future integrations):

- **File > directory key > direct value.** When more than one source is configured, the higher one is used and the role logs one warning at startup naming the setting and the sources (`postgres.password: file and direct value are both configured; using the file`), never a value. Within each kind, the environment variable replaces the YAML key.
- **Recommended:** files (Compose secrets under `/run/secrets/`, mounted directories) or values injected into the environment by an external secret store. Direct values in YAML are accepted but should not hold real secrets; the examples in this repository never do.
- **Environment values are not private.** A secret passed as an environment variable (direct passwords, tokens, inline PEM such as `BOOELUO_POSTGRES_SSLKEY_PEM`, `BOOELUO_NATS_TLS_KEY`, `BOOELUO_API_TLS_KEY`) is visible to anyone who can run `podman inspect` / `docker inspect` on the container, read `/proc/<pid>/environ` of the process (same user or root), or see the output of `compose config`, and it is inherited by child processes. Use files or secret directories for private keys and long-lived credentials; keep environment values for short-lived or low-impact settings.
- Passwords and tokens are single-line values: one trailing newline (`\n` or `\r\n`) is removed, anything else multi-line, empty or containing NUL is rejected; at most 4 KiB. TLS material is PEM text (surrounding whitespace trimmed, at least one PEM block, at most 1 MiB); private keys must be unencrypted. CA bundles must parse and certificate and key must match, checked at startup.
- Secret files and secret-directory keys must be regular files: they are opened non-blocking (`O_NONBLOCK`) and the opened descriptor is checked, so a FIFO, socket or device is rejected without blocking. The YAML configuration file is read the same way. A variable that is set but empty is an error.
- Secret values never appear in errors, warnings, logs, `%v` output or JSON.
- Everything is read once at startup (restart a role to pick up a rotated secret). Exception: when all PostgreSQL TLS material comes from plain files, the paths are handed to the PostgreSQL driver, which re-reads the client certificate for every new connection.

### Secret directories

A secret directory has one file per key. That is what a Compose bind mount of a directory provides, and it is also the layout of a mounted Kubernetes Secret, including the `..data` indirection (`password -> ..data/password`, `..data -> ..<timestamp>/`). Reads are confined to the directory (Go `os.Root`): symbolic links are followed only while they stay inside it, the final target must be a regular file, and keys are plain file names (no `/`, no leading dot, so `..data` itself can never be requested). A link that escapes the directory is an error.

**CloudNativePG-style application secret** (`postgres.cnpg_secret_dir` / `BOOELUO_POSTGRES_CNPG_SECRET_DIR`). CloudNativePG writes these keys into its `<cluster>-app` secret (type `kubernetes.io/basic-auth`): `username`, `user`, `password`, `dbname`, `host`, `port`, `pgpass`, `uri`, `jdbc-uri`, `fqdn-uri`, `fqdn-jdbc-uri` (source: [CloudNativePG, Connecting from an application](https://cloudnative-pg.io/docs/current/applications) and `CreateSecret` in [pkg/specs/secrets.go](https://github.com/cloudnative-pg/cloudnative-pg/blob/main/pkg/specs/secrets.go)). booeluo reads `username` (or `user`), `password`, `host`, `port` and `dbname`; `username` and `password` are required, the others optional, other keys are ignored. They fill `postgres.user`, `password`, `host`, `port` and `database` **only where these are not set explicitly**:

| Setting | Precedence (highest first) |
|---|---|
| host, port, database, user | `BOOELUO_POSTGRES_*` > YAML key > secret directory > default (port 5432) |
| password | password file (env > YAML) > direct password (env > YAML) > secret directory |

A role's `<module>.postgres` block takes precedence over all of these per setting and replaces the credential and TLS groups as a whole; see [Module overrides](#module-overrides-modulepostgres).

A key present in the YAML file counts as explicit even when it equals the default (`port: 5432`).

> **Compose:** the default stack sets these settings explicitly, so mounting a directory alone does not change the connection. [deploy/config/booeluo.compose.yaml](../deploy/config/booeluo.compose.yaml) sets `postgres.host`, `port`, `database` and `user`, and `deploy/compose.yaml` sets `BOOELUO_POSTGRES_PASSWORD_FILE` to the Compose secret. To take the connection from the directory, (1) use a local configuration without those four keys (copy [booeluo.local.example.yaml](../deploy/config/booeluo.local.example.yaml) to `deploy/config/booeluo.local.yaml`, delete them, and select it with `BOOELUO_CONFIG_FILE=./config/booeluo.local.yaml` in `.env`) or set `BOOELUO_POSTGRES_HOST`/`_PORT`/`_DATABASE`/`_USER` to the directory's values, and (2) point `BOOELUO_POSTGRES_PASSWORD_FILE` at the directory's `password` file in the override, as [compose.override.example.yaml](../deploy/compose.override.example.yaml) does. Any `BOOELUO_POSTGRES_HOST`/`_PORT`/`_DATABASE`/`_USER` in your shell or `.env` is passed through and wins too.

**TLS directory** (`postgres.tls_dir`, `nats.tls.dir`, or `api.tls.dir` outside standard Compose): the keys of a `kubernetes.io/tls` Secret, `tls.crt` and `tls.key` ([Kubernetes TLS Secrets](https://kubernetes.io/docs/concepts/configuration/secret/#tls-secrets)), plus `ca.crt` as used by cert-manager and CloudNativePG CA secrets. Each key is optional and is resolved per item: the directory must contain at least one key the setting uses, and certificate and key must be present together in the final result, so a directory with only `tls.crt` is fine when `key_file` (or the inline key) supplies the key. The api uses only `tls.crt` and `tls.key`; a directory with only `ca.crt` is rejected for the api with a clear error. Per item, the `*_file` setting wins over the directory key, which wins over inline PEM.

Compose example (directories exported from such Secrets, or created by hand):

```yaml
# deploy/compose.override.yaml (excerpt; see compose.override.example.yaml)
services:
  api:
    volumes:
      - /srv/booeluo/postgres-app:/run/secrets/postgres-app:ro   # username, password, host, port, dbname
    environment:
      BOOELUO_POSTGRES_CNPG_SECRET_DIR: /run/secrets/postgres-app
      BOOELUO_POSTGRES_PASSWORD_FILE: /run/secrets/postgres-app/password
```

Single files can also be Compose secrets (`secrets:` with `file:`), mounted at `/run/secrets/<name>` and referenced by a `*_FILE` variable, as the passwords and tokens are by default. The directory layout matches what CloudNativePG/Kubernetes mount, but no Kubernetes manifests are provided: the supported deployment is Compose.

### Local secret files

Processing PostgreSQL credentials are three separate files ([operations.md](operations.md#processing-database-roles)): `postgres_password` (the bundled server's administrator, used only by the server and the provisioning step), `postgres_migrator_password` (`migrate`, role `booeluo_migrator`) and `postgres_app_password` (`api`, `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion`, `worker-metadata`, role `booeluo_app`). `make bootstrap` and `make processing-db-secrets` (also run by `make processing-db-provision` and, with the Make fragment, by `make compose-up`) create the two role files add-only. Compose mounts each container's own file at `/run/secrets/postgres_password`, which is why the mounted configuration uses that path with `user: booeluo_app`; `migrate` overrides the user with `BOOELUO_MIGRATE_POSTGRES_USER` (default `booeluo_migrator`). `BOOELUO_POSTGRES_USER` (passed to the long-running roles) and `BOOELUO_MIGRATE_POSTGRES_USER` also name the roles that provisioning creates; `BOOELUO_POSTGRES_ADMIN_USER` (default `booeluo_processing`) names the administrator it logs in as.

`make secrets-init` creates `deploy/secrets/postgres_password`, `postgres_migrator_password`, `postgres_app_password`, `nats_password`, `api_admin_token` and `api_client_token` (48 characters each) with random alphanumeric values (starting with a letter, as NATS variable resolution requires). It never overwrites an existing file. The directory is made private to your user, while the files are world-readable so the container users can read the bind-mounted secrets. Only the `*.example` templates in that directory are committed. It also creates the directory `deploy/secrets/ai` for provider key files when it is missing (mode 0755 inside the private secrets directory) and never creates or reads a key file there. The Booru secrets are created separately by `make booru-secrets-init` ([booru.md](booru.md#secrets)).

## Sections

The ranges below are enforced at startup.

### `log`

| Key | Default | Allowed |
|---|---|---|
| `level` | `info` | `debug`, `info`, `warn`, `error` |
| `format` | `json` | `json`, `text` |

### `shutdown`

| Key | Default | Allowed |
|---|---|---|
| `timeout` | `30s` | 1s .. 10m; graceful drain deadline after SIGTERM/SIGINT |

### `postgres`

| Key | Default | Notes |
|---|---|---|
| `host` | none | required |
| `port` | `5432` | 1 .. 65535 |
| `database`, `user` | none | identifiers |
| `schema` | `public` | schema holding the processing tables; `^[a-z_][a-z0-9_]{0,62}$`, not `pg_*` or `information_schema`; see [Database schema](#database-schema) |
| `sslmode` | `disable` | see [TLS](#postgresql) |
| `sslrootcert`, `sslcert`, `sslkey` | empty | files; see [TLS](#postgresql) |
| `sslrootcert_pem`, `sslcert_pem`, `sslkey_pem`, `tls_dir` | empty | inline PEM / TLS directory; see [Secrets](#secrets) |
| `max_conns` | `10` | 1 .. 100 |
| `password_file`, `password` | none | see [Secrets](#secrets) |
| `cnpg_secret_dir` | empty | CloudNativePG-style secret directory; see [Secret directories](#secret-directories) |

#### Database schema

`postgres.schema` (`BOOELUO_POSTGRES_SCHEMA`) selects the PostgreSQL schema (namespace) that holds the processing tables and the `schema_migrations` history. Every role connects with the search path `"<schema>", public`: the schema first, quoted, then `public`, where the `pgvector` extension lives (just `public` for the default). This connection setting overrides any database or role default (`ALTER ROLE ... SET search_path`, the server's `"$user", public`). The name is validated strictly (lowercase letters, digits and `_`, at most 63 bytes, not a system schema), so it never needs quoting rules and is never interpolated as raw SQL. The setting applies to every role that uses PostgreSQL, which are all of them today; set the same value for `migrate` and the roles of one environment.

Sharing one database across environments: give each environment its own schema (for example `booeluo_dev` and `booeluo_staging`) with the same database and user, or different users. Each schema has its own tables, migration history, jobs, outbox and embeddings; nothing is visible across schemas. What is shared:

- the `vector` extension in `public` (created once per database by the first `migrate`);
- the migration advisory lock, which is database-wide, so `migrate` runs of different schemas run one after the other;
- connection limits, resources and backups of the database. The JetStream streams are not separated by schema: environments sharing a database still need separate NATS servers (or accounts).

A missing schema is never silently replaced by `public` (PostgreSQL itself skips missing schemas, and schemas the user has no `USAGE` on, on the search path): `migrate` fails with exit status 1, `migrate -verify` and role startup fail, and the `schema` health check reports `schema_missing`. Create the schema beforehand (`make processing-db-provision` with `BOOELUO_POSTGRES_SCHEMA=booeluo_staging` creates it owned by the migration role, or `CREATE SCHEMA booeluo_staging AUTHORIZATION booeluo_migrator;`) or run `migrate -create-schema` once (see [operations.md](operations.md#database-migrations)).

Required privileges:

| Who | Needs |
|---|---|
| `migrate` | `CREATE` on the database for `-create-schema` (only when the schema is missing); `USAGE` and `CREATE` on the schema (owning it is simplest); once per database, the right to create the `vector` extension in `public` (see below) |
| long-running roles (`api`, `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion`, `worker-metadata`) | `USAGE` on the schema and on `public`; `SELECT`, `INSERT`, `UPDATE`, `DELETE` on its tables and `USAGE` on its sequences. No DDL, no `TRUNCATE`, no ownership. |

Compose provisions exactly this: the migration role `booeluo_migrator` (no superuser) owns the schema objects, and the runtime role `booeluo_app` gets the role privileges through default privileges of the migration role, so later migrations need no manual grants (see [operations.md](operations.md#processing-database-roles)).

pgvector: migration `0001_init` runs `CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public` in every schema it migrates. Once the extension exists this is a no-op, but the first run needs the right to create the extension and `CREATE` on `public`. Since PostgreSQL 15, ordinary roles no longer have `CREATE` on `public` by default, so an administrator creates the extension beforehand: `CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;` (in Compose the provisioning step does).

A failed `migrate -create-schema` run can leave the newly created schema empty (the schema is created before the migrations run, and a failing migration rolls back only its own transaction). That is harmless: a retry finds the schema, uses it as is and applies the migrations.

#### Module overrides (`<module>.postgres`)

The top-level `postgres` block is the shared Processing baseline and keeps its resolution unchanged. A role may refine it with its own optional block; each role reads only its own block and its own `BOOELUO_<MODULE>_POSTGRES_*` variables:

| Block | Role | Environment variables |
|---|---|---|
| `api.postgres` | `api` | `BOOELUO_API_POSTGRES_*` |
| `coordinator.postgres` | `coordinator` | `BOOELUO_COORDINATOR_POSTGRES_*` |
| `outbox.postgres` | `outbox` | `BOOELUO_OUTBOX_POSTGRES_*` |
| `embedding.postgres` | `worker-embedding` | `BOOELUO_EMBEDDING_POSTGRES_*` |
| `ingestion.postgres` | `worker-ingestion` | `BOOELUO_INGESTION_POSTGRES_*` |
| `metadata.postgres` | `worker-metadata` | `BOOELUO_METADATA_POSTGRES_*` |
| `booru.postgres` | none (Moebooru's own database, deployment layer only) | `BOOELUO_BOORU_POSTGRES_*` (never read by a role) |

`migrate` has no block: it always uses the top-level `postgres` settings, with its own fixed pool of 2 connections (`postgres.max_conns` sizes only the long-running roles' pools).

A block accepts every key of `postgres` (`host`, `port`, `database`, `user`, `schema`, `sslmode`, `sslrootcert`, `sslrootcert_pem`, `sslcert`, `sslcert_pem`, `sslkey`, `sslkey_pem`, `tls_dir`, `max_conns`, `password_file`, `password`, `cnpg_secret_dir`); the variable is the upper-cased key, for example `BOOELUO_API_POSTGRES_MAX_CONNS`, `BOOELUO_EMBEDDING_POSTGRES_HOST`, `BOOELUO_API_POSTGRES_PASSWORD_FILE` or `BOOELUO_API_POSTGRES_SSLKEY_PEM`. A missing block, `{}` and a `postgres:` key with no value are the same: the role resolves exactly as without overrides. A key that is present is explicit even with a zero or default value (`port: 5432`); an explicit empty value (`host: ""`, `host:` with no value) or a set but empty variable is an error naming the module setting (`api.postgres.host is set but empty`), and so is an invalid value (`api.postgres.port "0" must be an integer between 1 and 65535`).

Precedence per setting for a role with a block, highest first:

| Setting | Precedence (highest first) |
|---|---|
| host, port, database, user | `BOOELUO_<MODULE>_POSTGRES_*` > `<module>.postgres.*` > `<module>.postgres.cnpg_secret_dir` > the resolved baseline (`BOOELUO_POSTGRES_*` > `postgres.*` > `postgres.cnpg_secret_dir` > default) |
| schema, sslmode, max_conns | `BOOELUO_<MODULE>_POSTGRES_*` > `<module>.postgres.*` > the resolved baseline (`BOOELUO_POSTGRES_*` > `postgres.*` > default) |
| credential group: password, password_file, cnpg_secret_dir | if the block sets any of them (YAML or variable): only the module's own sources, password file > direct password (variable over YAML in each) > the module's secret directory; otherwise the baseline's credentials unchanged |
| TLS group: sslrootcert, sslcert, sslkey, their `_pem` forms, tls_dir | if the block sets any of them: only the module's own TLS settings (file > directory key > inline); otherwise the baseline's TLS material unchanged |

Module YAML therefore outranks a baseline environment variable (the more specific scope wins): with `api.postgres.max_conns: 20` and `BOOELUO_POSTGRES_MAX_CONNS=7` the api uses 20 and every other role 7.

Rules:

- **Groups are replaced whole.** When a block sets any credential (or TLS) setting, no baseline source of that group is resolved or read: not `postgres.password_file`, `BOOELUO_POSTGRES_PASSWORD`, `postgres.cnpg_secret_dir`, nor the baseline TLS files, inline PEM or directory. Secrets of different scopes are never mixed. If the baseline takes host, port, user or database only from `postgres.cnpg_secret_dir`, a block that replaces the credential group must set those itself (and `postgres.database` must then be set explicitly); the loader says so.
- **Client certificates are bound to their target.** A block that changes host, port, database or user while inheriting the baseline client certificate and key is rejected; set the block's own TLS settings (a CA alone is enough when no client certificate is wanted). An inherited CA is fine.
- **Same logical database.** Every Processing role and `migrate` use the same logical writable database and schema. A block's `database` (also from its secret directory) and `schema` must equal the baseline's, otherwise startup fails (`api.postgres.database "x" must equal postgres.database "y"`). A different host or port may be an alias or proxy of the same database; the loader cannot prove that two endpoints reach the same database, so keep them pointing at the same server. `BOOELUO_POSTGRES_SCHEMA` still applies to every role.
- Validation runs on the role's effective settings: the worker rule `max_conns >= 2 x worker.concurrency + 1` uses the effective value and names `embedding.postgres.max_conns` when the block set it (for worker-ingestion: `ingestion.worker.concurrency` and `ingestion.postgres.max_conns`; for worker-metadata: `metadata.worker.concurrency` and `metadata.postgres.max_conns`).
- Warnings name the module setting (`api.postgres.password: file and direct value are both configured; using the file`).

**`booru.postgres`** configures Moebooru's own database for the deployment/native-configuration layer; no Go role opens a pool with it. Every role only checks its shape (no empty values, well-formed literals) and never looks up its variables or reads its secret files or directories. It inherits only endpoint settings from the baseline: `host`, `port`, `sslmode`, and (unless it sets any TLS setting) the baseline's `sslrootcert` path and inline `sslrootcert_pem`. It never inherits `user`, `database`, `schema`, `max_conns`, the credential group, `tls_dir` or a client certificate/key; `database`, `user` and a password source are required. The resolver is `config.ResolveBooruPostgres`.

**Diagnostics.** Every role accepts `-print-config`: it loads and validates the configuration for its role, prints the effective settings (YAML) and exits 0 without connecting to anything. PostgreSQL settings are printed per setting with their source: `default`, `yaml:<path>`, `env:<NAME>`, `cnpg:<dir>` or `inherited:postgres.<field>` (a block left the setting to the baseline). Secret values are never printed (`[REDACTED]`). At startup each role logs one `postgres configuration` line with the effective host, port, database, schema, user, sslmode, max_conns and their sources.

```yaml
# Independent pool sizes, one shared database
postgres:
  host: postgres
  database: booeluo_processing
  user: booeluo_app
  password_file: /run/secrets/postgres_password
api:
  postgres:
    max_conns: 20
embedding:
  postgres:
    max_conns: 5
    user: booeluo_embedding                          # its own role ...
    password_file: /run/secrets/embedding_password   # ... and credentials
```

### `nats`

| Key | Default | Notes |
|---|---|---|
| `url` | none | `nats://host:port` or `tls://host:port`; credentials in the URL are rejected |
| `user` | none | identifier |
| `password_file`, `password` | none | see [Secrets](#secrets) |
| `tls.ca_file`, `tls.cert_file`, `tls.key_file`, `tls.server_name` | empty | see [TLS](#nats) |
| `tls.ca`, `tls.cert`, `tls.key`, `tls.dir` | empty | inline PEM / TLS directory; see [Secrets](#secrets) |
| `connect_timeout` | `5s` | 1s .. 1m per connection attempt |
| `reconnect_wait` | `2s` | 100ms .. 1m, plus client jitter |
| `max_reconnects` | `60` | 1 .. 10000 |

The connection is named after the role and connects only to the configured server (discovered cluster URLs are ignored). The initial connection is not retried: the role exits non-zero and the container runtime restarts it. After a lost connection it reconnects at most `max_reconnects` times, then exits non-zero. Publishes are not buffered while disconnected; they fail fast and the outbox retries from the database.

### `outbox` (outbox role only)

| Key | Default | Allowed |
|---|---|---|
| `batch_size` | `16` | 1 .. 500 rows claimed per iteration |
| `poll_interval` | `1s` | 100ms .. 1m idle wait |
| `publish_timeout` | `5s` | 500ms .. 1m, publish plus PubAck wait |
| `claim_ttl` | `2m` | 5s .. 5m; must exceed `batch_size` × `publish_timeout` |
| `max_attempts` | `20` | 1 .. 1000 failed publishes, then the row is dead |
| `backoff_base` | `1s` | 100ms .. 1m; capped exponential backoff with jitter |
| `backoff_max` | `5m` | `backoff_base` .. 5m, so every retry stays within the JetStream duplicate window |

At startup the outbox also requires `shutdown.timeout` to exceed `publish_timeout` plus its 10s store timeout.

### `coordinator` (coordinator role only)

| Key | Default | Allowed |
|---|---|---|
| `poll_interval` | `1s` | 100ms .. 1m idle wait between ticks |
| `batch_size` | `64` | 1 .. 1000 candidates per phase per tick |
| `reclaim_batch_size` | `64` | 1 .. 1000 expired leases reclaimed per tick |
| `stale_dispatch_after` | `15m` | 30s .. 24h; keep it above AckWait 60s × MaxDeliver 10 plus queueing delay |
| `max_redispatches` | `3` | 0 .. 100 lost dispatches per step, then `redispatch_exhausted` |
| `retry_backoff_base` | `2s` | 100ms .. 1h; backoff before a step whose lease expired is due again |
| `retry_backoff_max` | `5m` | `retry_backoff_base` .. 24h |

### `worker` (worker-embedding role only)

The bounds follow the provisioned JetStream consumer (AckWait 60s, MaxDeliver 10, MaxAckPending 64, MaxRequestExpires 30s); a unit test checks them.

| Key | Default | Allowed |
|---|---|---|
| `concurrency` | `1` | 1 .. 64 attempts in flight |
| `lease_duration` | `30s` | 5s .. 10m database lease per attempt |
| `renew_interval` | `10s` | 500ms .. 30s and at most `lease_duration` / 2 |
| `handler_timeout` | `2m` | 1s .. 10m |
| `store_timeout` | `5s` | 500ms .. 1m per database call or ack; at most `lease_duration` − `renew_interval` |
| `fetch_max_wait` | `10s` | 500ms .. 30s per pull request |
| `nak_delay` | `5s` | 100ms .. 5m redelivery delay after a database or commit error |
| `drain_deadline` | `15s` | 1s .. 5m |
| `retry_backoff_base` | `2s` | 100ms .. 1h; backoff before a transiently failed step is retried (full jitter) |
| `retry_backoff_max` | `5m` | `retry_backoff_base` .. 24h |
| `fixture_root` | `/var/lib/booeluo/fixtures` | read-only registered fixtures |
| `staging_root` | empty | optional; read-only staged uploads (the api's `api.uploads.staging_root`) |
| `max_input_bytes` | `67108864` (64 MiB) | 1 .. 1 GiB per input read |

Additional rules for the worker role:

- `fetch_max_wait` + `renew_interval` + `store_timeout` must be below 60s (the consumer's AckWait).
- `shutdown.timeout` must exceed `drain_deadline` + 2 × `store_timeout`.
- `postgres.max_conns` must be at least 2 × `concurrency` + 1.

### `ingestion` (worker-ingestion role only)

The storage ingestion worker (Compose service `worker-ingestion`, profile `ingestion`): it uploads storage-plan inputs to the Booru, reads them back and binds them ([booru.md](booru.md#storage-ingestion)). It also requires the [`booru`](#booru-roles-that-require-the-booru) client block, PostgreSQL and NATS; its own PostgreSQL refinement is `ingestion.postgres` ([Module overrides](#module-overrides-modulepostgres)). Every other role ignores the section, and worker-ingestion ignores the `worker` section.

`ingestion.worker` has the keys, bounds and rules of [`worker`](#worker-worker-embedding-role-only) (same JetStream consumer contract), reported as `ingestion.worker.*`, with these differences: `staging_root` is **required** (the staging volume, read-only), `fixture_root` is unused (accepted and ignored), `handler_timeout` defaults to `6m` because one attempt may upload (`booru.http.upload_timeout`, default 5m) and then read the post and its original back (`booru.http.request_timeout`, default 30s), and `retry_backoff_base` defaults to `30s` to space out transient Booru failures. An uncertain upload may be re-sent only after `booru.http.upload_timeout` + `visibility_window`; the attempt that finds it not yet allowed (`booru_reconcile_wait`) asks the runtime to retry no earlier than that (the retry delay is max(backoff, remaining wait + 1s), capped at 24h), so `retry_backoff_*` no longer has to be sized to that wait. Attempt budget: each send costs at most three of the step's 8 attempts (send, one wait, re-send), so `max_sends` above 3 can end with `attempts_exhausted` (unresolved) instead of the send limit; the wait itself adds up to `upload_timeout` + `visibility_window` of latency per uncertain send, independent of `max_attempts`.

| Key | Environment | Default | Allowed |
|---|---|---|---|
| `worker.concurrency` | `BOOELUO_INGESTION_WORKER_CONCURRENCY` | `1` | 1 .. 64 |
| `worker.lease_duration` | `BOOELUO_INGESTION_WORKER_LEASE_DURATION` | `30s` | 5s .. 10m |
| `worker.renew_interval` | `BOOELUO_INGESTION_WORKER_RENEW_INTERVAL` | `10s` | 500ms .. 30s and at most `lease_duration` / 2 |
| `worker.handler_timeout` | `BOOELUO_INGESTION_WORKER_HANDLER_TIMEOUT` | `6m` | 1s .. 10m; must exceed `booru.http.upload_timeout` + `booru.http.request_timeout` |
| `worker.store_timeout` | `BOOELUO_INGESTION_WORKER_STORE_TIMEOUT` | `5s` | 500ms .. 1m; at most `lease_duration` − `renew_interval` |
| `worker.fetch_max_wait` | `BOOELUO_INGESTION_WORKER_FETCH_MAX_WAIT` | `10s` | 500ms .. 30s |
| `worker.nak_delay` | `BOOELUO_INGESTION_WORKER_NAK_DELAY` | `5s` | 100ms .. 5m |
| `worker.drain_deadline` | `BOOELUO_INGESTION_WORKER_DRAIN_DEADLINE` | `15s` | 1s .. 5m |
| `worker.retry_backoff_base` | `BOOELUO_INGESTION_WORKER_RETRY_BACKOFF_BASE` | `30s` | 100ms .. 1h (full jitter) |
| `worker.retry_backoff_max` | `BOOELUO_INGESTION_WORKER_RETRY_BACKOFF_MAX` | `5m` | `retry_backoff_base` .. 24h |
| `worker.staging_root` | `BOOELUO_INGESTION_WORKER_STAGING_ROOT` | none | **required**; the api's `api.uploads.staging_root` volume, mounted read-only |
| `worker.max_input_bytes` | `BOOELUO_INGESTION_WORKER_MAX_INPUT_BYTES` | `67108864` (64 MiB) | 1 .. 1 GiB per input read |
| `visibility_window` | `BOOELUO_INGESTION_VISIBILITY_WINDOW` | `30s` | 1s .. 10m; after an uncertain send, the post is only looked up until `booru.http.upload_timeout` + `visibility_window` after that send; then a tagless re-send of the identical bytes is allowed |
| `max_sends` | `BOOELUO_INGESTION_MAX_SENDS` | `3` | 1 .. 10 sends of one upload operation across all attempts; then the storage becomes `unresolved` |

Additional rules (reported for worker-ingestion):

- `ingestion.worker.fetch_max_wait` + `renew_interval` + `store_timeout` must be below 60s (the consumer's AckWait).
- `shutdown.timeout` must exceed `ingestion.worker.drain_deadline` + 2 × `ingestion.worker.store_timeout`.
- `postgres.max_conns` (or `ingestion.postgres.max_conns`) must be at least 2 × `ingestion.worker.concurrency` + 1.
- `booru.enabled` must be true (the role cannot run without the Booru).
- `ingestion.worker.handler_timeout` must exceed `booru.http.upload_timeout` + `booru.http.request_timeout` (checked by worker-ingestion at startup; it refuses to start otherwise): an attempt must have room to verify after a full-length upload.

The Compose configuration sets the whole section explicitly. The worker's loopback readiness address is `health.listen_address` (Compose: `127.0.0.1:9104`, `BOOELUO_INGESTION_HEALTH_ADDRESS`).

### `metadata` (worker-metadata role only)

The source metadata worker (Compose service `worker-metadata`, profile `metadata`): it reads the original metadata of stored posts through the Booru API and records versioned snapshots ([booru.md](booru.md#source-metadata)). It runs the `metadata` step of the plans `p1-storage-v2` and `p1-metadata-refresh-v1`. It also requires the [`booru`](#booru-roles-that-require-the-booru) client block (read use only: it never uploads, edits or deletes), PostgreSQL and NATS; its own PostgreSQL refinement is `metadata.postgres` ([Module overrides](#module-overrides-modulepostgres)). Every other role ignores the section, and worker-metadata ignores the `worker` and `ingestion` sections.

`metadata.worker` has the keys, bounds and rules of [`worker`](#worker-worker-embedding-role-only) (same JetStream consumer contract), reported as `metadata.worker.*`, with these differences: `fixture_root`, `staging_root` and `max_input_bytes` are unused (accepted and ignored; the worker never reads image inputs and has no environment variable for them), and `retry_backoff_base` defaults to `30s` because a transient failure is usually an unreachable Booru: the step's 6 attempts should span an outage of minutes instead of being spent within seconds (the backoff uses full jitter, so this is an average, not a guaranteed minimum; a job whose attempts ran out during a long outage is recovered with `POST /v1/jobs/{id}/retry` or a metadata refresh — storage is never affected).

| Key | Environment | Default | Allowed |
|---|---|---|---|
| `worker.concurrency` | `BOOELUO_METADATA_WORKER_CONCURRENCY` | `1` | 1 .. 64 |
| `worker.lease_duration` | `BOOELUO_METADATA_WORKER_LEASE_DURATION` | `30s` | 5s .. 10m |
| `worker.renew_interval` | `BOOELUO_METADATA_WORKER_RENEW_INTERVAL` | `10s` | 500ms .. 30s and at most `lease_duration` / 2 |
| `worker.handler_timeout` | `BOOELUO_METADATA_WORKER_HANDLER_TIMEOUT` | `2m` | 1s .. 10m; must exceed `booru.http.request_timeout` + 2 × `metadata.worker.store_timeout` |
| `worker.store_timeout` | `BOOELUO_METADATA_WORKER_STORE_TIMEOUT` | `5s` | 500ms .. 1m; at most `lease_duration` − `renew_interval` |
| `worker.fetch_max_wait` | `BOOELUO_METADATA_WORKER_FETCH_MAX_WAIT` | `10s` | 500ms .. 30s |
| `worker.nak_delay` | `BOOELUO_METADATA_WORKER_NAK_DELAY` | `5s` | 100ms .. 5m |
| `worker.drain_deadline` | `BOOELUO_METADATA_WORKER_DRAIN_DEADLINE` | `15s` | 1s .. 5m |
| `worker.retry_backoff_base` | `BOOELUO_METADATA_WORKER_RETRY_BACKOFF_BASE` | `30s` | 100ms .. 1h (full jitter) |
| `worker.retry_backoff_max` | `BOOELUO_METADATA_WORKER_RETRY_BACKOFF_MAX` | `5m` | `retry_backoff_base` .. 24h |

Additional rules (reported for worker-metadata):

- `metadata.worker.fetch_max_wait` + `renew_interval` + `store_timeout` must be below 60s (the consumer's AckWait).
- `shutdown.timeout` must exceed `metadata.worker.drain_deadline` + 2 × `metadata.worker.store_timeout`.
- `postgres.max_conns` (or `metadata.postgres.max_conns`) must be at least 2 × `metadata.worker.concurrency` + 1.
- `booru.enabled` must be true (the role cannot run without the Booru).
- `metadata.worker.handler_timeout` must exceed `booru.http.request_timeout` + 2 × `metadata.worker.store_timeout` (configuration error, also checked by worker-metadata at startup): an attempt reads its stored binding, reads the post with its tag types in one bounded request and may record a failure before the commit.

The Compose configuration sets the whole section explicitly. The worker's loopback readiness address is `health.listen_address` (Compose: `127.0.0.1:9105`, `BOOELUO_METADATA_HEALTH_ADDRESS`).

### `health`

| Key | Roles | Default | Allowed |
|---|---|---|---|
| `listen_address` | coordinator, outbox, worker-embedding, worker-ingestion, worker-metadata | empty (disabled) | loopback `host:port` only: `127.0.0.0/8`, `::1` or `localhost`, port 1..65535 |
| `heartbeat_interval` | api, coordinator, outbox, worker-embedding, worker-ingestion, worker-metadata | `10s` | 1s .. 5m |
| `stale_after` | same | 3 × `heartbeat_interval` | 2 × `heartbeat_interval` .. 1h |
| `retention` | same (applied by the coordinator) | `24h` | 10m .. 30d, at least 2 × `stale_after` |
| `instance_label` | same | empty | `^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$` |

`listen_address` is a small HTTP listener with `GET /health/live` (200 while the role's main loop makes progress, independent of dependencies) and `GET /health/ready` (200 when the role is live and its dependencies are available; otherwise 503 with the name of the failed check; cached for one second). The exact conditions per role are in [operations.md](operations.md#health-and-metrics). It exists for the container health check: `<role> -healthcheck` loads the same configuration, probes this endpoint and exits 0 or 1. The endpoints are unauthenticated, so non-loopback addresses are rejected. The api ignores this key; its `-healthcheck` probes `/health/ready` on its own `api.listen_address`. Compose sets `BOOELUO_HEALTH_LISTEN_ADDRESS` per role (127.0.0.1:9101 coordinator, :9102 outbox, :9103 worker-embedding, :9104 worker-ingestion, :9105 worker-metadata); processes that share a network namespace need distinct ports.

The other keys configure the heartbeat every long-running role records in PostgreSQL for the admin view `GET /v1/system/health` (see [operations.md](operations.md#system-health-view)): how often (`heartbeat_interval`), when an instance that stopped refreshing is shown as stale (`stale_after`, recorded with each row, so roles may use different values), how long rows of stopped and stale instances are kept (`retention`; the coordinator deletes older rows) and an optional label shown with the instance (`instance_label`; host names are never recorded, the instance ID is a random UUID). Environment overrides: `BOOELUO_HEALTH_HEARTBEAT_INTERVAL`, `BOOELUO_HEALTH_STALE_AFTER`, `BOOELUO_HEALTH_RETENTION`, `BOOELUO_HEALTH_INSTANCE_LABEL`. `migrate` ignores the section.

### `api` (api role only)

| Key | Default | Allowed |
|---|---|---|
| `listen_address` | `127.0.0.1:8080` | Compose sets `0.0.0.0:8080` inside the container |
| `principals` | none | 1 .. 32 entries of `name` (`^[a-z][a-z0-9_]{0,31}$`), `role` (`client` or `admin`), `token_file` (recommended) or `token` |
| `tls.cert_file`, `tls.key_file` | empty | [Native API listener](#api-listener) only; rejected in standard Compose |
| `tls.cert`, `tls.key`, `tls.dir` | empty | Native listener only; [inline PEM or TLS directory](#secrets) |
| `max_body_bytes` | `16384` | 1 KiB .. 1 MiB per JSON request body |
| `read_header_timeout` | `5s` | 1s .. 1m, at most `read_timeout` |
| `read_timeout` | `15s` | 1s .. 5m; also bounds upload bodies |
| `write_timeout` | `30s` | 1s .. 5m; lifted for SSE streams |
| `idle_timeout` | `1m` | 1s .. 10m |
| `metadata_stale_after` | `720h` (30 days) | 1m .. 87600h; source metadata whose last successful observation is older is reported as `stale` in job snapshots (derived when read; nothing refreshes automatically — use `POST /v1/jobs/{id}/metadata/refresh`). Environment `BOOELUO_API_METADATA_STALE_AFTER`; Go duration syntax only (`720h`, not `30d`) |
| `metadata_refresh_min_interval` | `1m` | 0 .. 24h; per asset revision cooldown of a non-admin's `POST /v1/jobs/{id}/metadata/refresh`: a new refresh while the revision's last metadata attempt or refresh request is younger is `429 metadata_refresh_too_soon` with `Retry-After` (a key replay and an in-progress refresh are still returned). `0` disables it; admins are exempt. Environment `BOOELUO_API_METADATA_REFRESH_MIN_INTERVAL` |
| `request_timeout` | `10s` | 1s .. 2m, below `write_timeout` |
| `default_page_size` | `20` | 1 .. `max_page_size` |
| `max_page_size` | `100` | 1 .. 500 |
| `sse.poll_interval` | `1s` | 100ms .. 30s database polling per stream |
| `sse.keepalive_interval` | `15s` | 1s .. 5m and at least `sse.poll_interval` |
| `sse.max_duration` | `30m` | 1m .. 24h per stream |
| `sse.max_connections` | `64` | 1 .. 10000 concurrent streams |
| `sse.batch_size` | `100` | 1 .. 1000 events per poll |

Tokens must be 32 .. 1024 printable ASCII characters and unique per principal. A `client` submits and sees its own jobs; an `admin` sees all jobs and may call `/v1/workers`, `/v1/system/health` and `/metrics`.

#### `api.uploads`

Staged uploads (`POST /v1/uploads`) and the staging cleanup loop. See [architecture.md](architecture.md#staged-uploads) for the behaviour.

| Key | Default | Allowed |
|---|---|---|
| `default_plan` | `p0-embedding-v1` | plan of an upload without `?plan=`; the storage plans are selected explicitly with `?plan=p1-storage-v1` (storage only) or `?plan=p1-storage-v2` (storage, then source metadata; recommended for new storage uploads) (see `api/openapi.yaml`). `p1-metadata-refresh-v1` is never an upload plan: refresh jobs are created only by the refresh endpoint |
| `enabled` | `false` | the Compose configuration enables it |
| `staging_root` | empty | absolute, existing, writable directory; required when enabled |
| `max_bytes` | `16777216` (16 MiB) | 64 B .. 256 MiB per upload |
| `max_pixels` | `16777216` (4096²) | 1 .. 268435456 (2²⁸) |
| `allowed_formats` | `[png, jpeg, ppm]` | subset of `png`, `jpeg`, `ppm` |
| `quota_bytes` | `1073741824` (1 GiB) | `max_bytes` .. 1 TiB; finalized files plus uploads in progress |
| `max_bytes_per_principal` | `0` (derived: `max(max_bytes, quota_bytes / 4)`) | `0` or `max_bytes` .. `quota_bytes`; staged bytes one non-admin principal may hold (its retained inputs plus its uploads in progress), so one client cannot fill the global quota; beyond it `507 staging_principal_quota_exceeded`. Admins are bound by `quota_bytes` only. Environment `BOOELUO_API_UPLOADS_MAX_BYTES_PER_PRINCIPAL` |
| `max_files_per_principal` | `0` (derived: `10000`) | `0` or 1 .. 1048576 staged inputs per non-admin principal, counted like `max_bytes_per_principal`. Environment `BOOELUO_API_UPLOADS_MAX_FILES_PER_PRINCIPAL` |
| `cleanup.interval` | `1m` | 1s .. 1h between cleanup ticks |
| `cleanup.orphan_grace` | `1h` | 10m .. 7d before unregistered or stale temporary files are removed |
| `cleanup.retention` | `24h` | 1m .. 90d after the last job activity before an unreferenced input is released |
| `cleanup.failed_unsent_retention` | `168h` | `cleanup.retention` .. 8760h (0 is refused) after the last job activity before a storage-plan upload that never sent anything to the Booru but has a `failed` job is discarded (one whose jobs were all canceled uses `cleanup.retention`), so the operator can fix the cause (Booru credentials or endpoint, a missing ingestion worker) and retry first ([booru.md](booru.md#staging-retention)). Raising `cleanup.retention` above it requires raising this key too. Environment `BOOELUO_API_UPLOADS_CLEANUP_FAILED_UNSENT_RETENTION` |
| `cleanup.batch_size` | `100` | 1 .. 1000 removals and releases per tick |
| `cleanup.release_transformed` | `false` | release the staged original of a storage-plan upload that Moebooru stored transformed (e.g. a JPEG whose metadata it stripped); by default those originals are kept until a retention policy is approved ([booru.md](booru.md#staging-retention)) |

The staging volume is not size-limited by Compose; keep `quota_bytes` below the free space of its file system.

The per-principal bounds count a principal's staged inputs whose files are retained (P0 inputs until released; storage-plan inputs until released after verified storage or discarded) plus its uploads in progress in the api process. The upload is checked before anything is written (against the database and the in-progress uploads, under one lock) and again in the transaction that accepts it (serialized per principal), so concurrent uploads of one principal cannot exceed the bound together. A storage-plan upload that never sent anything to the Booru is discarded, and stops counting, after `cleanup.retention` when all its jobs were canceled or after `cleanup.failed_unsent_retention` when one failed ([booru.md](booru.md#staging-retention)); an uncertain or unresolved one keeps counting until an operator resolves it.

#### `api.session`, `api.cors`, `api.ui` (browser UI)

Browser login and UI hosting (S7a). Everything is off by default. The details are in [ui-development.md](ui-development.md).

| Key | Default | Allowed |
|---|---|---|
| `session.enabled` | `false` | enables `POST /v1/session`, which exchanges a principal token for an `HttpOnly`, `SameSite=Strict` session cookie with CSRF protection for unsafe methods |
| `session.ttl` | `12h` | 1m .. 720h absolute session lifetime |
| `session.idle_timeout` | `2h` | 1m .. `session.ttl` |
| `session.allow_admin` | `false` | allow administrator sessions; otherwise admins use bearer tokens only |
| `session.admin_ttl` | `1h` | 1m .. `session.ttl` |
| `session.secure_cookie` | `true` | `false` only on a loopback listener without TLS (local development) |
| `session.max_sessions` | `1024` | 1 .. 100000 in memory; the least recently used session is evicted |
| `session.max_login_failures` | `10` | 1 .. 1000 failed logins per client address per minute before `429` |
| `cors.allowed_origins` | `[]` | exact lower-case `scheme://host[:port]` origins allowed cross-origin with credentials (empty: same origin only) |
| `ui.dir` | empty | absolute directory containing a built SPA (`index.html` required) to serve from the API's origin with a strict CSP |

#### `api.booru`, `api.media`, `api.system` (backend for the UI)

| Key | Default | Allowed |
|---|---|---|
| `booru.enabled` | `false` in bare configuration; `true` in shipped Compose YAMLs | serves `/v1/booru/*` through the Moebooru adapter. The `booru` section becomes required for the api role |
| `booru.edits` | `off` | `off`, `guarded` (needs the writeback guard patch on the Booru; edits send the `booeluo_expected_tags` precondition) or `unguarded` (best-effort `change` check; refused while `writeback.production` is true, so disposable Booru only). Deleting is administrator only, a soft delete, and refused for a post bound to an active asset without an open deletion intent |
| `media.artifact_root` | empty | absolute directory of derivatives (the same as `attributes.artifact_root`); enables `media/sample` and region crops |
| `media.max_bytes` | `67108864` | 1 MiB .. 1 GiB per artifact body |
| `system.nats_monitors` | `[]` | up to 16 `{backend, url}` NATS monitoring endpoints (loopback, private or single-label service host) read by `GET /v1/system/messaging` for streams and consumers |

### `booru` (roles that require the Booru)

The Booru (Moebooru) HTTP client. Its settings are resolved and validated only for a role that requires the Booru dependency: `worker-ingestion` and `worker-metadata`. For every other role the block is ignored: no `BOOELUO_BOORU_*` variable is looked up and no Booru secret file is read. The Compose configuration carries the client block (`enabled`, `instance_id: local-moebooru`, `endpoint: http://moebooru:3000`, `auth.username: booeluo_service`, `auth.api_key_file: /run/secrets/moebooru_service_api_key`); Compose passes the client variables below and mounts the key only into `worker-ingestion` and `worker-metadata` (which uses it for reads only). `booru.postgres` and `booru.migration.postgres` are Moebooru's own database settings, used only by the deployment layer (`booru-config`, see [`postgres`](#postgres)); no role ever resolves them, whether or not it requires the Booru.

| Key | Environment | Default | Allowed |
|---|---|---|---|
| `enabled` | `BOOELUO_BOORU_ENABLED` | `false` | when false nothing else is read or validated and the client refuses to start |
| `adapter` | `BOOELUO_BOORU_ADAPTER` | `moebooru` | `moebooru` only |
| `instance_id` | `BOOELUO_BOORU_INSTANCE_ID` | none | required; `^[a-z][a-z0-9_-]{0,62}$`; the stable collection identity: external post IDs are scoped by it, so never change it when the endpoint changes |
| `endpoint` | `BOOELUO_BOORU_ENDPOINT` | none | required; internal base URL for server-to-server calls: absolute `http` or `https`, optional path prefix, no credentials, query or fragment |
| `public_url` | `BOOELUO_BOORU_PUBLIC_URL` | empty | optional browser-facing origin, same rules; never used for server-to-server calls and not evidence that a file is public |
| `auth.username` | `BOOELUO_BOORU_AUTH_USERNAME` | none | required; the service account (no whitespace, at most 100 bytes) |
| `auth.api_key_file`, `auth.api_key` | `BOOELUO_BOORU_AUTH_API_KEY_FILE`, `BOOELUO_BOORU_AUTH_API_KEY` | none | required; see [Secrets](#secrets) (file > direct value, environment over YAML in each); no whitespace |
| `http.connect_timeout` | `BOOELUO_BOORU_HTTP_CONNECT_TIMEOUT` | `5s` | 100ms .. 1m, TCP connect and TLS handshake |
| `http.request_timeout` | `BOOELUO_BOORU_HTTP_REQUEST_TIMEOUT` | `30s` | 1s .. 10m per read, including reading an original to the end |
| `http.upload_timeout` | `BOOELUO_BOORU_HTTP_UPLOAD_TIMEOUT` | `5m` | 1s .. 1h per upload, including the response |
| `http.max_upload_bytes` | `BOOELUO_BOORU_HTTP_MAX_UPLOAD_BYTES` | `67108864` (64 MiB) | 1 .. 1 GiB; larger uploads are refused before anything is sent |
| `http.max_original_bytes` | `BOOELUO_BOORU_HTTP_MAX_ORIGINAL_BYTES` | `134217728` (128 MiB) | 1 .. 1 GiB per original read back |
| `http.max_response_bytes` | `BOOELUO_BOORU_HTTP_MAX_RESPONSE_BYTES` | `4194304` (4 MiB) | 4 KiB .. 64 MiB per JSON response |
| `tls.ca_file`, `tls.ca` | `BOOELUO_BOORU_TLS_CA_FILE`, `BOOELUO_BOORU_TLS_CA` | system roots | PEM CA bundle (file > inline); only with an `https` endpoint |
| `tls.server_name` | `BOOELUO_BOORU_TLS_SERVER_NAME` | endpoint host | only with an `https` endpoint |

Unset or zero timeouts and limits take the default. A variable that is set but empty is an error.

Behavior of the client (verified against the pinned Moebooru revision):

- **Authentication.** The account name and API key are sent as the request parameters `username` and `api_key`: multipart form fields on uploads, query parameters on reads (Moebooru's `post.json` is GET-only). Moebooru filters `api_key` from its own log (`[FILTERED]`), but a reverse proxy in front of it may log query strings: do not log them there, or reach Moebooru directly on the private network. The account needs level 30 (Privileged) or higher, otherwise uploads stay pending. The client never logs, and its errors never contain, the key, a credentialed URL or request/response bodies.
- **Transport.** TLS verification is always on. `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` are ignored: the client always connects directly to `endpoint`. API requests never follow redirects. Originals are read only from the endpoint's origin (scheme, host and port): a reported file URL or redirect to any other origin is refused, and no credentials are sent with original reads. Moebooru serves originals without any access control, which is why it must stay on a private network.
- **Uploads** go to `POST <endpoint>/post/create.json`, always with the file (a source URL is only an attribution string; empty files are refused because Moebooru would otherwise download an `http(s)` source itself). Tags must not contain whitespace and must not be Moebooru metatags (`pool:`, `-pool:`, `rating:`, `parent:`, `child:`, bare `q`/`s`/`e`). `md5=` is never sent (Moebooru deletes the new post when it differs, which JPEG metadata stripping causes). Outcomes: new post; duplicate (HTTP 423, the existing post, whose tags Moebooru merges with the submitted ones); invalid input (420, 424); throttled (421); unauthorized (403); unavailable (nothing sent: connection refused, DNS, TLS handshake); **uncertain** (anything after the request body may have reached Moebooru: timeout, connection loss, 5xx, an unexpected or unparsable answer). An uncertain upload may still create a post, possibly visible only a moment later; it is never retried blindly.
- **Stored content.** Moebooru strips JPEG comment/IPTC/XMP segments and the EXIF thumbnail before storing, so the reported MD5 (and the bytes served) can differ from the uploaded bytes; other formats are stored unchanged. Lookups by content use the stored MD5.

### `providers` (api, worker-vision, worker-embedding, migrate)

Tells a role whether AI is enabled and where the provider file is. In Compose, leave the section as it is in the YAML file: the AI overlay sets it through the environment ([Deployment switch](#deployment-switch-env)). Set it by hand only for a role started outside Compose. Every other role ignores the section.

| Key | Environment | Default | Allowed |
|---|---|---|---|
| `enabled` | `BOOELUO_PROVIDERS_ENABLED` | unset | `true` or `false`. Unset: AI is enabled exactly when `config_file` is set. `false` disables every provider-backed feature even with a file configured, so the file can stay in place. `true` requires `config_file`. |
| `config_file` | `BOOELUO_PROVIDERS_CONFIG_FILE` | empty | absolute path of the [provider file](#provider-file-version-2) (Compose: `/etc/booeluo/providers.yaml`) |
| `secrets_dir` | `BOOELUO_PROVIDERS_SECRETS_DIR` | the directory of `config_file` | absolute directory that relative `api_key_file` and `tls` paths of a version-2 provider file are resolved against (Compose: `/run/secrets/ai`) |
| `artifact_root` | `BOOELUO_PROVIDERS_ARTIFACT_ROOT` | empty | absolute root of the stored derivatives, the same directory as `attributes.artifact_root`; required for `worker-vision` and, when AI is enabled, `worker-embedding` (Compose: `/var/lib/booeluo/artifacts`) |
| `ledger.script` | `BOOELUO_PROVIDERS_LEDGER_SCRIPT` | empty | absolute path of the legacy campaign ledger script. Only for a [legacy provider file](#legacy-provider-file); an error with a version-2 file |
| `ledger.dir` | `BOOELUO_PROVIDERS_LEDGER_DIR` | empty | legacy test ledger directory; accepted only for a loopback provider endpoint |
| `ledger.python` | none | `python3` | legacy ledger interpreter |
| `ledger.phase` | none | `smoke` | `smoke` or `campaign` (legacy ledger) |
| `ledger.timeout` | none | `30s` | 1s .. 5m per legacy ledger call |

What each role does with it:

| Role | Uses |
|---|---|
| `migrate` | validates the provider file and, for a version-2 file, registers its profiles, vector space and budget accounts on every run. It never reads a key. |
| `api` | text query embedding, text rerank, the plan availability of uploads and `GET /v1/system/ai` |
| `worker-vision` | the vision, region detection and comparison steps. It only runs provider steps, so it refuses to start while AI is disabled. |
| `worker-embedding` | with AI enabled, additionally the `embed_image` and `index` steps |

When AI is enabled, a provider file that cannot be used stops `migrate`, and the roles above do not start: fix the file (`make ai-check` lists every problem) or disable AI. Enabling AI never authorizes a paid call or an image transfer by itself; the budget account and the per-asset transfer approval still decide.

### `vision` (worker-vision role only)

| Key | Default | Allowed |
|---|---|---|
| `region_mode` | `characters` | when region detection and comparison run: `always`, `characters`, or `never`. Legacy vision v1 keeps its ACG/mixed/character rule; vision v2 uses visible subject counts, and automatic comparison has a separate fictional-character origin gate even in `always` mode. |
| `compare_candidates` | `8` | 1 .. 8 retrieval candidates that comparison pairs are planned from |
| `worker.*` | `concurrency` 1, `lease_duration` 60s, `renew_interval` 20s, `handler_timeout` 4m, `retry_backoff_base` 30s, `retry_backoff_max` 10m, `max_input_bytes` 4 MiB; otherwise as [`worker`](#worker-worker-embedding-role-only) | the keys and bounds of `worker`, reported as `vision.worker.*`; `fixture_root` and `staging_root` are unused. `shutdown.timeout` must exceed `vision.worker.drain_deadline` + 2 x `vision.worker.store_timeout`. |

## Cross-section rules

- `worker.max_input_bytes` must be at least `api.uploads.max_bytes`, or the worker could not read accepted uploads. When one file configures both (uploads enabled and `worker.staging_root` set, as the Compose configuration does), the loader rejects a violation for both the api and the worker role. With separate files per role, keep it by hand.
- `worker.staging_root` must point at the same directory (volume) as `api.uploads.staging_root`; the worker mounts it read-only.
- `ingestion.worker.max_input_bytes` must be at least `api.uploads.max_bytes` (uploads enabled and `ingestion.worker.staging_root` set); checked for the api and worker-ingestion roles when one file configures both, like the rule above. `ingestion.worker.staging_root` must point at the same volume as `api.uploads.staging_root`.
- `booru.auth.username` must name the account the Moebooru setup task creates (`booru.auth.username` of the Moebooru containers' configuration, [booru.md](booru.md#configuration)).

## AI providers

AI (provider-backed vision, embeddings, text rerank, region detection and image comparison) is optional. The dev `.env.example` enables it when copied; without a setting the Makefile falls back to false. This section is the reference for everything that configures it. The step-by-step procedure is in [installation.md](installation.md#ai-providers); operating it is in [operations.md](operations.md#ai-services).

Three layers are involved, and each has one job:

| Layer | File | Job |
|---|---|---|
| Deployment switch | `.env` | turns the AI overlay on and says where the provider file and the key directory are on the host |
| Application setting | the `providers` section, set through the environment by the overlay | tells each service whether AI is enabled and where the provider file and key directory are inside the container |
| Provider file | `deploy/config/providers.yaml` | connections, models, routing and budget accounts. It never holds a key. |

Verification status: this configuration path was verified with mock providers and disposable infrastructure only. No live call to a paid provider was made for it ([acceptance.md](acceptance.md#ai-provider-configuration-2026-12-08)).

### Deployment switch (`.env`)

| Variable | Default | Meaning |
|---|---|---|
| `BOOELUO_AI_ENABLED` | `false` if unset; `true` in dev `.env.example` | `true` adds [deploy/compose.ai.yaml](../deploy/compose.ai.yaml) for AI-enabled Processing commands and profile `semantic` for AI startup. Core recovery, bootstrap, database checks/provisioning and Booru/storage commands omit the AI overlay. Any value other than `true` or `false` stops `make` with `BOOELUO_AI_ENABLED must be true or false`. |
| `BOOELUO_AI_CONFIG_FILE` | `./config/providers.yaml` | host path of the provider file; a relative path is relative to `deploy/` |
| `BOOELUO_AI_SECRETS_DIR` | `<secrets directory>/ai`, normally `deploy/secrets/ai` | host directory of the provider key files |

The Makefile reads the three variables from the environment (or the `make` command line) first, then from `.env`.

What the overlay does when the switch is on:

| Service | Provider file at `/etc/booeluo/providers.yaml` (read-only) | Key directory at `/run/secrets/ai` (read-only) | Environment set |
|---|---|---|---|
| `migrate` | yes | **no** | `BOOELUO_PROVIDERS_ENABLED=true`, `BOOELUO_PROVIDERS_CONFIG_FILE` |
| `api` | yes | yes | the two above and `BOOELUO_PROVIDERS_SECRETS_DIR=/run/secrets/ai` |
| `worker-vision` | yes | yes | the three above and `BOOELUO_PROVIDERS_ARTIFACT_ROOT=/var/lib/booeluo/artifacts` |
| `worker-embedding` | yes | yes | the same four; it also gets the `artifacts` volume read-only |

No other service receives the provider file, a key or a `BOOELUO_PROVIDERS_*` variable. Without the switch, [deploy/compose.yaml](../deploy/compose.yaml) carries no provider setting at all.

The containers run as UID/GID 65532: the provider file and every key file must be readable by that user (mode 0644) and the key directory listable (mode 0755). The default directory is protected on the host by its private parent `deploy/secrets` (mode 0700). `make secrets-init` creates the default key directory when it is missing; it never creates, reads or changes a key file.

`make compose-up` runs a preflight when the switch is on and stops before any container is created if the provider file, the key directory or `deploy/secrets/moebooru_service_api_key` (needed by `worker-attributes`; `make booru-secrets-init`) is missing. It warns about key files the container user cannot read.

Storage chain: the analysis plans store the image through Moebooru before analysing it. `make compose-up` does not start Moebooru, `worker-ingestion` or `worker-metadata`; start them with `make booru-up`, `make ingestion-up` and `make metadata-up` ([booru.md](booru.md)).

### Provider examples

The [installation guide](installation.md#ai-providers) starts with the full OpenRouter example and also gives a generic OpenAI-compatible alternative. Templates are under `deploy/config/`. Use a new local `providers.yaml` or merge changes into an existing configuration; never overwrite an active provider file unintentionally.

#### OpenRouter example

`providers.example.yaml` now configures `p2-semantic-v6` using registry `version: 2`, Qwen4 35B A3B on Venice FP8, v3 ordinary Vision with `repair-vision-v1` and `max_tokens: auto`, an independent `profiles.content_rating` with `detail_contract: v2`, `analysis_preprocessing: conditional-v2`, and all five derived representations. The conditional recipe uses new immutable image-consuming profile IDs and a new 1536-dimensional visual space; the optional reviewed text reranker is unchanged. The provider and context limits and price snapshots are supplied by the operator, not discovered live. `providers.legacy.example.yaml` preserves the old version-2 provider format with the reviewed vision v1 profile and no derived representations; this is not the older unversioned ledger format. Drain/settle old work before changing served profiles. Use remote providers only on approved non-private fixtures, not as a privacy approval for a production collection. The free reranker is optional and unsuitable for confidential material.

```bash
cp -n deploy/config/providers.example.yaml deploy/config/providers.yaml
vi deploy/config/providers.yaml
make secrets-init
make booru-secrets-init
AI_SECRETS_DIR="${BOOELUO_SECRETS_DIR:-deploy/secrets}/ai"
vi "$AI_SECRETS_DIR/openrouter_api_key"
chmod 644 deploy/config/providers.yaml "$AI_SECRETS_DIR/openrouter_api_key"
make ai-check
```

Review the budget, model availability, price snapshots and routing restrictions before enabling `BOOELUO_AI_ENABLED=true` and setting `BOOELUO_API_UPLOADS_DEFAULT_PLAN=p2-semantic-v6` in `.env`. The offline check must report a valid registry, the independent rating profile, the visual space and all five derived spaces; its plan summary currently stops at v5. Confirm v6 availability and the default using authenticated `GET /v1/system/ai` after startup. Align worker deadlines with the example's 5m provider timeout. See [Content rating](content-rating-patch.md), [Vision completion limits](vision-auto-completion.md), [Conditional preprocessing](conditional-analysis-preprocessing.md) and [AI reliability](ai-reliability-patch-series.md) for the latest configuration contracts. Verify upstream capabilities separately. No provider key is stored in the YAML. Follow [Installation](installation.md#4-installation) for a new stack or [AI services](operations.md#ai-services) for an existing one.

#### Mixed-provider example

The [mixed template](../deploy/config/providers.mixed.example.yaml) uses OpenRouter for vision, embedding, regions and comparison, and a separate endpoint for text reranking. Set the second connection's base URL, rerank model, supported capability and estimated prices, and create the corresponding `reranker_api_key` file under `deploy/secrets/ai/`. Both connections share one budget account unless you configure distinct accounts. The example endpoint and model are placeholders.

#### Self-hosted example

The [self-hosted template](../deploy/config/providers.selfhosted.example.yaml) describes a local endpoint with explicit `auth: none` and `billing: free`. Its loopback HTTP URL is appropriate only for processes running where the model server is reachable on loopback. From the standard Compose containers, use an HTTPS address reachable by the containers and configure a private CA if needed; host networking is not provided by the standard deployment.

```yaml
connections:
  local:
    dialect: openai_compatible
    target: ollama
    base_url: https://models.example.internal/v1
    tls:
      ca_file: models_ca.pem
    auth: none
    budget_account: local
    billing: free
    request_timeout: 5m
```

The self-hosted template has vision, regions and comparison but no embedding or rerank profile. Add a compatible image-and-text embedding connection and profile to use semantic analysis upload plans and text search. Do not declare capabilities the endpoint does not serve. Even a free connection needs a named budget account; attempts remain bounded. Image-transfer approval still applies.

### Provider file, version 2

The provider file is YAML, at most 64 KiB, decoded strictly: an unknown key is an error. Validation reports every problem at once, each with the path of the setting, and never echoes a value that might be a credential. Templates: [providers.example.yaml](../deploy/config/providers.example.yaml) (OpenRouter for everything), [providers.mixed.example.yaml](../deploy/config/providers.mixed.example.yaml) (two connections, one budget), [providers.selfhosted.example.yaml](../deploy/config/providers.selfhosted.example.yaml) (one keyless local endpoint).

```yaml
version: 2

budget:
  accounts:
    default:
      cap_usd: "5.00"

connections:
  openrouter:
    dialect: openrouter
    target: openrouter
    base_url: https://openrouter.ai/api/v1
    auth: api_key
    api_key_file: openrouter_api_key
    budget_account: default
    billing: reported

profiles:
  vision:
    id: or-qwen4-vision-v1
    connection: openrouter
    model: qwen/qwen4-35b-a3b
    routing:
      only: [featherless]
      require_parameters: true
      data_collection: deny
      zdr: true
    max_tokens: 768
    temperature: 0.2
    reasoning_effort: none
    prices:
      prompt_per_m: "0.06"
      completion_per_m: "0.36"
      snapshot: openrouter-2026-12-07
```

| Top-level key | Required | Meaning |
|---|---|---|
| `version` | yes | must be the integer `2`. A file without `version` is the [legacy format](#legacy-provider-file); any other value is an error. |
| `budget.accounts` | yes, for every account a connection names | spending caps; see [`budget.accounts`](#budgetaccounts) |
| `connections` | at least one | named endpoints; see [`connections`](#connections) |
| `profiles` | at least one block | which model serves which capability; see [`profiles`](#profiles) |

#### `budget.accounts`

A map from account id (`^[a-z][a-z0-9_-]{0,62}$`) to its limits. Behaviour is described under [Budget](#budget).

| Key | Default | Allowed |
|---|---|---|
| `cap_usd` | none (required) | total spending cap in US dollars: a quoted plain decimal such as `"5.00"`, at most 5 digits before and 9 after the point (at most `99999.999999999`) |
| `max_attempts` | `10000` | at least 1; reservations the account may ever admit, free ones included |
| `max_logical_attempts` | `5` | at least 1; reservations of one logical request (one job step across its retries) |
| `max_concurrent_paid` | `1` | 1 .. 64; open paid reservations at the same time, across every service that shares the account |
| `opening.ref` | none | 1 .. 128 printable characters without spaces; a name for the imported earlier spending |
| `opening.spent_usd` | none | plain decimal string; what was already spent |
| `opening.attempts` | `0` | not negative; calls already made |

`opening` is optional and only meaningful when the account is created; see [Opening balance and legacy spending](#opening-balance-and-legacy-spending).

#### `connections`

A map from connection name (`^[a-z][a-z0-9_-]{0,62}$`) to an endpoint. The name is the map key; a `name:` field inside the block is an error unless it equals the key.

| Key | Default | Allowed |
|---|---|---|
| `dialect` | none (required) | `openrouter` (OpenRouter's API with its provider routing object and reported cost) or `openai_compatible` (a plain OpenAI-shaped API; sends no routing object) |
| `target` | none (required) | `openrouter`, `groq`, `litellm`, `ollama`, `vllm`, `openai` or `custom`. It only selects the default `capabilities`. `dialect: openrouter` requires `target: openrouter` and the reverse. |
| `base_url` | none (required) | absolute URL without credentials, query or fragment. `https` is required; `http` is accepted only for a loopback host (`localhost`, `127.0.0.0/8`, `::1`) together with `allow_loopback_http: true` |
| `allow_loopback_http` | `false` | see `base_url` |
| `paths.chat`, `paths.embeddings`, `paths.rerank` | `chat/completions`, `embeddings`, `rerank` | relative paths appended to `base_url`, without query, scheme, empty, `.` or `..` segments. A path must not repeat a version segment of the base URL (`/v1` + `v1/embeddings` is refused). |
| `auth` | `api_key` | `api_key` or `none`; see [Authentication and secret references](#authentication-and-secret-references) |
| `api_key_file` | empty | file holding the key |
| `api_key_env` | empty | name of the environment variable holding the key: `^[A-Z_][A-Z0-9_]{0,127}$` |
| `budget_account` | none (required) | an id declared under `budget.accounts` |
| `billing` | none (required) | `reported`, `estimated` or `free`; see [Billing modes](#billing-modes) |
| `capabilities` | the target's defaults | list of `vision`, `embedding.text`, `embedding.image`, `embedding.mixed`, `rerank.text`: the request classes this endpoint may be sent |
| `headers` | none | extra static headers (name `^[A-Za-z0-9-]{1,64}$`, value at most 256 characters without line breaks). Security-relevant headers cannot be set: `Authorization`, `Proxy-*`, `Host`, `Content-Type`, `Content-Length`, `Transfer-Encoding`, `Cookie`, `Connection`, `Accept-Encoding`, `TE`, `Upgrade`, `Forwarded`, `X-Forwarded-For`, `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Real-IP`. |
| `tls.ca_file`, `tls.cert_file`, `tls.key_file`, `tls.server_name` | system roots, no client certificate | see [AI provider connections](#ai-provider-connections) |
| `proxy_url` | none | explicit `http` or `https` proxy without credentials. Proxy environment variables are ignored. |
| `connect_timeout` | `10s` | not negative; TCP connect and TLS handshake |
| `request_timeout` | `120s` | above 0, at most `10m` |
| `max_request_bytes` | `12582912` (12 MiB) | 1024 .. 33554432 (32 MiB) |
| `max_response_bytes` | `8388608` (8 MiB) | 1024 .. 67108864 (64 MiB) |

Default `capabilities` per target, used when the key is left out:

| Target | Declared by default |
|---|---|
| `openrouter` | `vision`, `embedding.text`, `embedding.image`, `embedding.mixed`, `rerank.text` |
| `openai`, `ollama` | `vision`, `embedding.text` |
| `groq` | `vision` |
| `litellm`, `vllm`, `custom` | nothing: list what the endpoint serves |

A declared capability is a ceiling, not a proof: booeluo never sends a request class the connection does not declare, but declaring one does not make the endpoint support it.

Fixed behaviour of every connection: TLS verification cannot be disabled, redirects are refused (a provider cannot forward a request and its key to another origin), request and response bodies are bounded, and nothing in a request or in model output can change the destination.

#### `profiles`

A profile binds one capability to a connection, a model and its request parameters. Every block is optional.

| Block | Capability | The connection must declare |
|---|---|---|
| `profiles.vision` | caption, tags and classification of one image | `vision` |
| `profiles.embedding` | image vectors and text query vectors | `embedding.image` and `embedding.text` |
| `profiles.rerank` | re-ordering of text search results (documents are text only) | `rerank.text` |
| `profiles.regions` | region detection with a vision-language model | `vision` |
| `profiles.compare` | comparison of two images | `vision` |

Keys common to every block:

| Key | Default | Allowed |
|---|---|---|
| `id` | none (required) | the immutable profile id: `^[a-z0-9][a-z0-9._-]{0,63}$`, different for every block; see [Profile identity and immutability](#profile-identity-and-immutability) |
| `connection` | none (required) | a name declared under `connections` |
| `model` | none (required) | the provider's model name: 1 .. 128 printable ASCII characters without spaces |
| `routing.only` | none | **`openrouter` dialect: required**, 1 .. 4 upstream provider slugs; unrestricted routing is never used and fallbacks are always disabled. Other dialects: the whole `routing` block must be absent, because they cannot enforce it. |
| `routing.require_parameters` | not sent | `true` or `false` |
| `routing.data_collection` | not sent | `deny` |
| `routing.zdr` | not sent | `true` restricts to zero-data-retention endpoints |
| `prices.prompt_per_m`, `prices.completion_per_m`, `prices.image_per_m` | empty | non-negative decimal strings, US dollars per million tokens |
| `prices.request_usd` | empty | non-negative decimal string, flat US dollars per request |
| `prices.snapshot` | empty | free text naming when and where the prices were looked up |

Prices are a recorded snapshot used for the budget estimate, not a quote. Update them when the provider's prices change; they are not part of the profile identity.

Keys of individual blocks:

| Block | Key | Default | Allowed |
|---|---|---|---|
| `vision` | `analysis_version` | `v1` (also when omitted) | `v1`, `v2`, `v3`; v2/v3 require a new profile ID and a version-2 provider file. The full shipped example selects v3. |
| `vision` | `validation_policy` | omitted (strict) | `repair-understanding-v1` for v2/v3; `repair-vision-v1` for v3 only (includes understanding repair, quarantines invalid subject facets as unknown and omits an irreparable subject extension with normalization provenance). Each policy requires a new immutable vision profile ID. The upstream prompt and schema are unchanged. |
| `vision` | `max_tokens` | `768` (v1), `4096` (v2), `8192` (v3) | 16 .. the corresponding version maximum |
| `vision`, `regions`, `compare` | `temperature` | `0` | 0 .. 1 |
| `vision`, `regions`, `compare` | `reasoning_effort` | `none` | `none` or `low` (sent by the `openrouter` dialect) |
| `vision`, `embedding`, `regions`, `compare` | `max_long_side` | `1536` | 64 .. 1536 pixels of the image sent |
| `vision`, `embedding`, `regions`, `compare` | `max_image_bytes` | `4194304` (4 MiB) | 1024 .. 4194304 |
| `embedding` | `space` | none (required) | id of the vector space the vectors are written to: `^[a-z0-9][a-z0-9._-]{0,63}$` |
| `embedding` | `dimensions` | none (required) | 1 .. 16000: the vector length requested from the model. A response of another length is refused, never truncated. |
| `embedding` | `input_type` | not sent | optional role hint (lower-case slug) |
| `regions` | `max_regions` | `8` | 1 .. 64 |
| `regions` | `max_tokens` | `512` | 16 .. 768 |
| `compare` | `max_tokens` | `1536` | 16 .. 1536 |

`rerank` has only the common keys. `embedding` uses `prices.prompt_per_m` for text tokens and `prices.image_per_m` for image tokens.

#### Shared model defaults and snapshot representations (experimental)

The version-2 provider file may add `defaults` and `representations`. Existing explicit profile fields take precedence. No capability is enabled merely by declaring a default. `defaults.connection` supplies a missing connection; `defaults.vision.model` also supplies missing region/compare models; `defaults.embedding.model`, `defaults.embedding.dimensions` and `defaults.rerank.model` supply missing selections. Keep explicit profile IDs, visual space, routing, budget and prices; changing a reviewed profile still requires a new ID.

Merge these keys into the existing provider file (not a standalone file):

```yaml
defaults:
  connection: openrouter
  vision:
    model: qwen/qwen4-35b-a3b
  embedding:
    model: google/gemini-embedding-2
    dimensions: 1536
representations:
  semantic:
    enabled: true
  affective:
    enabled: true
```

Both representations inherit the resolved `profiles.embedding` configuration. Optional `embedding` overrides accept `connection`, `model`, `dimensions`, `input_type`, `routing`, `prices`; a changed model or connection requires explicit routing and prices. A connection must declare `embedding.text`. The same-connection override cannot remove inherited `data_collection: deny` or `zdr: true`. Each derived builder has a deterministic versioned profile ID and separate cosine space, reported by `migrate -ai-check` (`representation_spaces`); changing the effective builder/model/role/routing creates new identities. They never mix with visual vectors. No changes to the old provider format or existing profile fingerprints are required when these keys are absent.

`p2-semantic-v4` adds `embed_semantic` and `embed_affective` after the snapshot of the existing v3 upload DAG. Select it explicitly via `POST /v1/uploads?plan=p2-semantic-v4`; v4 requires both representation bindings and the v3 capabilities. Empty or inapplicable evidence does not send a provider request. The two steps are optional, so partial analysis remains visible. For existing snapshots use `POST /v1/assets/{id}/analysis/refresh?plan=p2-semantic-v4-refresh` (empty body, `Idempotency-Key`). No vision call or image resend occurs. Both text documents use the same external transfer approval and budget gate as other asset-derived data. Snapshot changes invalidate both spaces' old documents; refresh is explicit, not an automatic reindex service. Identical current documents reuse active vectors. Query a particular representation using `/v1/search/text` with its generated space and profile ID and the `text` scope. Multi-space fusion is not part of this change.

Apply migration 0028 and provision the new NATS consumers before enabling v4. For a custom named NATS backend serving worker-embedding, explicitly add `embed_semantic` and `embed_affective` to the same backend and increment its immutable route revision. Old installations with representations disabled need no named-route change. Run `migrate -ai-check` and use only approved fixtures in an isolated test deployment before enabling provider sends.

#### Experimental multi-dimensional vision (v2)

Omitting `analysis_version` keeps the v1 contract for existing files; the current full example explicitly chooses v3. To test v2, copy your existing version-2 provider file and change the following entries in `profiles.vision`; retain its connection, model, routing, prices and privacy restrictions. Disable v5-dependent plans/expectations when using v2. Do not overwrite a reviewed profile definition.

```yaml
profiles:
  vision:
    id: or-qwen4-understanding-v2
    analysis_version: v2
    max_tokens: 4096
    # Keep the existing connection, model, routing and price settings.
```

Register the new profile using the existing migration/provisioning procedure and restart the affected services with the same file. Drain or finish jobs bound to the previous vision profile before switching; an accepted job retains its profile binding. No SQL migration or re-upload is required for the new contract. Existing v1 observations and vectors stay valid. A larger completion bound and prompt allowance can increase budget reservations and actual cost; verify model limits and budget against authorized, non-private fixtures before use.

The `booeluo-vision-v2` contract extends the classification observation with an `understanding` object: content kind, separate estimated photographic-person and fictional-character count bands (`none`, `one`, `few`, `many`, `unknown`), thirteen image-level facets, and optional subjective impressions. `present`, `absent`, `unknown` and `not_applicable` are distinct; missing or malformed required fields reject the optional vision output. Impressions are tentative descriptions supported by references to visible feature tags, not probabilities or facts about a person. All text is untrusted model output. Up to 48 distinct objective candidates (including the original flat tags) enter the existing unscored model-tag flow, with the full bounded facets retained in the classification. Impressions are not projected to Booru tags or automatically adopted as facts.

For v2, `region_mode: characters` selects region detection only when a visible photographic person or fictional character is reported; unknown is not counted as absence. The automatic ACG comparison **origin** must have a positive fictional-character count, ACG/mixed domain and no reported photographic people (unknown does not pass). `always` can override region selection, not the v2 comparison origin gate. Existing v1 routing, bounded region fan-out, candidate-side comparison safeguards and external-transfer approval remain unchanged.

The current snapshot exposes the extension through its classification observations; this is not a new endpoint. This patch does not add per-subject attribute binding, OCR, semantic/affective vector indexes, automatic re-analysis of existing images or new search modes. The existing reranker can consume projected unscored factual tags under the existing policy; it does not yet search subjective impressions. Mock results are fixed fixtures, not relevance or quality tests. Validate model coverage, subjective consistency and hard-negative retrieval on approved fixtures before treating v2 as production-ready.

### Authentication and secret references

Each connection states how it authenticates. Nothing is inferred from a missing key.

| Configuration | Result |
|---|---|
| `auth: api_key` (or `auth` left out) and `api_key_file` | the key is read from the file and sent as a bearer token |
| `auth: api_key` and `api_key_env` | the key is read from the named environment variable of the service |
| `auth: none` | no credentials are sent. Allowed for any endpoint, including a remote one, only because it is written explicitly. |
| `auth: api_key` without a key source | error: `no key is configured; set api_key_file or api_key_env, or set auth: none explicitly ...` |
| both `api_key_file` and `api_key_env` | error: `set exactly one of api_key_file and api_key_env, not both` |
| `auth: none` with a key source | error: `none conflicts with api_key_file/api_key_env; ...` |

**Key files.** A relative `api_key_file` (and a relative `tls.*` file) is resolved against `providers.secrets_dir`; when that is not set, against the directory of the provider file. In Compose the directory is `/run/secrets/ai` in the container, which is `deploy/secrets/ai/` on the host (or `BOOELUO_AI_SECRETS_DIR`). An absolute path is used as written and is a path **inside the container**. A key file holds exactly one non-empty line (one trailing newline is removed), at most 4 KiB.

**Environment variables.** `api_key_env` names a variable of the service process. It must reach `api`, `worker-vision` and `worker-embedding` and no other service; the commented example in [compose.override.example.yaml](../deploy/compose.override.example.yaml) passes it through from the invoking shell. Environment values are visible to `inspect`, `/proc/<pid>/environ` and `compose config`, so prefer a key file. The value of `api_key_env` must be the variable's name in upper case; a key pasted there by mistake fails the shape check and is not echoed.

**When keys are read.** A key is read when a service opens the connection at startup, and only by a service that uses it: `api` opens the connections of `embedding` and `rerank`, `worker-vision` those of `vision`, `regions` and `compare`, `worker-embedding` that of `embedding`. `migrate`, `make ai-check` and the status endpoint never read a key. Restart the services after replacing a key (`make ai-up`).

**Rotation and budget.** A budget account is identified by its id, not by a connection or a key. Replacing a key, or pointing several connections at one account, never creates a fresh allowance.

Keys never appear in errors, logs, `-print-config` output or API responses.

### Capability assignment and model selection

Each of the five capabilities is assigned independently, so different providers per capability are supported: for example vision on one connection, embeddings on a second and the reranker on a third. A capability without a profile block is reported as "not configured" and the features that need it are unavailable:

| Feature | Needs profiles |
|---|---|
| Upload plan `p2-semantic-v2` | `vision`, `embedding` |
| Upload plan `p2-semantic-v3` | `vision`, `embedding`, `regions`, `compare` |
| Upload plan `p2-semantic-v4` | v3 bindings plus `semantic`, `affective` representations |
| Upload plan `p2-semantic-v5` | v4 bindings plus `subject`, `region`, `enriched` representations; vision contract v3 |
| Analysis refresh (`p2-semantic-v3-refresh`) | `regions`, `compare` |
| Analysis refresh (`p2-semantic-v4-refresh`) | `semantic`, `affective` |
| Analysis refresh (`p2-semantic-v5-refresh`) | `regions` and all five derived representations; existing snapshot/derivative evidence required |
| Text search | appropriate configured query embedding profile (adaptive local-only modes require none) |
| Reranked search | `rerank` (without it a rerank request falls back to the retrieval order, or fails with `reranker_not_configured` when the request requires reranking) |
| Storage plans `p1-storage-v1`, `p1-storage-v2` | none |

A plan whose profiles are not all configured is refused at upload with `400 plan_unavailable` and the reason, and is listed as unavailable by `GET /v1/system/ai`.

Requirements of the services in the Compose deployment: with AI enabled, `worker-vision` refuses to start without `profiles.vision`. `worker-embedding` starts without `profiles.embedding`, logs `embed_image and index steps are not served: ...` and keeps serving only its built-in mock plan. `providers.selfhosted.example.yaml` binds neither an embedding nor a rerank profile, so with it alone both analysis upload plans and text search are unavailable until an embedding profile is added ([Self-hosted example](#self-hosted-example)).

**One vector space for images and text.** The visual embedding profile serves both the stored images and the text of a search query: a text query is embedded with the same model into the same vector space, and compared with the image vectors there. Vectors of different models are not comparable, so a separate text-only embedding provider cannot query image vectors. The visual model must accept images and text, and its connection must declare `embedding.image` and `embedding.text`. The optional semantic and affective text representations have their own compatible text-only spaces.

#### Experimental fine-grained representations (v5)

The v3 vision analysis contract adds bounded observation-local subjects and relations to the v2 image-level understanding. Set a **new** `profiles.vision.id`, `analysis_version: v3`, and `max_tokens: 8192` (the v3 default). Never repurpose a v1/v2 profile ID. Boxes are unverified proposals in normalized whole-derivative coordinates, not detector results. The existing snapshot API carries `subject_analysis`, `subject_taxonomy`, and the input artifact identity. No subject tag is automatically promoted to a Booru tag.

Enable the following opt-in representations alongside the existing semantic/affective settings (each inherits the effective embedding profile and accepts the existing explicit overrides):

```yaml
representations:
  semantic: {enabled: true}
  affective: {enabled: true}
  subject: {enabled: true}
  region: {enabled: true}
  enriched: {enabled: true}
```

`subject` produces one bounded text document per visible subject, preserving the observation UUID/local ID in storage. An ambiguous source on refresh fails rather than merges subjects across analyses. `region` waits for the same job's region fan-out and embeds only genuine committed non-synthetic crops. `enriched` embeds the verified whole-image derivative together with the semantic document in one mixed input. Region requires `embedding.image` and `embedding.text`; enriched requires `embedding.mixed` and `embedding.text`. Image prices are explicit for paid connections. Declared capabilities are not proof that an upstream model supports mixed batches; verify approved fixtures first.

Provision migration 0029, profiles/spaces and the three new consumers before admitting `p2-semantic-v5`. It requires the v3 vision contract and all five representation bindings, and extends v4 with three optional steps. `p2-semantic-v5-refresh` (existing analysis refresh API, empty body and idempotency key) uses the existing snapshot and whole derivative, reruns region detection/crops but does not rerun vision; a v2-only snapshot cannot produce subject documents. Missing evidence is an explicit optional failure, not a zero vector. No existing job plan is rewritten. Each enabled representation uses a separate immutable space; per-asset transfer approval and provider budgets still apply to text and images. Batch size is at most eight, with a combined sent image payload bound of 8 MiB before encoding. Region crop status remains the original crop-step status; the independent embedding job result records vector IDs. The snapshot/subject and exact derivative source are retained in vector records. Search `subject` with scope `text`, `region` with scope `region`, and `enriched` with scope `enriched` via single-space text search. Candidate components include subject and snapshot references when present. Region reads may include geometric `subject_bindings` only for the same input artifact, compatible labels, and mutually best IoU at least 0.5 with margin 0.1; these are not entity links. The adaptive mode below adds same-subject constraints, region-aware retrieval and configurable score transforms. Calibration fitting and quality validation remain outstanding.

For named NATS backends, the worker-embedding base steps (`embedding`, `embed_image`, `index`) and every enabled representation step (`embed_semantic`, `embed_affective`, `embed_subject`, `embed_region`, `embed_enriched`) must share one backend. A partial provider file requires only its enabled steps; an older deployment with none enabled need not move routes. Update the named backend's `steps` list and increment its `route_revision` when the route changes; preserve/drain pending jobs and the old route definitions as described in Operations. `make ai-check` and normal migrate reject a split enabled route before provider sends or database migration. The worker repeats the same check at startup.

#### Multi-space text retrieval

The API may search 2..4 distinct registered spaces with the same text in `POST /v1/search/text`: supply `targets` with each `space_id`, `query_profile_id`, and explicit `scopes` (`full`, `text` or `enriched`), instead of the single-space fields. Obtain IDs from `GET /v1/search/spaces` and the effective `migrate -ai-check` catalog. A registered historical profile that is not served by the current API configuration is rejected before provider calls. This is opt-in per request; existing single-space requests and `/v1/search/hybrid` keep their meanings.

Every target is validated before embedding. Each distinct query profile makes one bounded, budgeted request, sequentially (no cross-account fan-out); an empty ranking is valid, but a failed target is not dropped. The exact nearest-neighbour window remains at most four times `top_k` per space. RRF (`k=60`) fuses one nearest hit per asset revision per space; raw distances and metrics remain separate. The stored result keeps target scopes and immutable component embedding IDs. Obsolete component vectors hide the whole fused candidate on read; if one becomes obsolete during the search, the request reports `input_invalidated` rather than returning a silently changed score.

Optional text-only reranking is a separate, explicit step; it may not improve subjective intent because its existing text document is caption/tag-based. Do not automatically send image bytes or assume that an RRF score is a confidence. Costs and latency increase with the number of distinct query profiles. This version does not auto-route a query, assign weights, fuse native Booru tags, or return region-level candidates. No new provider setting, vector space or schema migration is required for fusion itself.

#### Adaptive text retrieval (opt-in, policy adaptive-retrieval.v1)

Supply `adaptive` instead of `targets`, `space_id`, `query_profile_id` and `scopes` to `POST /v1/search/text`. The previous search modes and defaults are unchanged. Apply migration 0030 before deploying the new binary; it adds immutable candidate assessment/snapshot references and relaxes array bounds only for adaptive sets. No new provider configuration, service, worker, or mandatory math dependency. The existing enabled representations define the available roles. All query profiles are checked locally before paid calls. A requested explicit role that is not served fails; missing optional automatic roles are reported in `unavailable_roles`. No provider-based query classifier is used.

```json
{"text":"black hair, red eyes","top_k":20,"adaptive":{"intent":"appearance","strategy":"weighted_score","roles":["visual","semantic","subject"],"weights":{"visual":1,"semantic":3,"subject":5},"subject":{"kind":"character","features":[{"dimension":"appearance","tag":"black_hair"},{"dimension":"appearance","tag":"red_eyes"}]}}}
```

Intents: auto (bounded lexical hints only), general, appearance, mood, visual, relationship, comprehensive (all configured roles), tags (local source/human tags), structured (local same-subject/relationship evidence). No prose is silently converted to a required predicate. Local-only intents can omit text and require no embedding calls. Explicit `tag_hints` and `required_tags` are canonical general tag names (combined maximum eight). Tags come from the latest Processing snapshot's Booru-source/human-confirmed states, not a live Moebooru query; missing metadata may limit recall. Model-only tags are not promoted to source facts. A required subject matches all features on one local subject within one valid vision observation; a relation also checks its other endpoint in that observation. Conflicting or ambiguous analyses and missing support do not pass the filter. A profile may be selected to disambiguate. This is evidence matching, not proof of the physical world or real-person identity.

Recall at most `candidate_window` (default min(max(2*top_k,40),128), at least top_k) image revisions per active vector space and per local tag/subject branch, max 1024 distinct revisions. Exact vector recall groups by image before limiting. The bounded union is filtered and then rescored in every selected space, including documents outside that space's recall window. Subject scores are restricted to matching local subject refs when a subject constraint applies. Other channels remain image/context evidence. Ranks are competition ranks in the eligible union; ties get the same rank. Raw distances and embedding IDs remain unchanged. No native tag API call, ANN index or collection-wide recall guarantee is added.

Strategies: equal `rrf`, `weighted_rrf` (default for vector searches), `weighted_score` (default for local-only), `product_distance` (weighted Euclidean distance over normalized utility deficits, not concatenated embeddings). Weights are positive, normalized and persisted. Rank contribution is 61/(60+rank); recorded zero tag matches have no rank credit. Default metric transforms are cosine 1-d/2, L2 1/(1+d), negative inner product sigmoid(-d); these are monotone heuristics, not calibrated probabilities. For score strategies only, supply a `calibrations` map by role covering every selected vector role; each specifies exact `space_fingerprint`, `query_profile_id`, offline `sample_id`, positive `slope` and `midpoint`. Transform sigmoid(slope*(midpoint-distance)). The API validates identity and numeric bounds but does not certify the fit or invent coefficients. Fit on labeled train data and evaluate on held-out data before use. Do not compare scores across different plans as calibrated probabilities.

The adaptive `fusion_score` equals `assessment.ranking_score` (lower bound 0..1). Missing signals have no numeric distance or normalized score; use [0,1] bounds and keep all selected weights in the denominator. `upper_bound` and measured-weight `coverage` reveal uncertainty; missing values cannot gain a higher score via renormalization. Optional `min_score` applies to the lower bound. Historical assessments store the plan, signal states, score components and matching observation/subject refs, not raw query/constraint text. A newer snapshot, retired vector/artifact, ownership change or quarantine hides the affected historical candidate; new searches recheck before returning. Reranking remains separate, may change presentation order, and never restores candidates rejected by constraints. Adaptive rerank adds bounded unverified subject/impression context and requires current external transfer approval for all candidate material; absent approval fails explicitly before reranker inference. Existing legacy rerank behavior is not changed by this mode.

The pure `scoring`, `queryplan` and `constraints` packages are Fishbone branches. Replace implementations through their contracts; do not couple numerical methods to provider I/O. Use the offline evaluation utilities for Precision@K, Recall@K, MRR and nDCG; no learned model, verified relevance calibration, benchmark claim or production acceptance is implied. SNF/CCA/Gromov-Wasserstein and Gonum-based fitting remain optional research extensions, not requirements of online retrieval.

### Profile identity and immutability

A profile id names one exact definition forever. `migrate` registers each profile of the provider file in the database with a fingerprint of its definition: capability, connection name, target, model, vector dimension, output contract and the request parameters that affect results (for example `max_tokens`, `temperature`, `reasoning_effort`, `max_long_side`, `max_regions` and the routing allowlist).

- **Changing any of those under an existing id is refused.** `migrate` fails with `provider profile "<id>" is already registered with another definition; profiles are immutable, so a changed model, parameter, routing or connection needs a new profile id in the provider file`, and no service starts with the changed file.
- **A new model means a new profile id.** Choose a new `id` whenever the model, its routing or a request parameter changes.
- **A new dimension or embedding model means a new vector space id.** Choose a new `profiles.embedding.space` as well. A space that exists with another dimension is refused: `vector space "<id>" already exists with another dimension or metric; ...`.
- **Existing work keeps its identity.** An accepted job stores the plan document with the profile ids it was accepted under and runs with them, whatever the file says later. Stored vectors stay in the space they were written to. Only newly accepted jobs use the new profile. Searches in a new space do not see vectors of the old one until those images are processed again.
- **Not part of the identity:** `base_url`, keys, `prices`, timeouts, size limits, `budget_account` and `billing`. Change them freely.

`make ai-check` prints the fingerprint of every profile. If a fingerprint changes after an edit, the edit needs a new id.

Reviewed ids. Six ids are bound to their reviewed OpenRouter definitions, including the connection name `openrouter`. A file that uses one of them with another definition is refused with `... is a reviewed profile id and its definition here differs from the reviewed one ...; use a new id`:

| Id | Capability | Model |
|---|---|---|
| `or-qwen4-vision-v1` | vision | `qwen/qwen4-35b-a3b` |
| `or-gemini-embed2-1536-v1` | embedding (space `p2-visual-gemini2-1536-v1`, 1536 dimensions) | `google/gemini-embedding-2` |
| `or-nemotron-rerank-text-v1` | rerank | `nvidia/nemotron-3.5-rerank-8b:free` |
| `or-qwen3-rerank-8b-zdr-v1` | rerank (paid, zero data retention) | `qwen/qwen3-reranker-8b` |
| `or-qwen4-detect-v1` | regions | `qwen/qwen4-35b-a3b` |
| `or-qwen4-compare-v2` | compare | `qwen/qwen4-35b-a3b` |

The space id `p2-visual-gemini2-1536-v1` belongs to `or-gemini-embed2-1536-v1`; any other embedding profile needs its own space id. The reviewed paid reranker is configured like this:

```yaml
  rerank:
    id: or-qwen3-rerank-8b-zdr-v1
    connection: openrouter
    model: qwen/qwen3-reranker-8b
    routing:
      only: [fireworks, primeintellect]
      data_collection: deny
      zdr: true
    prices:
      prompt_per_m: "0.20"
      snapshot: openrouter-2026-12-07
```

### Budget

Every provider call goes through a budget ledger in the Processing PostgreSQL database (migrations `0025` and `0026`). It is shared by all services, survives restarts and recreated containers, and needs no extra runtime. `migrate` creates the accounts of the provider file and applies their limits; the services only verify them.

**The life of one call:**

1. **Reserve.** Before anything is sent, the service reserves the estimated cost of the call in the account, in one transaction that locks the account. The estimate is conservative and derived from the profile's `prices` (image size, prompt overhead and `max_tokens` for chat-style calls; text length and image tiles for embeddings; text length and `request_usd` for rerank). A refused reservation means nothing is sent.
2. **Record and send.** The attempt is recorded (metadata only, never content), then the request is sent.
3. **Settle.** The reservation is replaced by the result:

| Outcome | Charged to the account |
|---|---|
| Completed, cost reported by the provider | the reported cost |
| Completed on a `billing: estimated` connection | the reserved estimate |
| Not sent, or rejected by the provider before running | 0 |
| Free call (`billing: free`, or a model whose name ends in `:free`) | 0; nothing was reserved, but the attempt is counted |
| Outcome unknown (timeout or connection loss after sending), or a completed paid call without a reported cost on a `billing: reported` connection | the reserved amount **stays held** as unresolved until an operator resolves it |

**Refusals.** A reservation is refused when it would exceed a limit:

| Reason reported | Effect on the job step |
|---|---|
| `spending cap of the budget account would be exceeded` | blocked (`budget_refused`); not retried until an operator acts |
| `attempt limit of the budget account is reached` | blocked (`budget_refused`) |
| `attempt limit of this logical request is reached` | blocked (`budget_refused`) |
| `paid concurrency limit of the budget account is reached` | retried later (`budget_concurrency`, after about 30 seconds) |
| the ledger cannot be read, or the account is missing | blocked (`budget_unavailable`); nothing is sent |

Committed money is `settled + reserved + unresolved`; the remaining budget is `cap_usd` minus that. Nothing times out into free budget.

**Concurrency.** `max_concurrent_paid` limits open paid reservations across all services that share the account; the ledger enforces it in the database, and each service additionally runs at most that many paid calls at once. Free calls do not occupy a slot.

**Changing limits.** Edit the account in the provider file, then run `make ai-check` and `make ai-up`: `migrate` applies the new limits and records the change. Usage is never reset or lowered. A raised cap applies to the next reservation. A cap lowered below the committed amount refuses every further paid reservation until the cap is raised again; history and earlier limits stay recorded. Until `migrate` has applied a change, services that start refuse to run with `budget account "<id>" has other limits in the database than in the provider file`.

**Account identity.** An account is its id. Renaming an account in the file creates a new account that starts at zero (or at its `opening` balance); the old one keeps its history in the database. Keep the id to keep the cap meaningful.

#### Opening balance and legacy spending

A new account starts at zero only when that is true. If the database already records paid provider requests that no account of this ledger covers (calls made under the [legacy campaign ledger](#legacy-provider-file)), `migrate` refuses to create the account without an explicit statement of what was spent:

```yaml
budget:
  accounts:
    default:
      cap_usd: "5.00"
      opening:
        ref: legacy-campaign-2026-12
        spent_usd: "1.25"
        attempts: 40
```

The opening balance is applied once, when the account is created, and recorded with it. On an existing account, an `opening` block must name the same `ref` as the recorded one (it is then ignored); a different one is refused. You may remove the block after the account exists.

#### Operator commands

The Makefile targets run the one-shot `migrate` image with the provider file mounted. None of them reads a key or contacts a provider.

| Command | What it does |
|---|---|
| `make ai-check` | builds the current migrate image, validates the provider file and prints a non-secret JSON summary: format, connections (name, dialect, target, auth mode, billing, account), profiles with fingerprints, the vector space, budget accounts and whether the analysis plans can be bound. No database. Works before AI is enabled. |
| `make ai-status` | prints every budget account: `cap_usd`, `settled_usd`, `in_flight_reserved_usd`, `unresolved_usd`, `committed_usd`, `remaining_total_usd`, `attempts`, `max_attempts`, `remaining_attempts`, and the ids in `open_paid_reservations` and `unknown_reservations` |
| `make ai-unresolved` | lists reservations that hold money without a known outcome (`open`, or `settled_unknown` and not yet resolved) with capability, model, reserved amount, creation time and, when recorded, job and step |
| `make ai-up` | validates the catalog, runs `migrate` on the running infrastructure and recreates `api`, `worker-embedding`, `worker-attributes` and `worker-vision` without recreating infrastructure dependencies |
| `make ai-down` | restores the core without AI (including API/embedding); does not edit the persistent AI switch |
| `make core-up` | starts the base Processing stack with AI disabled and stops existing semantic workers; retains all volumes and provider state |

`ai-status`, `ai-unresolved`, `ai-up` and `ai-down` need `BOOELUO_AI_ENABLED=true` and otherwise print how to enable AI. `ai-up` assumes a running complete deployment; normal activation does not restart coordinator, outbox or storage services. If activation fails, core-only recovery may start the base roles, and the command still fails. For a new library follow [Installation](installation.md).

Resolving a reservation has no Makefile target. Look up what the provider really charged (its dashboard or invoice; `0` when the request never ran) and run the `migrate` flags directly:

```bash
ENGINE=$(make -s --no-print-directory container-engine) || exit 1
"$ENGINE" compose --env-file .env -f deploy/compose.yaml -f deploy/compose.ai.yaml run --rm --no-deps migrate \
  -budget-resolve res-0123456789abcdef -actual-usd 0.0042 -note "provider activity page, 2026-12-08"
```

Add `-f deploy/compose.override.yaml` after the AI overlay when you use a local override. `-actual-usd` and `-note` (1 .. 512 bytes, saying how the cost was established) are required. The held amount is released, the stated amount is added to the settled total, and the reservation is resolved exactly once: a second attempt is refused. Resolve a reservation in state `open` only when the service that made the call is no longer working on it; an `open` reservation normally belongs to a call in flight.

The same flags work outside Compose: `migrate -config <file> -ai-check | -budget-status | -budget-unresolved | -budget-resolve <id> -actual-usd <decimal> -note <text>`.

#### Billing modes

| `billing` | Use for | Settlement |
|---|---|---|
| `reported` | `dialect: openrouter` only (the only dialect that reports the cost of a call) | the reported cost |
| `estimated` | a metered endpoint that reports no cost | the reserved estimate. Every profile on the connection must set at least one price; otherwise validation fails, because every call would settle at zero. |
| `free` | an endpoint that really costs nothing (self-hosted) | nothing is reserved or charged; attempts are still counted against `max_attempts` |

### AI status endpoint

`GET /v1/system/ai` is readable by any authenticated principal. It reports whether AI is enabled, each capability (`configured`, `ready`, profile id, model, connection name, `blocked_code`, `blocked_reason`), the upload plans with `available` and the reason, the plan to preselect, the text-search bindings and one summary per budget account. It never returns a key, a key file path, a base URL or a header. The schema is in [api/openapi.yaml](../api/openapi.yaml).

| `blocked_code` | Meaning |
|---|---|
| `ai_disabled` | AI is off on this server (a normal state, not a fault) |
| `not_configured` | the provider file has no profile for this capability |
| `provider_config` | the provider file could not be used, the profile is not registered yet, or the registered profile differs from the file |
| `budget_exhausted` | the cap or the attempt limit of the account is reached, or the limits in the database differ from the file |
| `budget_unavailable` | the account is not provisioned or the ledger cannot be read |
| `worker_unavailable` | no instance of the worker that runs this capability's steps has a ready, current heartbeat: `worker-vision` for `vision`, `regions` and `compare`, `worker-embedding` for `embedding`. Start it (`make compose-up` or `make ai-up`). `rerank` runs inside `api` and needs no worker. |

### Legacy provider file

A provider file **without** `version` is the earlier single-connection format with the top-level keys `connection`, `vision`, `embedding`, `rerank`, `regions` and `compare`. It keeps working unchanged, as an explicit option:

- Its budget authority is the external campaign ledger script, so `providers.ledger.script` is required. Without it the services refuse to start: `the provider file has no version (legacy single-connection format), which requires the legacy campaign ledger (providers.ledger.script); ...`. The role images contain no Python runtime and the Compose overlay does not provide the script, so this format is for a run outside the shipped Compose deployment.
- Its profile ids are the fixed reviewed ids and are registered with `migrate -seed-profiles`. `make ai-status` and the other budget commands do not apply to it.
- Its file paths are used as written; they are not resolved against `providers.secrets_dir`.
- A remote endpoint needs `api_key_file`; only a loopback endpoint may be unauthenticated.

Mixing the two is refused: a version-2 file together with `providers.ledger.script` or `providers.ledger.dir` fails with `conflicting AI configuration: ...`, and a version-2 file that still contains a legacy top-level key reports `<key>: this is a setting of the legacy unversioned format; ...`.

**Converting a legacy file to version 2:**

1. Add `version: 2` as the first line.
2. Move the `connection:` block to `connections.<name>:`, using its `name` as the key and deleting the `name` line. Add `auth: api_key` (or `auth: none` for an unauthenticated loopback endpoint), `budget_account: default` and `billing: reported` (OpenRouter) or `estimated` / `free`.
3. Move each capability block under `profiles:` and add `connection: <name>` and an `id`. To keep the identities of existing data, use the reviewed ids: `or-qwen4-vision-v1` for `vision`, `or-gemini-embed2-1536-v1` with `space: p2-visual-gemini2-1536-v1` for `embedding`, `or-qwen4-compare-v2` for `compare`; `regions` already has its `id`; give `rerank` the id `or-nemotron-rerank-text-v1` if it had none. The reviewed ids require the connection name `openrouter`.
4. Add `budget.accounts.default` with `cap_usd`. If paid calls were already made on this database, add `opening` with the amount and attempt count from the old ledger's status ([Opening balance and legacy spending](#opening-balance-and-legacy-spending)).
5. Remove `providers.ledger` from the application file and unset `BOOELUO_PROVIDERS_LEDGER_SCRIPT` and `BOOELUO_PROVIDERS_LEDGER_DIR`.
6. Run `make ai-check` and compare the result with [providers.example.yaml](../deploy/config/providers.example.yaml), then `make compose-up`.

### Error messages

Messages are quoted from the software; `<...>` stands for a name from your file. Validation messages of the provider file are prefixed with `provider config:` and the path of the setting.

| Message | Cause | Remedy |
|---|---|---|
| `BOOELUO_AI_ENABLED must be true or false, not '<value>'` | the switch has another value | set `true` or `false` in `.env` or the shell |
| `AI is not enabled (BOOELUO_AI_ENABLED=false). To enable it: ...` | `make ai-status`, `ai-unresolved`, `ai-up` or `ai-down` without the switch | follow the printed steps, or do not use the target |
| `ai: the provider file <path> does not exist: ...` | no provider file at `BOOELUO_AI_CONFIG_FILE` | copy a template to `deploy/config/providers.yaml` |
| `ai: the provider key directory <path> does not exist: ...` | `BOOELUO_AI_SECRETS_DIR` points nowhere | create it (mode 0755), or unset the variable and run `make secrets-init` |
| `ai: <dir>/moebooru_service_api_key is missing: ...` | the Moebooru service key was never created | `make booru-secrets-init`, then set up Moebooru |
| `ai: warning: <file> is not readable by the container user (UID 65532)` | key file mode too strict | `chmod 644 <file>` |
| `AI is disabled: set providers.enabled / providers.config_file (with Compose: BOOELUO_AI_ENABLED=true in .env)` | a `migrate` AI flag was used while AI is off | enable AI, or use `make ai-check`, which validates the file anyway |
| `providers.enabled is true but providers.config_file is not set` | the switch is on without a file | set `providers.config_file` / `BOOELUO_PROVIDERS_CONFIG_FILE` |
| `providers.config_file must be an absolute path` (also `secrets_dir`, `artifact_root`) | a relative path in the application setting | use an absolute path (the overlay does) |
| `BOOELUO_PROVIDERS_ENABLED: must be true or false` | invalid value of the container variable | correct it |
| `version: must be 2 (the only supported provider file version); remove the line only for a legacy single-connection file` | `version` is not the integer 2 | write `version: 2` |
| `<key>: this is a setting of the legacy unversioned format; in a version 2 file declare the endpoint under connections.<name> and the capability under profiles.<capability>` | a legacy top-level key in a version-2 file | convert the block ([Legacy provider file](#legacy-provider-file)) |
| `connections: declare at least one connection ...` | no `connections` | add one |
| `connections.<name>.name: remove this field (the connection name is the map key ...)` | a differing `name:` inside the block | delete the line |
| `connections.<name>.dialect: must be openrouter or openai_compatible` | unknown dialect | correct it |
| `connections.<name>.target: must be one of openrouter, groq, litellm, ollama, vllm, openai, custom` | unknown target | correct it |
| `connections.<name>: dialect openrouter requires target openrouter` / `target openrouter must use dialect openrouter (routing restrictions)` | dialect and target do not match | use both, or neither |
| `connections.<name>: base_url must use https (http only for loopback with allow_loopback_http)` | plain http to a non-loopback host, or loopback without the flag | use https; for a loopback endpoint set `allow_loopback_http: true` |
| `connections.<name>: base_url must be an absolute URL` / `base_url must not carry credentials, a query or a fragment` | malformed URL | correct it |
| `connections.<name>.auth: must be api_key or none` | unknown mode | correct it |
| `connections.<name>.auth: none conflicts with api_key_file/api_key_env; remove the key source, or set auth: api_key` | key source with `auth: none` | remove one of them |
| `connections.<name>: set exactly one of api_key_file and api_key_env, not both` | both key sources | keep one |
| `connections.<name>: no key is configured; set api_key_file or api_key_env, or set auth: none explicitly if this endpoint really takes no credentials` | no key source | add one, or write `auth: none` |
| `connections.<name>.api_key_env: must be the NAME of an environment variable (upper-case letters, digits and _), not the key itself` | not a variable name | write the variable's name; never the key |
| `connections.<name>.api_key_env: environment variable <NAME> is not set; export it for this process or use api_key_file` | the variable does not reach the service | pass it to `api`, `worker-vision` and `worker-embedding`, or use a key file |
| `connections.<name>.api_key_file: the key file cannot be used: it does not exist (relative paths are resolved against the provider secrets directory)` | the file is not in the key directory, or an absolute host path was used | put the file in `deploy/secrets/ai/` and use its bare name |
| `connections.<name>.api_key_file: the key file cannot be used: permission denied` | not readable by UID 65532 | `chmod 644` the file, `chmod 755` the directory |
| `connections.<name>.api_key_file: the key file must hold one non-empty line` | empty file or several lines | store the key as exactly one line |
| `connections.<name>.budget_account: is required; name one of budget.accounts` / `account "<id>" is not declared under budget.accounts` | missing or unknown account | declare the account and name it |
| `connections.<name>.billing: is required; choose reported (openrouter), estimated (settle with the configured prices) or free` | no billing mode | choose one |
| `connections.<name>.billing: reported needs dialect openrouter ...; use estimated with prices, or free` | `reported` on another dialect | use `estimated` or `free` |
| `connections.<name>.capabilities: every entry must be one of vision, embedding.text, embedding.image, embedding.mixed, rerank.text` | unknown capability | correct the list |
| `connections.<name>: tls cert_file and key_file go together` | only one of the two | set both or neither |
| `connections.<name>: timeouts out of range` / `max_response_bytes out of range` / `max_request_bytes out of range` | value outside the allowed range | see [`connections`](#connections) |
| `connections.<name>: header "<name>" is not allowed` | a security-relevant header | remove it |
| `budget.accounts.<id>: cap_usd must be a plain decimal string such as "5.00" (at most 99999.999999999)` | missing, unquoted exponent form or too large | write a quoted decimal |
| `budget.accounts.<id>: max_concurrent_paid must be between 1 and 64` | out of range | correct it |
| `profiles: bind at least one capability (vision, embedding, rerank, regions or compare) to a connection` | no profile block | add one |
| `profiles.<cap>.id: is required (an immutable profile id; choose a new id whenever the model, routing or parameters change)` | no id | add one |
| `profiles.<cap>.id: "<id>" is already used by profiles.<other>; every capability needs its own profile id` | duplicate id | use different ids |
| `profiles.<cap>.connection: connection "<name>" is not declared under connections` | unknown connection | correct the name |
| `profiles.<cap>.connection: connection "<name>" does not declare capability <capability>; add it to connections.<name>.capabilities if the endpoint really serves it, or bind <cap> to another connection` | the connection's capabilities do not cover the block | add the capability, or use another connection |
| `profiles.embedding.space: is required: the id of the vector space this profile writes to ...` | no space | add `space` |
| `profiles.embedding.space: "p2-visual-gemini2-1536-v1" is the reviewed 1536-dimensional space; use a new space id for <n> dimensions` | reviewed space with another dimension | choose a new space id |
| `profiles.embedding.dimensions: is required: the vector length the model returns ...` | no dimensions | add `dimensions` |
| `profiles.<cap>: routing.only must list 1..4 approved upstreams (unrestricted routing is not allowed)` | OpenRouter profile without `routing.only` | add the allowlist |
| `profiles.<cap>: routing restrictions need the openrouter dialect; this dialect cannot enforce them` | `routing` on another dialect | remove the block |
| `profiles.<cap>: max_tokens must be 16..<limit>` / `temperature must be 0..1` / `reasoning_effort must be "none" or "low"` / `image bounds out of range` / `model is required` | value outside the allowed range | see [`profiles`](#profiles) |
| `profiles.<cap>.prices: connection "<name>" uses billing: estimated, but this profile sets no price, ...` | estimated billing without a price | set a price, or use a `billing: free` connection |
| `profiles.<cap>.id: "<id>" is a reviewed profile id and its definition here differs from the reviewed one ...; use a new id` | a reviewed id with changed model, routing, parameters or connection name | choose a new id |
| `aiwire: vector space "<id>" is the reviewed space of profile "or-gemini-embed2-1536-v1"; give embedding profile "<id>" its own space id (profiles.embedding.space)` | the reviewed space with another embedding profile | choose a new space id |
| `aiwire: the provider file has no version (legacy single-connection format), which requires the legacy campaign ledger (providers.ledger.script); convert the file to version: 2 ...` | unversioned file without the legacy ledger | convert the file ([Legacy provider file](#legacy-provider-file)) |
| `aiwire: conflicting AI configuration: a version-2 provider file uses the built-in PostgreSQL budget ledger, but providers.ledger.script/dir (legacy campaign ledger) is also set; ...` | both budget authorities configured | remove `providers.ledger` and the `BOOELUO_PROVIDERS_LEDGER_*` variables |
| `provider profile "<id>" is already registered with another definition; profiles are immutable, ...` (from `migrate`) | the definition under an existing id changed | choose a new profile id |
| `vector space "<id>" already exists with another dimension or metric; ...` (from `migrate`) | another dimension under an existing space id | choose a new space id |
| `budget account "<id>" is new, but this database records <n> paid provider requests made under another budget ledger; state what was already spent with budget.accounts.<id>.opening (ref, spent_usd, attempts) ...` (from `migrate`) | a new account on a database with earlier paid calls | add the `opening` block |
| `budget account "<id>" already exists; an opening balance is applied only when an account is created (recorded import: <ref>)` (from `migrate`) | a new or changed `opening` on an existing account | remove the `opening` block |
| `aiwire: budget account "<id>" is not provisioned in the database (run migrate; with Compose: make compose-up)` | a service started before `migrate` created the account | `make compose-up` or `make ai-up` |
| `aiwire: budget account "<id>" has other limits in the database than in the provider file (run migrate to apply the configured limits; with Compose: make compose-up)` | the file changed and `migrate` has not run | `make ai-up` |
| `the provider file configures no vision profile (profiles.vision)` | `worker-vision` without a vision profile | add `profiles.vision` |
| `embed_image and index steps are not served: the provider file configures no embedding profile (profiles.embedding)` (warning in the `worker-embedding` log) | AI is enabled without an embedding profile; the worker runs, the analysis plans are unavailable | add `profiles.embedding` when you want them |
| `providers.artifact_root is required for worker-vision (model inputs are stored derivatives)` / `providers.artifact_root is required when providers.config_file is set (embed_image reads stored derivatives)` | no artifact root outside Compose | set `providers.artifact_root` |
| `provider profile "<id>" is not registered (run migrate; with a legacy provider file: migrate -seed-profiles)` | a service started before provisioning | run `migrate` (`make compose-up`) |
| `registered provider profile "<id>" differs from this worker's configuration (profiles are immutable: use a new profile id in the provider file)` | the file changed under an existing id | choose a new profile id |
| `reservation <id> was not found in any configured budget account` | wrong id for `-budget-resolve` | copy the id from `make ai-unresolved` |
| `reservation <id> is already settled (...); nothing to resolve` / `reservation <id> is already resolved` | the reservation has a known outcome | nothing to do |
| `migrate: -budget-resolve requires -actual-usd and -note` | a flag is missing | give both |
| HTTP `400 plan_unavailable`: `this plan is not enabled on this server: AI is disabled on this server` | an analysis plan while AI is off | select a storage plan, or enable AI |
| HTTP `400 plan_unavailable`: `...: no provider profile is configured for [<capabilities>]` | the plan needs a capability without a profile | add the profile, or select another plan |
| HTTP `400 plan_unavailable`: `...: the AI provider configuration could not be loaded: <problem>` | the API could not use the provider file | `make ai-check`, fix the file, `make ai-up` |
| Job step failure `budget_refused` | a budget limit refused the call | `make ai-status`; raise the limit or resolve unknown reservations, then retry the job |
| Job step failure `budget_unavailable` | the ledger could not be read or the account is missing | check PostgreSQL and run `make ai-up` |
| Job step failure `transfer_not_approved` | the image has no external transfer approval | approve transfer for the asset, then retry the job |

## TLS

For incoming HTTPS in standard Compose, configure [Caddy ingress](#backend-ingress-settings).
Connections to PostgreSQL, NATS, Booru and AI providers have independent TLS settings.
The [Compose TLS overlay](operations.md#tls-in-compose) mounts files for outbound
connections; it does not enable HTTPS on the backend.

PostgreSQL, NATS and the native API listener accept files, TLS directories or
inline PEM (in that order of precedence; see [Secrets](#secrets)). Private keys
must be unencrypted PEM. Invalid or missing configured files fail startup.

### PostgreSQL

| Setting (YAML / env) | Meaning |
|---|---|
| `sslmode` / `BOOELUO_POSTGRES_SSLMODE` | `disable` (default), `allow`, `prefer`, `require`, `verify-ca`, `verify-full` |
| `sslrootcert` / `BOOELUO_POSTGRES_SSLROOTCERT` | CA bundle used to verify the server; optional, `verify-*` otherwise uses the system trust store |
| `sslcert` + `sslkey` / `BOOELUO_POSTGRES_SSLCERT` + `BOOELUO_POSTGRES_SSLKEY` | client certificate and key for certificate authentication; set both or neither |
| `sslrootcert_pem`, `sslcert_pem`, `sslkey_pem`, `tls_dir` | the same as inline PEM or a TLS directory |

Configuring TLS material while `sslmode` is `disable` is rejected, so TLS can never be silently skipped. Use `verify-full` for databases outside the private Compose network.

When all material comes from files, the paths are handed to the PostgreSQL driver (pgx) with libpq semantics. With inline PEM or a TLS directory, booeluo builds the TLS configuration itself with the same semantics: `allow`/`prefer` encrypt without verification; `require` encrypts without verification, or verifies the chain like `verify-ca` when a CA is configured (as libpq does); `verify-ca` verifies the chain against the CA (system roots without one) but not the host name; `verify-full` verifies the chain and the host name. The SNI name is the host unless it is an IP address.

### NATS

TLS is enabled exactly by a `tls://` URL.

| Setting (YAML / env) | Meaning |
|---|---|
| `url` / `BOOELUO_NATS_URL` | `nats://host:port` (plain) or `tls://host:port` (TLS 1.2 or later) |
| `tls.ca_file` / `BOOELUO_NATS_TLS_CA_FILE` | CA bundle used to verify the server; optional, the system trust store is used otherwise |
| `tls.cert_file` + `tls.key_file` / `BOOELUO_NATS_TLS_CERT_FILE` + `BOOELUO_NATS_TLS_KEY_FILE` | client certificate and key for mutual TLS; set both or neither |
| `tls.server_name` / `BOOELUO_NATS_TLS_SERVER_NAME` | host name verified in the server certificate (default: the URL host) |
| `tls.ca`, `tls.cert`, `tls.key`, `tls.dir` | the same as inline PEM or a TLS directory |

Any `tls.*` setting with a `nats://` URL is rejected. A server that itself requires TLS still upgrades a `nats://` connection, verified against the system trust store.

### API listener

**Standard Compose:** Caddy terminates TLS and proxies to the private Go API over
HTTP. Use [ingress settings](#backend-ingress-settings). The deployment rejects
`api.tls` and `BOOELUO_API_TLS_*` settings. For browser sessions and secure cookies,
see [UI development](ui-development.md#local-web-ui-step-by-step).

**Native API outside standard Compose:** set a certificate and its key to serve HTTPS directly (TLS 1.2 or later): `api.tls.cert_file` and `api.tls.key_file` (`BOOELUO_API_TLS_CERT_FILE`, `BOOELUO_API_TLS_KEY_FILE`), inline `api.tls.cert` and `api.tls.key` (`BOOELUO_API_TLS_CERT`, `BOOELUO_API_TLS_KEY`), or a TLS directory `api.tls.dir` (`BOOELUO_API_TLS_DIR`). Otherwise the API serves plain HTTP, and the usual alternative is a TLS-terminating reverse proxy in front of the loopback listener.

### AI provider connections

Connections of the [provider file](#connections) always verify the server certificate; there is no setting to disable verification. TLS 1.2 is the minimum.

| Setting in `connections.<name>.tls` | Meaning |
|---|---|
| `ca_file` | PEM CA bundle used to verify the endpoint instead of the system trust store, for example for a self-hosted endpoint with a private CA |
| `cert_file` + `key_file` | client certificate and key for mutual TLS; set both or neither |
| `server_name` | host name verified in the server certificate (default: the host of `base_url`) |

Relative file names are resolved against the provider secrets directory (`deploy/secrets/ai/` on the host in Compose), like key files. Plain `http` is accepted only for a loopback host with `allow_loopback_http: true`; from inside a container a loopback address is the container itself, so a model server on the Docker or Podman host needs an HTTPS address the containers can reach. Redirects are refused, and proxies are used only when `proxy_url` is set.

## External services and Compose profiles

The bundled PostgreSQL and NATS containers are optional and selected with Compose profiles:

| Profile | Starts |
|---|---|
| `bundled` (default of `make compose-up`) | `postgres` and `nats` |
| `bundled-postgres` | only `postgres` |
| `bundled-nats` | only `nats` |
| `bundled-postgres-booru` | `postgres-booru`, a second, independent PostgreSQL server for Booru (selected by `make bootstrap POSTGRES_INSTANCES=2`; see [operations](operations.md)) |
| none | only `migrate` and the roles, which must reach external services |
| `ingestion` (role profile, opt-in) | additionally `worker-ingestion` (storage ingestion into the Booru; `make ingestion-up` adds it together with the Booru overlay, see [operations](operations.md#storage-ingestion)) |
| `metadata` (role profile, opt-in) | additionally `worker-metadata` (source metadata of stored posts; `make metadata-up` adds it together with the Booru overlay, see [operations](operations.md#source-metadata)) |
| `semantic` (role profile, opt-in) | additionally `worker-attributes` and `worker-vision`. The Makefile adds it, together with the overlay `deploy/compose.ai.yaml`, when `BOOELUO_AI_ENABLED=true` ([AI providers](#ai-providers)); `worker-vision` refuses to start without the overlay |

The role containers mount [deploy/config/booeluo.compose.yaml](../deploy/config/booeluo.compose.yaml), which targets the bundled services. To use external ones, start without the corresponding profile and point the roles at them with environment variables. Compose passes each supported variable through only when it is set in the invoking shell; otherwise the value from the mounted file applies.

Pass-through variables for every role container (`migrate` included): `BOOELUO_LOG_LEVEL`, `BOOELUO_LOG_FORMAT`, `BOOELUO_POSTGRES_HOST`, `BOOELUO_POSTGRES_PORT`, `BOOELUO_POSTGRES_DATABASE`, `BOOELUO_POSTGRES_USER`, `BOOELUO_POSTGRES_SCHEMA`, `BOOELUO_POSTGRES_SSLMODE`, `BOOELUO_POSTGRES_SSLROOTCERT`, `BOOELUO_POSTGRES_SSLCERT`, `BOOELUO_POSTGRES_SSLKEY`, `BOOELUO_POSTGRES_SSLROOTCERT_PEM`, `BOOELUO_POSTGRES_SSLCERT_PEM`, `BOOELUO_POSTGRES_SSLKEY_PEM`, `BOOELUO_POSTGRES_TLS_DIR`, `BOOELUO_POSTGRES_CNPG_SECRET_DIR`, `BOOELUO_NATS_URL`, `BOOELUO_NATS_USER`, `BOOELUO_NATS_TLS_CA_FILE`, `BOOELUO_NATS_TLS_CERT_FILE`, `BOOELUO_NATS_TLS_KEY_FILE`, `BOOELUO_NATS_TLS_CA`, `BOOELUO_NATS_TLS_CERT`, `BOOELUO_NATS_TLS_KEY`, `BOOELUO_NATS_TLS_DIR`, `BOOELUO_NATS_TLS_SERVER_NAME`, `BOOELUO_HEALTH_HEARTBEAT_INTERVAL`, `BOOELUO_HEALTH_STALE_AFTER`, `BOOELUO_HEALTH_RETENTION`, `BOOELUO_HEALTH_INSTANCE_LABEL`. Each role additionally receives only its own module override variables `BOOELUO_<MODULE>_POSTGRES_*` (`API` → `api`, `COORDINATOR` → `coordinator`, `OUTBOX` → `outbox`, `EMBEDDING` → `worker-embedding`, `INGESTION` → `worker-ingestion`, `METADATA` → `worker-metadata`; none for `migrate`), and no Processing role ever receives `BOOELUO_BOORU_POSTGRES_*` or `BOOELUO_BOORU_MIGRATION_*`; only `worker-ingestion` and `worker-metadata` receive the Booru client variables of the [`booru`](#booru-roles-that-require-the-booru) table (not the direct `BOOELUO_BOORU_AUTH_API_KEY` or `BOOELUO_BOORU_TLS_CA`). Passwords are not passed through: Compose sets `BOOELUO_*_PASSWORD_FILE` to its secrets, and a file wins over a direct value anyway. In addition, the `api` service passes the `BOOELUO_API_*` settings (including TLS, inline TLS and the TLS directory, and uploads, but not `BOOELUO_API_UPLOADS_STAGING_ROOT`), the `coordinator` the `BOOELUO_COORDINATOR_*` settings, `worker-embedding` the `BOOELUO_WORKER_*` timing and size settings (not the fixture or staging roots, which are fixed by the volume mounts), `worker-ingestion` the `BOOELUO_INGESTION_*` settings (not the staging root) and `worker-metadata` the `BOOELUO_METADATA_*` settings. The outbox section can only be changed through the mounted file. `BOOELUO_HEALTH_LISTEN_ADDRESS` is set by Compose itself for `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion` and `worker-metadata` (see below).

Compose-level variables (put them in `.env`, see [Local Compose files](#local-compose-files)): `BOOELUO_CONFIG_FILE` (host configuration file to mount instead of the default), `BOOELUO_IMAGE_TAG`, `BOOELUO_API_HOST_PORT`, `BOOELUO_POSTGRES_HOST_PORT`, `BOOELUO_BOORU_POSTGRES_HOST_PORT` (loopback port of `postgres-booru`, default 5433), `BOOELUO_NATS_HOST_PORT`, `BOOELUO_FIXTURE_DIR`, `BOOELUO_FIXTURE_REF`, `BOOELUO_TLS_DIR`, `BOOELUO_MIGRATE_CREATE_SCHEMA` (`true` makes the `migrate` service run with `-create-schema=true`; default `false`), and `BOOELUO_COORDINATOR_HEALTH_ADDRESS`, `BOOELUO_OUTBOX_HEALTH_ADDRESS`, `BOOELUO_WORKER_HEALTH_ADDRESS`, `BOOELUO_INGESTION_HEALTH_ADDRESS`, `BOOELUO_METADATA_HEALTH_ADDRESS` (each role's loopback readiness listener, default `127.0.0.1:9101`, `:9102`, `:9103`, `:9104`, `:9105`; they must stay loopback addresses). `BOOELUO_SECRETS_DIR` (absolute path of the secret files, default `deploy/secrets`) is read by both make and Compose: export it in the shell, never set it in `.env`, which make does not read.

Because the variables are passed through, a variable you exported for a local `go run` (for example `BOOELUO_POSTGRES_HOST=127.0.0.1`) also reaches the containers, and so does one set in `.env`. Passwords for external services go into the secret files the roles mount: `deploy/secrets/postgres_app_password` and `postgres_migrator_password` for PostgreSQL ([Local secret files](#local-secret-files)) and `deploy/secrets/nats_password` (or a mounted secret directory, see [Secret directories](#secret-directories)).

```bash
# External PostgreSQL, bundled NATS
BOOELUO_POSTGRES_HOST=db.internal BOOELUO_POSTGRES_SSLMODE=verify-full \
  podman compose --env-file .env -f deploy/compose.yaml --profile bundled-nats up -d --build

# Both external
BOOELUO_POSTGRES_HOST=db.internal BOOELUO_NATS_URL=tls://nats.internal:4222 \
  make compose-up COMPOSE_PROFILES=
```

Start order: `migrate` waits for `postgres` and `nats` to be healthy, and `api`, `coordinator`, `outbox`, `worker-embedding` and the opt-in `worker-ingestion` and `worker-metadata` wait for `migrate` to exit 0 (`service_completed_successfully`); the roles also wait for the bundled services they use to be healthy. All `depends_on` entries on `postgres` and `nats` are marked `required: false`, so a disabled profile does not block anything and the roles connect to the external services instead. `make compose-up` (`up --wait`) then waits until every role's health check passes, which with external services means they are reachable, migrated and, for NATS, connected. Running against external services is exercised end to end by the topology matrix (cases with count 0, [testing.md](testing.md#topology-matrix)).

## Automatic tag writeback

`writeback.enabled` seeds the durable administrator switch once (default true
unless an explicit legacy mode disables it). The API and worker-metadata
share this state; after initialization use `PATCH /v1/writeback/settings`.
`writeback.interval` defaults to `1m`, `writeback.batch` to `16`,
`writeback.max_attempts` to `3`, `writeback.max_tags_per_send` to `16`,
`writeback.capability_ttl` to `10m`, and `writeback.sending_timeout` to `5m`.
The old `mode` field is only a compatibility seed. Do not set
`allow_unguarded_reviewed_send: true`. `production` remains true by default;
there is no unguarded automatic-send exception. The AI Compose overlay mounts
the API's Booru service key. See [deployment and verification](writeback.md).

## Local engine and mount compatibility

`CONTAINER_ENGINE` selects the host CLI for all Make-managed deployment operations. The precedence is Make command-line assignment (e.g. `make up CONTAINER_ENGINE=docker`), invoking shell, literal `CONTAINER_ENGINE=docker` or `CONTAINER_ENGINE=podman` in `.env`, then the historical Podman default. The Makefile exports the resolved CLI to child processes and recursive Make calls; `make -s container-engine` prints it without contacting a daemon. A missing/empty dotenv value uses the default; a nonempty unsupported dotenv value or an explicitly empty shell/command-line override fails. Existing explicit executable-path overrides remain supported. This does not choose an API socket or override Docker Context, `DOCKER_HOST`, or Podman connection settings, and does not detect or migrate engines. A raw `docker`/`podman` call does not read this Make setting; select the same CLI explicitly. Never switch an installed library between engines merely by changing this setting. Make exports the same absolute `BOOELUO_SECRETS_DIR` to Compose that secret generation uses. Do not set this path only in `.env`. `BOOELUO_SELINUX_SUDO=1` explicitly permits sudo for targeted relabeling of managed secrets and built-in shared read-only bind sources only; default is 0. Bind paths must be dedicated to the installation; missing bind paths now fail rather than creating directories. Local override files remain the operator's responsibility. See [SELinux](operations.md#selinux).

## Dynamic AI management (feature branch)

Managed Mode uses the shared application policy `providers.managed` for
approved destinations, upstreams, credential authority and native budgets.
The earlier `api.ai_management` block is a compatibility path, not the
normal shared Managed Runtime. Live definitions/credentials/releases are
PostgreSQL-owned; the provider-file tables above apply to Legacy Mode or
the initial import source.

Set `BOOELUO_AI_ENABLED=true`, `BOOELUO_AI_MODE=managed`, and when using
API keys set `BOOELUO_AI_MASTER_KEY_FILE=/run/secrets/ai-managed/master.key`.
A guarded fresh standard install initializes this key create-only; for an
existing complete library with a genuinely unused credential authority use explicit `make ai-up INIT_KEY=1`. A configured missing/invalid key for an initialized authority must be restored, never silently replaced. Empty
destination allowlists deny all; private endpoints and unauthenticated
literal-loopback HTTP require explicit policy. First-release v2 import defaults to
`IMPORT_AI=auto` on explicit `make install` and `make ai-up`: a present source
selects the guarded first-import path. `IMPORT_AI=0` skips; `IMPORT_AI=1`
requires the source if publication is pending. These are invocation-local Make
arguments, not dotenv. The former `BOOELUO_AI_IMPORT_ON_INIT` is ignored.
Existing active releases bypass legacy YAML entirely.
Keep `p1-storage-v2` until the desired AI plan has actually become available.

`make up` starts the whole library without automatic import; `make ai-up`
includes preflight, migration, role startup and guarded automatic first import.
For the normal commands and exceptional arguments see [Installation](installation.md#optional-arguments).
Code updates never import. Managed definitions and
credentials are updated through the Registry, not by syncing provider YAML.
`make ai-import` on a running managed stack completes the first release
without a mandatory review ID; preview and draft-only are optional.
`make ai-status` reports active/draft, role observations and budget page;
`AI_STATUS_BUDGET_ONLY=1` retains the detailed native ledger output.
See [Unified Managed AI lifecycle](dynamic-ai-provider-management.md#unified-managed-ai-lifecycle-and-legacy-yaml-import).
Publication never grants transfer approval or proves inference readiness.
