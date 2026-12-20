# Security

This page describes what booeluo protects against today, how, and what it deliberately does not do yet. It is written for operators deciding how to deploy booeluo and for reviewers. Its original review scope is milestone P1 ("Storage First"): a single-host Compose stack with a mock embedder, a self-hosted Moebooru that stores the uploaded originals, and the opt-in storage ingestion and source metadata workers. It is based on whole-repository security reviews at the end of P0 and at the end of P1; the issues they found were fixed (see [Recent fixes](#recent-fixes)). The later AI provider and budget controls are documented in the AI section below. The standard installation is API-first, with loopback-published ports by default and optional HTTPS for LAN clients. External connections must use their documented authentication and certificate verification requirements. Nothing here is a certification or an audit result.

- [Scope and threat model](#scope-and-threat-model)
- [Controls in place](#controls-in-place)
- [Accepted risks and known gaps](#accepted-risks-and-known-gaps)
- [Operator checklist](#operator-checklist)
- [Dependency scanning](#dependency-scanning)
- [Reporting issues](#reporting-issues)
- [Recent fixes](#recent-fixes)

## Scope and threat model

**Deployment.** One host runs the Compose stack from [deploy/compose.yaml](../deploy/compose.yaml): PostgreSQL with pgvector and NATS JetStream (bundled or external), the one-shot `migrate`, and the `api`, `coordinator`, `outbox` and `worker-embedding` roles; optionally (Compose profiles `booru` of the Booru overlay, `ingestion`, `metadata`) a pinned Moebooru with its own database roles and the `worker-ingestion` and `worker-metadata` roles, which reach Moebooru only over its HTTP API.

**Trusted.** The operator and anyone with a shell on the host or access to the container engine. They can read the secret files, the database and the volumes; nothing in booeluo tries to defend against them.

**Untrusted.** API clients. They reach the API through Caddy (local HTTP by default, or HTTPS with optional client certificates) and authenticate with bearer tokens. A client may send arbitrary requests, bodies, uploads and headers, and may try to read or act on another client's jobs.

**Assets worth protecting.** The API tokens and service passwords, uploaded images (private by default: they leave the host only when the operator enabled AI and external transfer was approved for the individual image), the AI provider API keys and the budget they can spend, derived results, and the availability of the pipeline.

**Out of scope.** Multi-host and high-availability deployments, Kubernetes, hostile co-tenants on the same host or container engine, compromised dependencies or base images (beyond pinning, see [Supply chain](#supply-chain)), physical access, and the behaviour of an AI provider once it has received a request: what a provider stores, logs or bills is governed by that provider. AI is optional and off by default ([AI providers](#ai-providers)); its configuration path was verified with mock providers only, not against a live paid provider.

## Controls in place

### Authentication and authorization

- Every `/v1/*` route and `/metrics` requires `Authorization: Bearer <token>`. Principals are configured in `api.principals` with a name, a role (`client` or `admin`) and a token. Tokens must be 32..1024 printable ASCII characters. Only their SHA-256 digests are kept in memory, and a presented token is compared with every digest in constant time without an early exit.
- A missing, malformed or unknown token is `401` with `WWW-Authenticate`; a client on an admin route is `403`.
- **Browser sessions (S7a, off by default).** These rules apply:
  - `POST /v1/session` exchanges a principal token once for a random session ID in an `HttpOnly`, `SameSite=Strict`, `Path=/` cookie. The cookie is `__Host-` prefixed and Secure unless `secure_cookie: false`, which is allowed only on a loopback listener.
  - The server keeps only the ID's SHA-256, in memory, with an absolute and an idle expiry.
  - Unsafe methods authenticated by the cookie need the session's CSRF token in `X-CSRF-Token` and a same-host or allowed `Origin`.
  - CORS is off unless exact origins are listed.
  - Administrator sessions need `api.session.allow_admin` and use a shorter TTL. The admin token itself is never stored in the browser or returned.
  - A request carrying `Authorization` is always authenticated by the bearer token and never by the cookie.
  - Every API response carries `Content-Security-Policy: default-src 'none'`, `X-Frame-Options: DENY`, `nosniff` and `Referrer-Policy: no-referrer`.
- **Media.** Media responses are `private, no-cache` with `Vary: Cookie, Authorization`, so no shared cache keeps them, and authorization is checked on every revalidation.
  - Only sniffed image types are served inline.
  - Staged (unvalidated) uploads are never served. The sources are the verified stored original as the Booru serves it (checked against the stored MD5), derivatives the isolated decoder produced, and the Booru's own sample and preview.
  - No path, storage reference or upstream URL appears in any response.
- Clients see only their own jobs. Another principal's job is `404`, the same as a job that does not exist, for reads, events, retry and cancel. Admins see all jobs.
- `POST /v1/jobs` by `asset_id`: fixture assets are shared, but a staged upload can be named only by the principal that uploaded it (`assets.owner_principal`, migration 0006) or by an admin. Anyone else gets `422 asset_not_found`, exactly like an unknown asset, also when the upload is no longer active. Idempotency is decided before the asset is resolved, so a stored job still replays. Ownership is recorded by principal name: renaming a principal in the configuration makes its earlier uploads usable only by an admin. `POST /v1/jobs` creates only `p0-embedding-v1` jobs and refuses a `staged_upload` input (uploaded for permanent storage) with `422 plan_source_mismatch` — after the access check, so another principal's upload still reads as `asset_not_found`.
- **Duplicate-post oracle closed for clients.** Identical bytes uploaded by two principals end up in one Moebooru post; the second upload is bound as `duplicate_existing` (Moebooru answered 423 with the existing post). Showing that provenance or the post ID would tell a client that someone else stored the same image, and which post it is. A binding reached by md5 lookup or by the tagless re-send after an uncertain send (`reconciled`) can point at another principal's post as well. For non-admin principals the API therefore reports the post only when the principal's own upload created it (`provenance: created`): for `duplicate_existing` and `reconciled` bindings `GET /v1/jobs/{id}` returns `post_id: null` and `provenance: null` (the storage `state` and hashes are still shown) and strips `post_id`/`provenance` from that job's event payloads; administrators see everything. Residual: a client still learns that its upload completed as stored, and the shared hashes are its own content; and an unresolved upload's safe error code (for example `booru_post_deleted`, when Moebooru answers with a deleted post holding the same content) can tell a client that the same image was stored and deleted earlier.
- **Source metadata follows the same oracle rule.** Metadata snapshots belong to the Booru post and are shared by every asset revision bound to it, so another principal's tags or source would reveal what that post holds. For a non-admin principal `GET /v1/jobs/{id}` shows the snapshot content (tags, tag types, source, rating, status, dimensions, MD5, digest, a conflicting MD5) only when the principal's own upload created the post (`provenance: created`); otherwise only the metadata state, the last attempt and success times and the error code (`snapshot_withheld`; version, observation time, digest and conflicting MD5 are withheld too). `metadata.*` job events never carry tag or source content, and for such a binding a non-admin's event stream also drops their version, digest and ordering fields (and those of the metadata step's `step.succeeded`). The refresh request (`POST /v1/jobs/{id}/metadata/refresh`) is limited to the job's owner and admins (anyone else gets `404`), creates at most one refresh in progress per revision and only re-reads metadata; it never uploads, deletes or changes storage. Exact shapes: [api/openapi.yaml](../api/openapi.yaml). Residual: a client whose upload was bound to an existing post still learns the metadata state and the attempt / success times of its own revision.

| Route | Auth | Notes |
|---|---|---|
| `GET /health/live` | none | liveness only; no details beyond failing check names |
| `GET /health/ready` | none | names of failing checks (e.g. `postgres`, `schema`); result cached for 1s |
| `GET /metrics` | admin | Prometheus text format; aggregate counts only |
| `POST /v1/jobs` | client | submit for a fixture or own staged upload; `Idempotency-Key` required |
| `POST /v1/uploads` | client | staged upload (when `api.uploads.enabled`); non-admins bounded by their staging share |
| `GET /v1/jobs` | client | own jobs (admin: all) |
| `GET /v1/jobs/{id}` | client | own job (admin: any); otherwise 404; a client sees the post of a storage binding only when its own upload created it (`created`) |
| `GET /v1/jobs/{id}/events` | client | SSE stream of an own job |
| `POST /v1/jobs/{id}/retry` | client | own job |
| `POST /v1/jobs/{id}/metadata/refresh` | client | own stored job; creates a `p1-metadata-refresh-v1` job (at most one in progress per revision; non-admins: per-revision cooldown, `429 metadata_refresh_too_soon`) |
| `POST /v1/jobs/{id}/cancel` | client | own job |
| `POST /v1/jobs/{id}/storage/reconcile` | admin | re-arms an `uncertain` or `unresolved` storage job; requires `acknowledge_duplicate_risk` |
| `GET /v1/workers` | admin | worker instances and their leases |
| `GET /v1/system/health` | admin | per-role heartbeats and readiness checks |
| `POST /v1/session` | none | browser login (when `api.session.enabled`): exchanges a principal token for an `HttpOnly`, `SameSite=Strict` cookie; Origin checked; failed logins throttled per address |
| `GET`/`DELETE /v1/session` | client | caller identity, role, CSRF token and features / logout |
| `GET /v1/booru/*` | client | Booru BFF reads through the adapter (shared collection); `md5:` search is admin only; the Processing link of a post only for its owner when the owner's upload created the post (admin: all) |
| `PATCH /v1/booru/posts/{id}` | client | tag/rating/source edit when `api.booru.edits` is not `off`; `expected_change` required; frozen while a writeback incident is open |
| `DELETE /v1/booru/posts/{id}` | admin | soft delete; a post backing an active asset needs an open deletion intent |
| `GET /v1/assets/{id}`, `/media/*`, `/v1/regions/{id}/crop` | client | own active assets (admin: all); quarantined assets refused to everyone for media |
| `GET /v1/uploads` | client | own upload receipts by idempotency key or batch |
| `GET /v1/system/{providers,messaging,storage,events}` | admin | redacted provider profiles and usage, outbox/streams, capacity, recent safe events |
| `GET /v1/system/ai` | client | AI capability, plan and budget summary without any secret ([AI providers](#ai-providers)) |

The role health listeners of coordinator, outbox, worker-embedding, worker-ingestion and worker-metadata (`health.listen_address`) serve only `/health/live` and `/health/ready` and must be loopback addresses inside the container.

### Secrets

- Application secrets (PostgreSQL and NATS passwords, API tokens and native TLS credentials) can be given directly or as files. Caddy manages its own signing keys in `caddy-data`. **A configured file always wins** over a direct value; TLS material additionally accepts Kubernetes-style directories (`*_file` > directory key > inline PEM) and the PostgreSQL password a CloudNativePG-style secret directory (lowest). Details: [configuration.md](configuration.md#secrets).
- **Separate Processing PostgreSQL credentials** ([operations.md](operations.md#processing-database-roles)): the server's bootstrap superuser `booeluo_processing` (`postgres_password`) is used only by the `postgres` server and the explicit one-shot provisioning step `db-provision`; `migrate` logs in as the migration role `booeluo_migrator` (`postgres_migrator_password`), which owns the Processing schema objects but has no `SUPERUSER`, `CREATEDB`, `CREATEROLE`, `REPLICATION` or `BYPASSRLS`; `api`, `coordinator`, `outbox`, `worker-embedding`, `worker-ingestion` and `worker-metadata` log in as the runtime role `booeluo_app` (`postgres_app_password`), which has only `SELECT`/`INSERT`/`UPDATE`/`DELETE` on the tables, sequence usage and routine execution (granted through default privileges of the migration role), no `CREATE`, no `TRUNCATE`, and owns nothing. Each container mounts only its own login's secret; no Processing role receives the administrator password or a Booru database credential. Provisioning is explicit and idempotent, never drops anything or rotates a password, and never takes over objects of another owner without `ADOPT_OWNER`. The model is verified by `make processing-db-check` and tested by [tests/dbprivileges](../tests/dbprivileges) (also against the live acceptance stack).
- **Booru service API key** (`moebooru_service_api_key`, created add-only by `make booru-secrets-init`): mounted only into `moebooru-setup` (which creates the service account with it), `worker-ingestion` and `worker-metadata` (`booru.auth.api_key_file`; the metadata worker only reads posts); no other Processing role mounts it, resolves `booru.*` or receives a `BOOELUO_BOORU_*` variable, and no Processing role ever receives a Moebooru database or administrator secret or `BOOELUO_BOORU_POSTGRES_*` (render-tested in `tests/bootstrap` and `tests/booru`). **Scope:** the key authenticates the Privileged (level 30) service account, so whoever holds it can upload and edit posts in the whole Moebooru collection, not just booeluo's uploads; booeluo itself only uploads (without tags), looks posts up, reads originals back and reads post metadata with tag types; it never edits or deletes posts. `worker-metadata` uses the key for reads only **by convention** (its code issues only the metadata read), not by a Moebooru permission: compromising that role yields a write credential. A read-only Booru path for `worker-metadata` is a deferred hardening item; a second Moebooru account would not provide it, because even a Member-level account can edit posts ([Accepted risks](#accepted-risks-and-known-gaps)). The key is sent as a form field on uploads and as a query parameter on reads (`GET post.json`, including every metadata read): Moebooru filters it from its own log, but a proxy in between would log it, so keep `booru.endpoint` on the private network without a logging proxy ([booru.md](booru.md#operational-notes-and-limits)). Rotation: change it in Moebooru, then replace the file and restart `worker-ingestion` and `worker-metadata` (the setup task refuses a mismatch instead of re-keying).
- **AI provider keys** are separate from all of the above: see [AI providers](#ai-providers).
- Compose passes passwords and tokens as Compose secrets under `/run/secrets/` and only the `*_FILE` paths through the environment. `make secrets-init` creates random 48-character values in `deploy/secrets/` (mode 0700, git-ignored); NATS gets its password from an entrypoint that exports it only into the server process.
- Secret values are wrapped in a type whose string and JSON forms are redacted; configuration errors and logs never contain them. PostgreSQL connection strings are built without the password.
- `.gitignore` excludes `deploy/secrets/*` (except `*.example`), local env and override files, and private key and certificate files (`*.key`, `*.pem`, `*.crt`, `*.p12`, `*.pfx`) at the repository root and under `deploy/`.

### Input handling

- JSON bodies are bounded (`api.max_body_bytes`, default 16 KiB), decoded strictly (unknown fields, trailing data and wrong types are `400`) and require `Content-Type: application/json`. Query strings are parsed strictly; unknown or repeated parameters are `400`. Path IDs must be UUIDs; cursors are versioned and validated.
- Uploads: `Content-Length` is required and bounded (`api.uploads.max_bytes`); the format is detected from magic bytes and must match the declared `Content-Type` and the allow-list (PNG, JPEG, PPM); only the image header is decoded to check the dimensions against `max_pixels`, so pixel data is never decompressed. Files get random names inside the staging root, never client-supplied names or paths.
- Clients never pass file paths or URLs. Storage references are validated as clean relative paths (no `..`, hidden elements, backslashes or control characters) in the application and again by CHECK constraints in the database.
- All SQL is parameterized; the only identifier that is interpolated, `postgres.schema`, is validated against a strict pattern and quoted. NATS subjects are fixed; message envelopes are versioned, size-bounded and validated, and malformed messages are terminated, not redelivered.
- Error responses carry a code, a fixed message and the request ID, never internal error text, SQL or file paths.

### Transport and TLS

TLS is off by default at the existing trusted-local boundary: Caddy publishes the API on `127.0.0.1`, and PostgreSQL and NATS talk to the roles over the Compose network. It can be enabled separately:

- **Backend ingress:** the official pinned Caddy image always owns the application endpoint. Root `.env` explicitly enables internal-CA TLS and optional mandatory client authentication. No API port, admin port, redirect port or QUIC port is separately published. Native `api.tls` is retained only for non-ingress deployments; standard Compose rejects it. See [transport operations](operations.md#backend-http-tls-and-mtls).
- **PostgreSQL:** `postgres.sslmode` with libpq semantics (`verify-full` checks the chain and host name, `verify-ca` the chain only); CA, client certificate and key from files, a directory or inline PEM; every TLS connection requires TLS 1.2 or later (`disable` and the plaintext fallback of `allow`/`prefer` are not encrypted at all).
- **NATS:** a `tls://` URL with CA and optional client certificate; TLS 1.2 minimum. TLS settings with a `nats://` URL are rejected at load.

PostgreSQL `verify-full` and NATS `tls://` were exercised against real servers with the right and the wrong CA and host name. PostgreSQL and NATS client certificates (mTLS) are implemented but were not tested against real servers.

### API admission limits

The Go API, not a Caddy plugin, applies bounded in-memory token buckets after
checking credentials and before handlers. Only configured principal names index
state; raw tokens, arbitrary identities, paths and forwarding headers do not.
Bearer and cookie sessions share the principal's budget, while media and SSE
admission are isolated from general API traffic. Invalid/anonymous requests use
one shared bounded bucket. Existing upload limits, auth/CSRF/ownership checks and
SSE connection limits remain mandatory. `429` uses the normal safe JSON envelope
and `Retry-After`. No spoofed `X-Forwarded-For` value selects a quota.

These process-local counters are not a distributed security quota or DDoS
protection. Multiple API processes would each have their own limits. Shared
frontend tokens also represent shared principals. Full user identity and a
Valkey-backed limiter are future work; neither dependency is introduced now.
Caddy's TLS key exchange defaults do not establish post-quantum authentication
or prove that a particular connection negotiated PQC. mTLS service identity is
not a replacement for API authorization.

### Data protection

- With AI disabled (the default), booeluo makes **no outbound network calls** other than to the configured PostgreSQL and NATS and, for a role that requires the Booru (`worker-ingestion` and `worker-metadata`), the configured internal Moebooru endpoint (`booru.endpoint`; the adapter never follows redirects to another origin and never sends credentials to file URLs). There is no telemetry and no update check, and no model API is contacted. Moebooru itself must stay on the private network: upstream does not access-control originals and its sign-up endpoints are disabled by a booeluo guard ([booru.md](booru.md)). Uploaded and fixture images are read only from the local fixture mount and the staging volume; with AI disabled, **private images never leave the system**, and the only other HTTP client in use is the role's own `-healthcheck` probe of its loopback readiness endpoint. With AI enabled, `api`, `worker-vision` and `worker-embedding` additionally call the endpoints of the provider file, and nothing else ([AI providers](#ai-providers)).
- Staged uploads are bounded by a global quota (`api.uploads.quota_bytes`) and, for every non-admin principal, by a per-principal share (`api.uploads.max_bytes_per_principal`, default a quarter of the quota, and `max_files_per_principal`, default 10000): one client can no longer fill the global quota and push everyone into `507 staging_quota_exceeded`; it gets `507 staging_principal_quota_exceeded` itself. The share counts the principal's retained inputs plus its uploads in progress, is checked before anything is written and again, serialized per principal, in the transaction that accepts the upload. Admins are exempt (bound by the global quota only): they are the operators and may need to stage bulk imports. A cleanup loop in the api releases inputs no unfinished job needs after a retention period and removes orphaned files. **Storage-plan originals are retained** until Moebooru holds a verified copy: they are released only when stored and verified, idle for `api.uploads.cleanup.retention` and, for an upload Moebooru transformed (JPEG metadata stripped), only with `api.uploads.cleanup.release_transformed: true` (default false). A canceled storage-plan upload that **never sent anything** to Moebooru is discarded after the same retention, a failed one only after `api.uploads.cleanup.failed_unsent_retention` (default 168h, at least the retention) so an operator can fix the Booru and retry first (revision invalidated, a later retry is `422 input_invalidated`); uncertain and unresolved uploads, and uploads that sent anything, are never released automatically ([booru.md](booru.md#staging-retention)). The staging volume can therefore hold user images for an unbounded time; it is not encrypted and must be protected and backed up like the Booru volume.
- Stored images are as private as the Moebooru instance: booeluo's per-principal access control applies to its own API (the post binding and hashes are shown only to the asset's owner and admins; the same bytes uploaded by two principals never expose one's asset to the other), but Moebooru lists posts to anonymous readers and serves every original under `/data/` without access control. Never expose Moebooru beyond the private network.
- Heartbeats record a random instance ID, the role, an optional operator label and the build version; never host names, addresses or error text.

### AI providers

AI is optional and off by default. Without `BOOELUO_AI_ENABLED=true`, no provider file, key or `BOOELUO_PROVIDERS_*` setting reaches any container (render-tested in `tests/bootstrap`). Reference: [configuration.md](configuration.md#ai-providers).

- **Keys are files outside the configuration.** The provider file never holds a key; it names a key file (`api_key_file`) or an environment variable (`api_key_env`). Configuring both, or a key together with `auth: none`, is an error rather than a silent choice, and a connection without credentials must say `auth: none` explicitly. Key files live in `deploy/secrets/ai/` (git-ignored, like the provider file `deploy/config/providers.yaml`).
- **Who can read a key.** The key directory is mounted read-only into `api`, `worker-vision` and `worker-embedding` only. `migrate`, `coordinator`, `outbox`, `worker-attributes`, `worker-ingestion`, `worker-metadata` and the infrastructure containers never receive it. Each service reads only the keys of the connections whose capabilities it calls. `make ai-check`, `make ai-status`, `make ai-unresolved` and `migrate` never read a key.
- **File modes.** The containers run as UID 65532, so a key file must be mode 0644 and the key directory 0755; they are protected on the host by the private parent directory `deploy/secrets` (mode 0700). Keep that parent private. A key directory configured elsewhere with `BOOELUO_AI_SECRETS_DIR` needs the same protection from you.
- **Prefer files to environment variables.** A key passed with `api_key_env` is visible in the container's environment (`inspect`, `/proc/<pid>/environ`, `compose config`).
- **Never disclosed.** Keys are held in the redacting secret type. They do not appear in configuration errors, logs, `-print-config`, `make ai-check` output or any API response. Validation errors name the setting, never its value; a key pasted into `api_key_env` by mistake is rejected without being echoed.
- **`GET /v1/system/ai`** is readable by every authenticated principal, so that the upload page can offer only plans that can run. It returns capability names, profile ids, model names, connection names, plan availability and the budget totals of each account. It does not return keys, key file paths, base URLs, headers or request content. Budget totals are visible to every signed-in user of the installation.
- **Destination control.** Requests go only to the `base_url` of the configured connection. TLS verification cannot be disabled, plain HTTP is accepted only for a loopback address with an explicit flag, redirects are refused (a provider cannot forward the request and its key elsewhere), proxy environment variables are ignored, a set of security-relevant headers cannot be overridden, and request and response sizes are bounded. Nothing in a request or in model output can change the destination. For OpenRouter, routing is always restricted to the upstream allowlist of the profile, with fallbacks disabled.
- **What is sent.** `worker-vision` and `worker-embedding` send a reduced derivative of the image, not the original file; `api` sends the text of a search query for embedding and the texts of the documents being reranked. An image is sent only after external transfer was approved for that asset (`transfer_not_approved` otherwise, before anything is reserved or sent), and this applies to self-hosted endpoints as well. Enabling AI approves nothing by itself.
- **Spending control.** Every call is reserved against a budget account in PostgreSQL before it is sent, with caps on money, total attempts, attempts per request and concurrent paid calls. A refused reservation sends nothing; an outcome that is not known keeps its amount reserved until an operator resolves it. The account is identified by its id, so a replaced key does not grant a fresh allowance ([configuration.md](configuration.md#budget)). The cap limits what booeluo sends, not what the provider bills: set a spending limit at the provider as well.
- **Recorded.** Provider requests are recorded as metadata (profile, model, state, cost, timing); prompts, image bytes and keys are not stored in that record.

### Containers and deployment

- Role images are `scratch` images with one static binary (`CGO_ENABLED=0`, `-trimpath`) and CA certificates, running as UID/GID 65532, with a read-only root file system, all capabilities dropped, `no-new-privileges`, and memory and PID limits.
- Bundled PostgreSQL and NATS run with `no-new-privileges`, a PID limit, a memory limit and all capabilities dropped; PostgreSQL keeps only `CHOWN`, `DAC_OVERRIDE`, `SETUID` and `SETGID` for its entrypoint (the server itself runs as `postgres` with no effective capabilities), NATS keeps none. NATS monitoring listens on the container loopback only.
- PostgreSQL and NATS publish only on loopback. Caddy defaults to loopback and can bind a specific private IPv4 address with TLS. The Go API has no published port.
- Third-party and build images are pinned by version and digest; role images always carry an explicit tag, never `latest`.
- Memory and PID limits are honored by Docker Compose; under `podman compose` they depend on the provider and on cgroup delegation (see [operations.md](operations.md#rootless-podman)).

### Availability bounds

There is no general rate limiting (see below), but everything a client can trigger is bounded: request bodies and upload sizes, the HTTP server's header/read/write/idle timeouts, a per-request timeout for database work, page sizes, SSE streams (count, duration, batch size), the staging quota and each non-admin's share of it, the metadata refresh cooldown per asset revision for non-admins (`api.metadata_refresh_min_interval`), worker concurrency and handler timeouts, and readiness checks (2s per check, cached for 1s). Retries (worker, coordinator, outbox, reconnects) use bounded backoff.

### Logging

- Logs are structured (JSON or text). API requests on authenticated routes are logged at info with request ID, method, route pattern (never the raw path or query), status, duration, the client's peer address (`remote_addr`, from the connection; forwarding headers such as `X-Forwarded-For` are ignored) and, when authenticated, the principal name. `401` and `403` are logged at info. Requests to unauthenticated routes (health checks, unknown paths answered with `404`, wrong methods answered with `405`) are logged at debug only, so probing of unknown paths is not visible at the default log level. Tokens, `Authorization` headers and other secrets are never logged.
- Behind a reverse proxy or a port-forwarding container engine, `remote_addr` is the proxy's address; there is no trusted-proxy option.
- Health checks log only state transitions, not every probe.

### Supply chain

Direct Go dependencies (from [go.mod](../go.mod), Go 1.27.4):

| Module | Version | Used for |
|---|---|---|
| `github.com/jackc/pgx/v5` | v5.13.0 | PostgreSQL driver and pool |
| `github.com/nats-io/nats.go` | v1.56.0 | NATS and JetStream client |
| `go.yaml.in/yaml/v3` | v3.0.6 | configuration file parsing |

Indirect dependencies are listed in `go.mod` and pinned by `go.sum`. Everything else is the Go standard library. The final P1 dependency update raised `github.com/klauspost/compress` to v1.20.2 (GO-2026-6865, panic on two-block frames; fixed in 1.20.2) and `golang.org/x/crypto` to v0.60.0 (GO-2026-5932, the unmaintained `openpgp` package; the advisory's fixed version is the pseudo-version `v0.58.1-0.20261009181718-2f1f834330b2`, so every tagged release from v0.59.0 includes it; booeluo never imports `openpgp`), which also moved `golang.org/x/sync` v0.25.0, `golang.org/x/sys` v0.50.0 and `golang.org/x/text` v0.44.0.

## Accepted risks and known gaps

These are known and accepted for the single-host P1 milestone. Several of them must be addressed before the API is exposed beyond the host or real models are added.

- **No rate limiting or lockout** on authentication, and few per-principal bounds: staging space has a per-principal share and a non-admin's metadata refresh of a revision has a cooldown (`api.metadata_refresh_min_interval`, default 1m, `429 metadata_refresh_too_soon`), but job submissions, uploads per second and SSE streams are bounded globally, not per client.
- **Token strength is only length-checked** (32..1024 characters). `make secrets-init` generates strong values; hand-written tokens are not checked for entropy.
- **Plain HTTP by default.** The default Caddy listener is loopback-only. [LAN access](installation.md#https-on-a-lan) requires HTTPS; Caddy still uses HTTP to reach the private Go API.
- **Cleartext service traffic in the default stack.** Bundled PostgreSQL and NATS talk to the roles without TLS over the Compose network. The long-running roles share one PostgreSQL runtime role and all roles one NATS user, and the NATS user has no subject-level permissions.
- **Limits of the PostgreSQL privilege model.** (The P0 exception, where `migrate` and every role logged in as the superuser, is closed by the three-login model under [Secrets](#secrets).) What remains:
  - The runtime role can modify or delete any Processing row, including `schema_migrations` rows (a deleted row makes `migrate -verify` and role startup fail; it cannot change the schema). It shares one login across the long-running roles (`worker-ingestion` and `worker-metadata` included); per-role users need their own grants (not provisioned).
  - Provisioning revokes PostgreSQL's `PUBLIC` defaults (`CONNECT`, `TEMPORARY`) on the Processing database, so only the Processing logins (and superusers) can connect: on a shared server Moebooru's `moebooru_owner`/`moebooru_app` cannot connect to it, and the Moebooru provisioning revokes `PUBLIC` on the `moebooru` database in turn. Other logins on the server can still connect to the maintenance databases (`postgres`, `template1`), which hold no booeluo data. Provisioning fails verification if `PUBLIC` has `CREATE` on `public` (pre-PostgreSQL 15 defaults) instead of revoking it.
  - The migration role has `CREATE` on the database (only so that `migrate -create-schema` can create a schema) and, as owner, can alter or drop every Processing object.
  - The administrator `booeluo_processing` remains the server's superuser and its password stays in `postgres_password` on the host; anyone who can read the secrets directory or exec into the `postgres` container has full control of the server.
  - On a shared server (`POSTGRES_INSTANCES=1`) that superuser can read Moebooru's `moebooru` database too; the least-privilege Processing logins cannot connect to it. Use `POSTGRES_INSTANCES=2` or an external server where that matters ([booru.md](booru.md#database-provisioning-and-privileges)).
  - Existing installations are adopted only explicitly (`make processing-db-provision ADOPT_OWNER=booeluo_processing`). The **legacy superuser mode** (`BOOELUO_LEGACY_SUPERUSER=1`, [deploy/postgres/compose.legacy-superuser.yaml](../deploy/postgres/compose.legacy-superuser.yaml)) restores the old superuser wiring for an installation that is not adopted yet: in that mode database ownership is **not** isolated and the applications have superuser access; it warns on every `make` invocation and in `make bootstrap-check`.
  - Password rotation is manual.
  - The second server `postgres-booru` (`POSTGRES_INSTANCES=2`) has its own admin credential, which is never given to a Processing role.
- **Environment-visible secrets.** A secret given as a direct value (`BOOELUO_*` variable, including inline PEM) is visible to `inspect`, `/proc/<pid>/environ` and `compose config`. Use files.
- **Staging.** The quota is global with a per-principal share for non-admins (an admin can still fill it); the share is enforced by the single api process (uploads in progress are counted in memory, committed inputs in the database), so it assumes one api instance per staging volume, as deployed. Released files are unlinked but not overwritten, and nothing is encrypted at rest (neither staging nor the database volumes).
- **Retention.** Jobs, events, results, asset fingerprints (SHA-256, size) and post bindings are kept indefinitely; there is no automatic retention or deletion API. booeluo never deletes a Moebooru post (cancellation included). Transformed storage-plan uploads stay in staging until a retention policy is approved (`release_transformed`); storage-plan inputs that never sent anything are discarded after `api.uploads.cleanup.retention` (all jobs canceled) or `api.uploads.cleanup.failed_unsent_retention` (a job failed); the other unreleased storage-plan inputs (uncertain, unresolved, failed after a send) are kept without expiry until an operator resolves or removes them, and keep counting against their owner's staging share.
- **Storage ingestion is not exactly-once.** Moebooru has no idempotency key; an uncertain upload is reconciled by md5 lookup and a bounded tagless re-send that relies on Moebooru's unique md5 index. An operator reconcile (`acknowledge_duplicate_risk`) accepts that in the worst case a second post may appear, which would have to be removed in Moebooru by hand.
- **worker-metadata holds a write-capable Booru key.** It needs only reads, but uses the upload service account's API key (in GET query strings); its read-only use is a code convention. A separate Moebooru account does not fix this: Moebooru has no read-only API role — even a Member-level account can edit posts (tags, source, rating) — so a genuinely read-only path needs anonymous reads (if the instance allows them for `post.json`; what they see of hidden or deleted posts would have to be verified) or a reading proxy that only forwards `GET post.json` with a key the worker never holds. Deferred: the metadata worker runs on the private backend network with the same trust as `worker-ingestion`, and narrowing it means building and testing that proxy or anonymous read path, not just provisioning a second account.
- **Existence oracle for identical images.** A non-admin whose upload is bound to an existing post (`duplicate_existing` or `reconciled`) does not see the post ID, provenance or snapshot content, but it still learns that the identical bytes were stored before: its upload completes as `stored` without a post of its own, and its metadata reports `snapshot_withheld: post_not_created_by_this_upload` once source metadata exists. Hiding that would require pretending to upload again; it is accepted because the client already holds the image and learns nothing about who stored it or what the post contains.
- **Booru traffic is plain HTTP on the shared backend network.** `worker-ingestion` and `worker-metadata` talk to Moebooru over `http://moebooru:3000` (images, API key in the form or query string) on the one Compose `backend` network, and every role on that network (api, coordinator, outbox, workers, PostgreSQL, NATS) can reach Moebooru, which serves every original under `/data/` without access control. Accepted for the single-host deployment, where that network is internal to the host. Recommendation for anything else: a separate network that only Moebooru and the two Booru workers join, and TLS (`booru.endpoint` `https://` with `booru.tls.ca_file`) whenever the traffic leaves the host.
- **Moebooru supply chain.** The Moebooru image installs gems from upstream's `Gemfile.lock` and npm packages from its `package-lock.json` ([deploy/moebooru/Containerfile](../deploy/moebooru/Containerfile)). npm verifies the lockfile's integrity hashes, but the `Gemfile.lock` carries no checksums (gems are verified only by the registry's TLS), and `npm ci` runs the packages' install scripts at build time. The source commit and base image are pinned; dependency contents beyond that are trusted. Build the image in a network-restricted builder and review lockfile changes when bumping the Moebooru commit.
- **Maintenance database on a shared server.** Provisioning revokes `PUBLIC` `CONNECT` on the Processing and Moebooru databases, but PostgreSQL's default `PUBLIC` `CONNECT` on the maintenance database `postgres` (and `template1`) stays: on a shared server (`POSTGRES_INSTANCES=1`) Moebooru's logins can connect to `postgres` (and the Processing logins too). It holds no booeluo or Moebooru data; it reveals the role and database names in the catalogs. Revoke it by hand (`REVOKE CONNECT ON DATABASE postgres FROM PUBLIC`) if that matters, or use `POSTGRES_INSTANCES=2`.
- **Source metadata is untrusted and may lag.** Tags, tag types and source are upstream data: bounded, stored and returned as JSON strings, never interpreted, and a source URL is never fetched by booeluo; clients must not render them as trusted markup. Tag types come from Moebooru's cache and may be up to a day old. A post replaced in Moebooru is detected (MD5 differs from the verified stored original) and recorded as `content_conflict` without touching storage; content replacement itself is not handled (deferred).
- **Upload validation is header-only.** That is enough for the mock embedder, which only hashes the bytes. **Before any real model worker decodes images, a decoder hardening review is required** (decompression bombs, malformed files, decoder vulnerabilities, sandboxing the decoder).
- **Backups are sensitive and not encrypted by booeluo.** `make backup` writes the private images, the Processing database and the Moebooru database (user password hashes, the service account's API key); `make backup-secrets` writes every password and token into a separate bundle. Both are files with mode 0600 under directories created 0700, never inside the repository, but they are not encrypted: encrypt them and store them apart. A restore treats the backup and the bundle as untrusted input (validated names and paths, no links in the bundle, the local Compose override and `.env` ignored, `pg_restore` only into a new project's own server), but integrity against a deliberate rewrite needs the backup digest recorded out of band (`BACKUP_EXPECT_SHA256`); see [operations.md](operations.md#backup-and-restore). There is no point-in-time recovery.
- **Monitoring.** Prometheus-based monitoring and alerting are planned, not implemented; `/metrics` exists but nothing scrapes it.
- **mTLS untested.** Client certificates for PostgreSQL and NATS are implemented and unit-tested, but not tested against real servers.
- **Readiness without an API token.** `/health/ready` names failing checks and is exposed on the same ingress as the API. With mTLS, clients must still present a valid certificate.

## Operator checklist

1. Generate secrets with `make secrets-init` (never reuse the `*.example` values) and keep `deploy/secrets/` at mode 0700.
2. Prefer files (or Compose secrets / secret directories) over direct values for every secret; avoid inline PEM for private keys.
3. Protect Caddy's PKI volumes and their backups. Distribute only the [verified public CA](installation.md#export-the-ca-and-test-https) to clients. For outbound TLS files, use [read-only mounts](operations.md#tls-in-compose).
4. For external PostgreSQL use `sslmode=verify-full` with the right CA; for external NATS use a `tls://` URL with a CA.
5. Keep the default loopback binding unless other devices need access. For LAN access, enable [Caddy HTTPS](operations.md#backend-http-tls-and-mtls) and restrict the ingress port to the intended clients at the firewall.
6. When running `worker-ingestion` or `worker-metadata`, create `moebooru_service_api_key` with `make booru-secrets-init`, keep Moebooru on the backend network, and resolve `unresolved` storage jobs so their staged originals do not accumulate. Investigate `content_conflict` metadata states by hand in Moebooru.
7. Provision the Processing database roles explicitly (`make bootstrap` does it on a new volume; otherwise `make processing-db-provision`, with `ADOPT_OWNER=booeluo_processing` for an installation from before the roles existed) and check them with `make processing-db-check`; do not run with `BOOELUO_LEGACY_SUPERUSER=1` longer than needed.
8. When using AI: keep provider keys as files under the selected secrets directory's `ai/` subdirectory (or the explicit AI key directory), give each key the smallest scope and a spending limit at the provider, set `cap_usd` deliberately, validate with `make ai-check`, approve external transfer only for images that may leave the host, and check `make ai-status` and `make ai-unresolved` regularly. Rotate a key by replacing its file and running `make ai-up`, then revoke the old key at the provider. The backup bundles do not contain the provider file or the keys ([operations.md](operations.md#backup-and-restore)).
9. Rotate a token or password by replacing its file and restarting the roles that use it (change passwords in PostgreSQL/NATS too). Passwords and tokens are read at startup only; TLS client certificates given as files to PostgreSQL are re-read per connection.
10. Run `govulncheck` (below) regularly and after dependency updates; rebuild images when the pinned base images get security updates.

## Dependency scanning

`govulncheck` v1.10.0 (run from the module cache with `go run`) reported **no vulnerabilities** after the final P1 dependency update (2026-12-06). Run it with:

```bash
go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...
```

`go mod verify` checks that the module cache matches `go.sum`.

## Reporting issues

Please do not open public issues for security problems. Open a private report to the repository owner (for example a GitHub private vulnerability report, if enabled) with a description, the affected version or commit, and steps to reproduce.

## Recent fixes

Found by the security review at the end of P1 and fixed with tests:

- **Staging quota pinning.** A client could upload with `?plan=p1-storage-v1`/`v2` and cancel at once (or upload while no ingestion worker ran, or have Moebooru reject the file before any send): the original was retained forever and the global quota let one client push everyone into `507`. Never-sent canceled uploads are now discarded after the staging retention, failed ones after the longer failed-unsent retention (race-safe with retry, reconcile and the fenced send checkpoint; a later retry is `422 input_invalidated`), and every non-admin principal has its own share of staging (`507 staging_principal_quota_exceeded`).
- **Metadata refresh volume.** A client could request metadata refreshes of a revision back to back. A non-admin now gets `429 metadata_refresh_too_soon` (with `Retry-After`) within `api.metadata_refresh_min_interval` (default 1m) of the revision's last metadata attempt or refresh request; replays and admins are unaffected.
- **Admin name in a client's event stream.** `storage.reconcile_requested` carried the reconciling admin's principal name (`actor`) into the owner's SSE stream. `actor` is now streamed to admins only (all event types).
- **Vulnerable indirect dependencies** (`klauspost/compress`, `golang.org/x/crypto`) were updated; see [Supply chain](#supply-chain).

Found by the security review at the end of P0 and fixed with tests:

- A client could submit `POST /v1/jobs` for another client's staged upload by its asset ID. Staged uploads are now limited to their uploader and admins (migration 0006), and other clients cannot tell them apart from unknown assets.
- API access log lines now carry the peer address; `401`/`403` stay at info and are tested to contain no token material.
- PostgreSQL TLS now sets TLS 1.2 as the minimum explicitly (as NATS and the API listener already did).
- Bundled PostgreSQL and NATS gained `no-new-privileges`, PID limits and dropped capabilities; role containers gained PID limits.
- `.gitignore` now excludes private key and certificate files at the repository root and under `deploy/`.

## Automatic writeback safety

Automatic writes require the verified additive-only guard v2 regardless of the production flag. The service credential is scoped to the Booru HTTP API; no Booru database or administrator credential is added to Processing. Existing tags are preserved, known AI-origin removals are suppressed, and uncertain sends are reconciled before retry. See [Automatic tag writeback](writeback.md).

## Local Compose mount labels

The deployment retains SELinux confinement, read-only bind mounts, per-service credentials and private host directories. The shared label on mounted files is not an additional authorization mechanism: DAC, file selection and container mount isolation still apply. Never mount the entire credentials directory into a service or relabel an unrelated host path. The optional sudo switch is limited to chcon on named regular secret files. See [SELinux](operations.md#selinux).

## Dynamic AI draft credential boundary (feature branch)

The opt-in admin draft API stores typed definitions only. Credential writes use an exact-revision endpoint, AES-256-GCM encryption with generation-bound associated data and a deployment master key file. Reads expose status only. The app database role remains shared: database grants alone do not isolate secrets by role. Restrict master key mounts to the authorized writer and future provider-execution roles, protect key backups independently of database backups, and do not rotate the master key without a reviewed re-encryption procedure. Revocation invalidates the current generation; send-time enforcement is pending integration. Production readiness requires the complete security and runtime acceptance suite.
