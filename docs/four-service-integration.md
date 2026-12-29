# Four-Service Mesh Integration, Deployment Handoff, and Peer Contract Proposals

This document records the R3 four-service integration architecture implemented on
branch `integration/four-service-mesh` for `github.com/sukanemoero/booeluo-backend`,
the Rootless Podman / Quadlet deployment handoff for the main `booeluo`
distribution orchestrator, migration/rollback rules, and concise proposals for
pending peer contracts.

## 1. Pinned Peer Baselines

| Peer | Repository | Pinned Revision | Verified Contracts |
| --- | --- | --- | --- |
| Core | `https://github.com/sukanemoero/booeluo-core` | `f73a7716c9021d024eee17ece14d021d39dcf2ab` | `docs/core/contracts.md`, `docs/core/openapi.yml` (v1.1.0), `docs/core/operations.md` |
| Security | `https://github.com/sukanemoero/booeluo-security` | `b5a4b44693b4409b721bcfd007b7790fc054bb62` | `docs/contracts.md`, `docs/operations.md`, `docs/acceptance.md`, `deploy/keycloak/realm.json` |

## 2. Implemented Backend Integration Boundaries

- **Go Module Rename:** Module path updated to `github.com/sukanemoero/booeluo-backend`.
- **Integrated Authentication (`federation.mode: integrated`):**
  - Verifies RFC 9068 RS256 `at+jwt` access tokens against Security's Keycloak
    JWKS (`internal/infrastructure/securityclient/oidc.go`) with bounded cache
    TTL (`<= 60s`), bounded refresh retry delay (`5s`), >=2048-bit RSA check,
    forbidden JOSE header rejection (`crit`, `jku`, `jwk`, `x5u`, `x5c`), exact
    issuer, and exact single Backend audience.
  - Rejects Core-only tokens (`aud=core-api`), browser ID tokens (`typ=JWT`),
    and unknown signing keys fail-closed.
  - **Forbids static admin/client bearer fallback** and legacy static-token
    browser sessions when `federation.mode=integrated`.
  - Job ownership uses issuer-qualified principal keys (`oidc:<sha256(iss\x00sub)>`);
    Backend job administration is authorized exclusively by configured Backend
    `admin_scopes`.
- **Execution Delegation & Immutable Snapshots (`internal/infrastructure/securityclient/delegation.go`, `internal/infrastructure/coreclient`, `internal/modules/execution`):**
  - Calls Keycloak's verified execution-delegation SPI
    (`grant_type=urn:booeluo:params:oauth:grant-type:execution-delegation`,
    `client_id=core-backend-execution`, `client-x509` mTLS with exact SPIFFE URI
    SAN, strict parameter allowlist, local RS256 verification of `aud=core-execution`,
    `scope=core.registry.execute`, `<= 60s` lifetime, `jti`, and signed
    `core_resource_id`/`core_revision_id`/`core_job_id`/`act.sub` bindings).
  - Redeems single-use grants at Core `POST /core/v1/execution-snapshot` and
    atomically persists immutable snapshots (`core_execution_snapshots`,
    migration `0048`) before execution begins.
  - **Uncertain Redemption & HTTP 409 Policy:** HTTP `409` is never treated as a
    local receipt. On `409` or uncertain transport/timeout outcomes, Backend
    inspects `core_execution_snapshots` first, audits the attempt in
    `core_redemption_attempts` (`replay_409_unverified` / `ambiguous`), and
    mints a bounded replacement grant (new `jti`) only when a valid human
    delegation token is present. Revision changes (`404` or mismatched local
    revision) fail closed with `ErrRevisionChanged` and never silently change
    the selected revision.
- **Scoped Provider Secret Resolution (`internal/infrastructure/securityclient/openbao.go`):**
  - Authenticates to OpenBao 2.7.4 via native certificate auth
    (`POST /v1/auth/cert/login` over mTLS) and reads ONLY authorized,
    version-pinned KV v2 paths (`GET /v1/<mount>/data/<prefix>/<name>?version=<v>`).
  - Rejects soft-deleted/destroyed versions, policy denials, and non-allowlisted
    or malformed `security:` references. Provider secret bytes stay strictly in
    memory (`secrets.Secret`) and never enter Core, Frontend, NATS payloads,
    logs, or `core_execution_snapshots`.
- **Reloadable Peer TLS & Explicit Proxy Isolation (`internal/infrastructure/peertls`):**
  - HTTPS-only (no plaintext fallback, no `InsecureSkipVerify`).
  - Reloads rotated CA trust bundles (overlap + old-CA retirement) and workload
    client leaf certificates on fresh handshakes without process restarts.
  - Supports `native_tls` and `explicit_proxy` independently; an explicit proxy
    outage fails closed with zero automatic direct bypass.
- **Process-Local HTTP Admission Control (`internal/modules/ratelimit`, `internal/modules/api/rate_limit.go`):**
  - Bounded process-local token-bucket rate limiter supporting both static
    principals and dynamic OIDC subjects (bounded 4096-entry LRU; unauthenticated
    callers share one anonymous bucket). Strictly process-local — NOT a global
    distributed limit; distributed provider concurrency and budget remain in
    PostgreSQL.
- **Capability & Readiness Contract (`GET /v1/capabilities`, `GET /v1/jobs/{id}/execution-snapshot`):**
  - Process liveness (`/health/live`) never depends on Core or Security.
  - `/v1/capabilities` reports configured capabilities, live per-dependency
    readiness (`database`, `security_oidc`, `security_openbao`, `core`), and
    explicitly pending peer-contract flags.

## 3. Rootless Podman & Quadlet Deployment Handoff

Backend does **not** embed Caddy ingress, Kuma/Envoy control planes, or a second
orchestrator. The main `booeluo` distribution repository consumes the following
inputs and lifecycle hooks:

- **Templates:** [deploy/quadlet/backend.env.example](../deploy/quadlet/backend.env.example)
  and [deploy/config/booeluo.integrated.example.yaml](../deploy/config/booeluo.integrated.example.yaml).
- **Renderer & Lifecycle Script:** [scripts/render-quadlets.py](../scripts/render-quadlets.py)
  and [scripts/backend-lifecycle](../scripts/backend-lifecycle) (exposed in Make
  via [deploy/quadlet.mk](../deploy/quadlet.mk)).
- **Uniform Targets:**
  - `make quadlet-build` (or `scripts/backend-lifecycle build`): Rootless Podman
    builds of pinned scratch non-root (`65532:65532`) role images (`api`,
    `migrate`, `coordinator`, `outbox`, `worker-embedding`, `worker-vision`,
    `worker-attributes`, `worker-ingestion`, `worker-metadata`).
  - `make quadlet-render QUADLET_OUT=<empty-dir>` / `make quadlet-install QUADLET_FROM=<dir>` / `make quadlet-uninstall`:
    renders hardened Quadlets (`ReadOnly=true`, `DropCapability=ALL`,
    `NoNewPrivileges=true`, bounded `--memory`/`--pids-limit`/`--cpus`,
    `noexec,nosuid,nodev` tmpfs, internal private DB/NATS network with zero
    public DB/NATS ports, loopback-only API port), verifies ownership markers,
    and atomically publishes systemd user unit links.
  - **Explicit One-Time Steps (separate from routine `up`):**
    `make quadlet-provision` (DB role provisioning) and `make quadlet-migrate`
    (PostgreSQL migrations + JetStream provisioning).
  - **Routine Lifecycle:** `make quadlet-up`, `make quadlet-down`,
    `make quadlet-restart`, `make quadlet-status`, `make quadlet-logs`,
    `make quadlet-test`.
- **OCI / GHCR Packaging Proposal:** Child CI may build and sign multi-role OCI
  images (`ghcr.io/sukanemoero/booeluo-backend-processing-<role>@sha256:...`)
  pinned by digest in main `booeluo`'s version lock. **This is a proposed
  handoff only; no images are published by this branch.**

## 4. Migration and Rollback Procedure (`0048_core_execution_snapshots.sql`)

Migration [0048_core_execution_snapshots.sql](../internal/infrastructure/postgres/migrations/0048_core_execution_snapshots.sql)
is additive and preserves all historical tables, vectors, job pins, and triggers
from `0001`–`0047`:

1. **Pre-Migration Backup:** Quiesce Backend roles (`down`), take a verified
   encrypted backup of Processing PostgreSQL, staging/artifact volumes, local
   configuration, and (if migrating from legacy Managed AI) the existing
   `master.key`.
2. **Apply Explicitly:** Run `make quadlet-migrate` (or `cmd/migrate`) as the
   dedicated `booeluo_migrator` role. Never run migrations automatically inside
   routine `up`.
3. **Preserve Legacy Lineage:** When operators export legacy local Managed AI
   revisions (`ai_registry_*` from `0037`–`0047`) into Core, record each mapped
   `(legacy_kind, legacy_id, legacy_revision) -> (core_kind, core_resource_id, core_revision_id)`
   tuple in `ai_registry_core_migration_map`. Historical `jobs`, `provider_profiles`,
   `ai_registry_execution_definitions`, `ai_registry_managed_spaces`, and
   `ai_upload_batch_pins` remain untouched and readable.
4. **Rollback:** Because `0048` does not alter or drop `0001`–`0047` objects, an
   older same-major image running in `standalone` mode can be restored against a
   pre-`0048` backup in isolation without data loss. Do **not** run destructive
   `DROP TABLE` on `core_execution_snapshots` or `core_redemption_attempts` if
   integrated jobs have already redeemed Core grants; retain audit records or
   restore the paired pre-upgrade snapshot after reconciling active work.

## 5. Concise Proposals for Pending Peer Contracts (NOT Implemented as Live Endpoints)

The following six peer contracts remain open and require cross-repository
agreement before enabling live end-to-end flows:

1. **Backend API OIDC Audience & Scopes (`booeluo-security`):**
   - Proposal: register exact single audience `backend-api` (distinct from
     `core-api` and `core-execution`), RFC 9068 `at+jwt` RS256, `<= 300s` TTL,
     with scopes `backend.jobs.read`, `backend.jobs.write`, and
     `backend.jobs.admin`.
2. **BFF-to-Backend Token Acquisition (`booeluo-frontend` + `booeluo-security`):**
   - Proposal: configure a dedicated confidential OIDC client (`backend-bff`)
     for Frontend Gateway to obtain `aud=backend-api` access tokens for Backend
     API calls, keeping browser tokens strictly server-side in the Gateway BFF
     and distinct from `core-api-client` tokens used for human execution
     delegation.
3. **Long-Running Async Authorization & Revocation Policy (`booeluo-security` + `booeluo-core` + `booeluo-backend`):**
   - Proposal: define bounded revocation freshness for queued/long-running jobs
     (e.g., Backend subscribes to Security RFC 8962 back-channel logout /
     performs RFC 7662 introspection on high-risk actions, cancels queued
     unstarted jobs on subject revocation while preserving already-persisted
     immutable snapshot audit trails and committed originals).
4. **Exact OpenBao `credential_ref` Version Mapping (`booeluo-core` + `booeluo-security`):**
   - Proposal: extend Core `connection` revision settings (OpenAPI v1.2) with an
     optional immutable `credential_version` integer (`>= 1`) alongside
     `credential_ref: "security:<name>"`, replacing Backend's temporary static
     `federation.openbao.pinned_versions` map.
5. **Separated Media Ingestion & Authorized Tag Writeback (`booeluo-core`):**
   - Core `f73a7716` owns its guarded direct-upload pipeline
     (`POST /post/create.json`) and rejects Backend scan attestations.
   - Proposal: keep Core as sole canonical upload gate; add two explicitly
     scoped Core service APIs (requiring dedicated service audience/scope,
     never bypassing Core ACLs or upload validation):
     - `GET /core/v1/posts/{id}/original` (streaming read-only verified original
       + `X-Content-SHA256` header for Backend AI workers), and
     - `POST /core/v1/posts/{id}/tags/additive` (idempotent additive tag
       writeback with `Idempotency-Key`, optimistic generation/tag guard, and
       human-suppression enforcement).
6. **Final Platform Mesh & Deployment Bundle Schema (`booeluo`):**
   - Proposal: pin Backend OCI role image digests, non-secret `booeluo.yaml`
     generation, tmpfs trust/secret directory layout, and explicit proxy
     (`BACKEND_TRANSPORT_MODE=explicit_proxy` + Kuma/Envoy loopback listener)
     qualification in `booeluo` after cross-user Rootless Podman mesh testing.

### Explicit Core Profile apply (initial stored-asset slice)

`POST /v1/assets/{id}/profile-apply` accepts a capability, expected asset revision and generation, and positive `core_resource_id` / `core_revision_id`. The BFF supplies its separate verified Core-audience human token in `X-Core-Delegation-Token` alongside the Backend-audience authorization. No raw token is accepted in JSON. The caller must own the Backend stored asset, have active transfer consent, and satisfy the configured delegation assurance (default aal2). The operator must have provisioned the native cumulative `core-conn-<connection-resource-id>` budget account. No account is automatically created or replenished.

Migration 0049 freezes the owner/key-scoped intent before grant redemption. A changed intent conflicts even if a receipt was committed but job admission failed. A verified receipt is not perpetual authorization: new admission rechecks Core's live use authority; workers recheck it and transfer/budget permits before every provider send. Profile, vector space/member, job, steps and events commit in one local transaction. Replaying accepted work returns the same job without new inference. An orphan receipt/intent is audit/recovery state, not executable work.

The initial UI/API scope is targeted vision, content rating, image embedding and semantic/affective/subject/enriched embedding on already linked Backend assets. Text representations require an existing semantic snapshot. Region/compare prerequisite selection, pinned repair, multi-asset application and search/rerank remain outside this slice. Native media support is described below; personal analysis defaults are a Core/Frontend preference, not a Backend admission shortcut. Standalone behavior is preserved; integrated provider reprocess/repair cannot silently use the old global registry. No inference is sent during admission.

### Core native media identity and execution

Core owns the original and its publication proof. The owner-scoped `GET /core/v1/posts/{post_id}/analysis-source` returns the exact published ingestion ID, post ID, SHA-256, MD5, MIME, byte count, media revision and verification time. Backend fetches it over the configured Core TLS client with a verified Core-audience library-read token for the same subject as the Backend session. The browser cannot supply the media descriptor.

Migration 0050 registers a distinct `core_native` source, immutable link to the Backend asset/revision and owner. One Backend installation is paired with one logical Core library. Repointing it to another library is not a migration: a changed ingestion/digest/owner fails closed. Repeated link requests converge on the same ID; another owner cannot claim it. No staging file, fictitious Booru upload, asset_storage record, transfer approval, or Job is created. The legacy upload plan still rejects the new source. The POST link is an explicit identity operation; GET verifies ownership and current source again without mutation, distinguishing a verified unlinked source from a hidden or conflicting source.

Native Profile Apply now additionally binds the exact media source to its redeemed job and Snapshot through Core's workload-authenticated `/core/v1/execution-media/{job_id}` contract. The original is read from Core's job-scoped original endpoint, reverified, and used by the existing Attributes and verification pipeline. The native readiness contract requires strict workload authorization. Migration 0051 preserves source digest provenance in analysis records. Native admission is restricted to Vision, Content Rating, and semantic/affective/subject/enriched embedding with their existing prerequisites; regions and compare are not enabled for native sources by this slice. Provider dispatch still requires live native media authorization, independent owner transfer approval and budget permits. Do not route native media through the old Moebooru upload reader. The owner-scoped link response can present the analysis snapshot and transfer approval independently of readiness. Snapshot display does not automatically write tags back to Core. CI verifies native admission and fenced analysis commits with fixtures; deployment-wide acceptance and real provider inference remain separate.

### Revision-scoped provider diagnostics

The Backend runtime status endpoint accepts exact active Core resource and revision IDs. It checks root view and recursive use with the same verified human Core token and trusted workload; no job or grant is created. Registry validity, runtime adapter/policy compatibility, destination policy, pinned credential version metadata, native budget presence/remaining capacity and the caller's own recent recorded inference outcome are separate fields. No secret bytes, private dependency metadata, other users' attempts or budget amounts are returned. Profile bindings use the same pure adapter materialization and price policy as execution; a standalone Model still needs a workflow role. Metadata availability does not verify the worker reader or upstream API key. Observations are limited to seven days and are not a guarantee for every model or connection binding. A separate explicit Connection-only probe opens only an operator-listed endpoint via the existing pinned DNS dialer, with no HTTP request, credential or image. It is globally rate-limited per API process; system-trust TLS success is not custom CA/mTLS or provider authentication success. Dynamic public HTTPS approval for a job is not permission to probe arbitrary destinations. No periodic inference is generated.

### Native stored-vector similarity

The dedicated `POST /v1/core/posts/{post_id}/similar` is a read-only owner-scoped path. It compiles the selected active Profile and semantic/affective/full-image (embedding) role into the same immutable vector identity used by Worker, with no credential resolution, job, inference, grant, budget mutation or candidate-set persistence. SQL requires native provenance, current revision/generation, current snapshot, exact receipt/Profile lineage, active vector and owner; imported or unpinned vectors do not qualify. Ranked candidates are revalidated in batches against Core's owner-visible media descriptors, including the origin. Only matching post IDs and distances are returned. Active Profile authorization is rechecked before returning. An explicit 128-candidate verification bound prevents unbounded cross-service calls: if fewer than the requested hits can be established within the prefix, the result is marked incomplete. No global native graph, Atlas, legacy retrieval, text-query provider call or rerank is enabled by this slice. Distances are cosine distances, not probabilities.

Native whole-image Profile Apply uses the existing verified native-original reader, attributes derivative, fenced embed_image commit and a native direct index check. The index requires the current whole derivative, producer receipt, exact profile/space and local source generation; it emits an explicit core_native_direct index scope, not a fabricated similarity generation. The owner-scoped similarity API accepts the embedding role and compares only full-image vectors with active non-synthetic whole-image derivatives matching the immutable preprocessing recipe. No semantic snapshot is needed for full-image similarity. Legacy graph and Atlas visibility are unchanged. No external inference is generated by retrieval.

### Native Ollama adapter

Core-bound connections with provider ollama and dialect ollama_native use the non-streaming native /api/chat and /api/embed wire contracts. Configure the base endpoint without an /api or /v1 suffix. Structured generation transfers only the existing verified derivative images as base64, maps JSON schema and bounded sampling options, requests think=false, validates completion and reuses strict model-output validators. Native embedding supports text batches, explicit dimensions and truncate=false; image/mixed embeddings and rerank remain rejected before sending. The distinct immutable wire identity prevents reuse of incompatible vector spaces. HTTPS requires the existing pinned bearer credential. The already supported Core http-json loopback configuration is now accepted by Backend snapshot validation only without credentials or TLS references and only for localhost/127.0.0.1/::1; deployment endpoint policy, job authority, independent transfer approval and cumulative budget attempts still apply. No new network bypass or automatic model discovery is added.

### Connection policy and credential diagnostics

The optional endpoint_policy field is intersected with the operator's deployment policy before job transport, during budget admission and during runtime diagnostics. public requires approved public HTTPS; private_approved requires an explicit pinned private rule. Omitting the field preserves deployment policy; it never bypasses SSRF or transfer checks. Credential API errors use bounded error.code envelopes: a writer policy denial is 403, missing metadata is 404, and unavailable or ambiguous writes remain 502. No OpenBao body or secret value is exposed, and missing integrated identity verification fails closed.
