# Booeluo Backend — Standalone Installation (Rootless Podman)

## Prerequisites
- Linux with Rootless Podman (`podman info --format '{{.Host.Security.Rootless}}'` -> `true`)
- `podman` >= 5.x, `systemd --user` (Quadlet), `make`, `python3`, `curl`
- Go `1.27.4` (or `1.27.5`) only if running host unit tests

## 1. Configure
```bash
mkdir -p -m 0700 "$HOME/.config/booeluo-backend" "$XDG_RUNTIME_DIR/booeluo-backend"
mkdir -p -m 0755 "$XDG_RUNTIME_DIR/booeluo-backend"/{db,nats,postgres,secrets,tls}
cp deploy/quadlet/backend.env.example "$HOME/.config/booeluo-backend/backend.env"
cp deploy/config/booeluo.integrated.example.yaml "$HOME/.config/booeluo-backend/booeluo.yaml"
cp deploy/nats/nats-server.conf "$XDG_RUNTIME_DIR/booeluo-backend/nats/nats-server.conf"
```

| Variable | Default | Notes |
| --- | --- | --- |
| `BACKEND_BUNDLED_POSTGRES` | `true` | `true` (managed PG18 + pgvector `0.8.7` at `/var/lib/postgresql`) or `false` (external PG) |
| `BACKEND_BUNDLED_NATS` | `true` | `true` (managed NATS `2.15.3` TLS `verify_and_map` + ACLs) or `false` (external NATS) |
| `BACKEND_API_PORT` | `18080` | Loopback `127.0.0.1` only; PG and NATS publish zero host ports |
| `BACKEND_TRANSPORT_MODE` | `native_tls` | `native_tls` or `explicit_proxy` |
| `BACKEND_CONFIG_FILE` | `$XDG_CONFIG_HOME/booeluo-backend/booeluo.yaml` | Role YAML; the example sets `api.tls.require_client_cert: true` (mTLS) |
| `BACKEND_RUNTIME_DIR` | `$XDG_RUNTIME_DIR/booeluo-backend` | Holds `db/`, `nats/`, `postgres/`, `secrets/`, `tls/` |

PostgreSQL supports both `sslmode=verify-full` + passwordless client-cert auth (CN mapped via `pg_ident.conf`) and TLS + SCRAM-SHA-256. Every runtime role (including `worker-vision`) supports optional `<module>.postgres` overrides.

## 2. TLS Certificates and NATS JetStream Key
Keep the parent runtime directory mode `0700` and mounted leaf directories `0755` so non-root container users (`999:999` for PostgreSQL, `65532:65532` for NATS and Go roles) can read their mounted files:
- `tls/ca.crt` — trusted Root CA bundle; also verifies API clients (`api.tls.client_ca_file`)
- `tls/api-server.crt` / `tls/api-server.key` — API server cert (EKU `serverAuth`; SAN: `127.0.0.1`, `localhost`, `backend.local`)
- `tls/workload.crt` / `tls/workload.key` — workload client cert (EKU `clientAuth`; `URI:spiffe://security.example.internal/workload/backend`), also presented by the API container health check
- `tls/db-ca.crt`, `tls/nats-ca.crt`, `tls/security-ca.crt`, `tls/openbao-ca.crt`, `tls/core-ca.crt` — CA of each peer named in `booeluo.yaml` (`nats-ca.crt` is a copy of `nats/ca.crt`)
- `nats/server.crt` / `nats/server.key` / `nats/ca.crt` — NATS JetStream TLS (`verify_and_map: true`; reload via `nats-server --signal reload=` or `SIGHUP`)
- `nats/provision.{crt,key}` and `nats/<role>.{crt,key}` — one NATS client identity per role, because the bundled ACLs grant JetStream admin only to `CN=nats_provision,O=booeluo-local`. Each container receives only its own pair. `bash deploy/nats-pki.sh init "$XDG_RUNTIME_DIR/booeluo-backend"` creates everything in `nats/` except `jetstream.key` and never overwrites; move the CA key it leaves in `nats/ca.key` (mode `0600`) offline before starting NATS, which mounts that directory
- `nats/jetstream.key` — persistent AES JetStream encryption key (loaded into `NATS_JETSTREAM_KEY` inside the NATS entrypoint; never rotate without migrating JetStream state)

Database passwords, one line each: `db/postgres_password` (administrator), `db/postgres_migrator_password` and `db/postgres_app_password`; `secrets/postgres_password` is a copy of the `app` one and is all the roles receive.

### Bundled PostgreSQL certificate
The bundled PostgreSQL refuses unencrypted network connections, and `provision`, `migrate`, `up` and `restart` stop with a message if its certificate is missing, expired or issued for another name. Create one (nothing existing is overwritten):
```bash
bash deploy/postgres-pki.sh init "$XDG_RUNTIME_DIR/booeluo-backend"
```
- `postgres/server.crt`, `postgres/server.key` — server certificate, SAN `DNS:booeluo-backend-postgres`. With another `BACKEND_INSTANCE`, append its host name `<instance>-postgres` to the command and set it as `postgres.host`.
- `tls/db-ca.crt` — CA the roles verify the server with (`sslmode: verify-full`).
- `postgres-ca/ca.key` — local CA key, never mounted into a container. Move it offline; only `renew` needs it.

To use step-ca or another PKI, skip `init` and supply the first three files yourself: `server.crt` with that SAN, EKU `serverAuth` and any intermediates appended, and `server.key` owned by you with mode `0640`. Roles still log in with their password (SCRAM-SHA-256).

**Renew** before expiry (825 days; the commands above warn 30 days ahead). Put `ca.key` back and run `renew`, or replace your own files, then reload without a restart:
```bash
bash deploy/postgres-pki.sh renew "$XDG_RUNTIME_DIR/booeluo-backend"
podman kill --signal HUP booeluo-backend-postgres
```

**Upgrade an installation without TLS**: run `init`, set `postgres.sslmode: verify-full` and `postgres.sslrootcert: /run/tls/db-ca.crt` in `booeluo.yaml`, then `render`, `install-quadlets` and `restart`. The data volume is kept and needs no migration.

### Worker prerequisites
`up` starts every role. A role whose prerequisites are missing exits with status 1, names the setting and is restarted by systemd; the other roles are unaffected.

| Role | Needs | Example default | Message when missing |
| --- | --- | --- | --- |
| `coordinator`, `outbox` | PostgreSQL, NATS, `migrate` done | works | `run migrate` / `run migrate -provision-nats` |
| `worker-embedding` | `worker.fixture_root` (may be empty); `worker.staging_root` if set | works: empty read-only fixture directory, shared staging volume | `worker.fixture_root: "<path>" does not exist` |
| `worker-ingestion` | `booru:`; `ingestion.worker.staging_root` (no built-in default) | staging volume mounted; add `booru:` | `booru.enabled must be true`; `ingestion.worker.staging_root is required` |
| `worker-metadata` | `booru:` | add `booru:` | `booru.enabled must be true` |
| `worker-attributes` | `booru:`; `attributes.artifact_root` for derivatives | artifact volume mounted; add `booru:` | `booru.enabled must be true` |
| `worker-vision` | an AI provider (`providers.config_file` or `providers.managed.enabled`); `providers.artifact_root` | add `providers:` | `AI is disabled, but this role only runs provider steps` |

AI is off by default (`providers` unset); run `migrate` again after adding it. An unreachable Booru or malware scanner does not stop a worker; readiness reports it as degraded.

## 3. Install & Start
```bash
# 1) Build all role images (Rootless Podman)
bash scripts/backend-lifecycle build

# 2) Render and install Quadlets (does not mutate DB)
OUT=$(mktemp -d)
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle render "$OUT"
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle install-quadlets "$OUT"

# 3) Start the bundled services, then provision & migrate once (separate from routine up)
systemctl --user start booeluo-backend-postgres.service booeluo-backend-nats.service
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle provision
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle migrate

# 4) Start units
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle up
```

## 4. Verify
```bash
curl --fail --cacert /path/to/ca.crt --cert /path/to/client.crt --key /path/to/client.key \
  https://127.0.0.1:18080/v1/capabilities
```
Without `--cert`/`--key`, or with a certificate of another CA, the TLS handshake must fail.
Expected: HTTP `200` JSON reporting `auth_mode`, `capabilities`, and peer readiness (`security_oidc`, `security_openbao`, `core`).

## 5. Connect to Peer Services
Configure under `federation:` in `booeluo.yaml`:

| Peer | Setting(s) | Example |
| --- | --- | --- |
| Security (OIDC) | `federation.oidc.{issuer,jwks_url,audience}` | issuer `https://localhost:18443/realms/booeluo`, JWKS on `https://security-keycloak:8443`, `backend-api` |
| Security (Delegation) | `federation.delegation.{token_url,client_id,required_spiffe_san}` | `core-backend-execution`, `spiffe://security.example.internal/workload/backend` |
| OpenBao (KVv2) | `federation.openbao.{address,kv_mount,kv_prefix,cert_role}` | `https://127.0.0.1:18200`, `kv`, `providers`, `backend-provider-reader` |
| Core (v1.2) | `federation.core.base_url` | `https://127.0.0.1:18444` |

## 6. Lifecycle
```bash
bash scripts/backend-lifecycle status    # Per-unit state + /v1/capabilities
bash scripts/backend-lifecycle restart   # Restart without deleting data
bash scripts/backend-lifecycle down      # Stop units; preserves volumes and external DB/NATS
```

## More Details
- Full installation & Compose reference: [docs/installation.md](installation.md)
- Configuration reference: [docs/configuration.md](configuration.md)
- Operations, backup & recovery: [docs/operations.md](operations.md)
- Security & rate limits: [docs/security.md](security.md)
- Four-service integration contracts: [docs/four-service-integration.md](four-service-integration.md)
