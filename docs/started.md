# Booeluo Backend — Standalone Installation (Rootless Podman)

## Prerequisites
- Linux with Rootless Podman (`podman info --format '{{.Host.Security.Rootless}}'` -> `true`)
- `podman` >= 5.x, `systemd --user` (Quadlet), `make`, `python3`, `curl`
- Go `1.27.4` (or `1.27.5`) only if running host unit tests

## 1. Configure
```bash
mkdir -p -m 0700 "$HOME/.config/booeluo-backend" "$XDG_RUNTIME_DIR/booeluo-backend"
mkdir -p -m 0755 "$XDG_RUNTIME_DIR/booeluo-backend"/{db,nats,secrets,tls}
cp deploy/quadlet/backend.env.example "$HOME/.config/booeluo-backend/backend.env"
cp deploy/config/booeluo.integrated.example.yaml "$HOME/.config/booeluo-backend/booeluo.yaml"
cp deploy/nats/nats-server.conf "$XDG_RUNTIME_DIR/booeluo-backend/nats/nats-server.conf"
```

| Variable | Default | Notes |
| --- | --- | --- |
| `BACKEND_BUNDLED_POSTGRES` | `true` | `true` (managed PG18 + pgvector `0.8.7` at `/var/lib/postgresql`) or `false` (external PG) |
| `BACKEND_BUNDLED_NATS` | `true` | `true` (managed NATS `2.15.3` TLS `verify_and_map` + ACLs) or `false` (external NATS) |
| `BACKEND_API_PORT` | `18080` (or `18445`) | Loopback `127.0.0.1` only; PG and NATS publish zero host ports |
| `BACKEND_TRANSPORT_MODE` | `native_tls` | `native_tls` or `explicit_proxy` |
| `BACKEND_CONFIG_FILE` | `$XDG_CONFIG_HOME/booeluo-backend/booeluo.yaml` | Role YAML (`api.tls.require_client_cert: true` for mTLS) |
| `BACKEND_RUNTIME_DIR` | `$XDG_RUNTIME_DIR/booeluo-backend` | Holds `db/`, `nats/`, `secrets/`, `tls/` |

PostgreSQL supports both `sslmode=verify-full` + passwordless client-cert auth (CN mapped via `pg_ident.conf`) and TLS + SCRAM-SHA-256. Every runtime role (including `worker-vision`) supports optional `<module>.postgres` overrides.

## 2. TLS Certificates and NATS JetStream Key
Keep the parent runtime directory mode `0700` and mounted leaf directories `0755` so non-root container users (`999:999` for PostgreSQL, `65532:65532` for NATS and Go roles) can read their mounted files:
- `tls/ca.crt` — trusted Root CA bundle
- `tls/server.crt` / `tls/server.key` — API mTLS server cert (SAN: `127.0.0.1`, `localhost`, `backend.local`)
- `tls/client.crt` / `tls/client.key` — workload mTLS client cert (`URI:spiffe://security.example.internal/workload/backend`)
- `nats/server.crt` / `nats/server.key` / `nats/ca.crt` — NATS JetStream TLS (`verify_and_map: true`; reload via `nats-server --signal reload=` or `SIGHUP`)
- `nats/jetstream.key` — persistent AES JetStream encryption key (loaded into `NATS_JETSTREAM_KEY` inside the NATS entrypoint; never rotate without migrating JetStream state)

## 3. Install & Start
```bash
# 1) Build all role images (Rootless Podman)
bash scripts/backend-lifecycle build

# 2) Render and install Quadlets (does not mutate DB)
OUT=$(mktemp -d)
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle render "$OUT"
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle install-quadlets "$OUT"

# 3) Explicit one-time provision & migrate (separate from routine up)
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle provision
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle migrate

# 4) Start units
BACKEND_CONFIG="$HOME/.config/booeluo-backend/backend.env" bash scripts/backend-lifecycle up
```

## 4. Verify
```bash
curl --fail --cacert /path/to/ca.crt --cert /path/to/client.crt --key /path/to/client.key \
  https://127.0.0.1:18445/v1/capabilities
```
Expected: HTTP `200` JSON reporting `auth_mode`, `capabilities`, and peer readiness (`security_oidc`, `security_openbao`, `core`).

## 5. Connect to Peer Services
Configure under `federation:` in `booeluo.yaml`:

| Peer | Setting(s) | Example |
| --- | --- | --- |
| Security (OIDC) | `federation.oidc.{issuer,jwks_url,audience}` | `https://127.0.0.1:18443/realms/booeluo`, `backend-api` |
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
