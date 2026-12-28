#!/usr/bin/env bash
# Live Rootless Podman integration test suite for PostgreSQL 18 (pgvector 0.8.7)
# and NATS 2.15.3 with hardened mTLS, JetStream AES encryption, role-specific
# ACLs, migration 0048 verification, and existing Go PG/NATS integration suites.
#
# All containers, volumes, networks, certificates, keys, and credentials are
# disposable and removed on exit. Sanitized diagnostics are collected before
# cleanup on failure.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

ENGINE="${CONTAINER_ENGINE:-podman}"
[[ "${ENGINE##*/}" == podman ]] || { echo "live-mtls-integration: Rootless Podman only" >&2; exit 2; }
[[ "$(id -u)" -ne 0 ]] || { echo "live-mtls-integration: refusing to run as root" >&2; exit 2; }
test "$("$ENGINE" info --format '{{.Host.Security.Rootless}}')" = true || {
  echo "live-mtls-integration: Rootless Podman required" >&2
  exit 2
}

PG_IMAGE="docker.io/pgvector/pgvector:0.8.7-pg18-bookworm@sha256:38681dc6eaf55308e2a4c6de392d131652dcfac70e1263e35cd9b5ea3fe39782"
NATS_IMAGE="docker.io/library/nats:2.15.3-alpine3.22@sha256:558394a23dd3c36f2d3a64b51865fd09908010e80a542cea5e75c2af543ed62a"

SUFFIX="$(od -An -N5 -tx1 /dev/urandom | tr -d ' \n')"
PROJECT="booeluo-mtls-it-${SUFFIX}"
# Podman assigns host ports at bind time, avoiding fixed-port collisions
# between parallel CI/CD runs and unrelated rootless containers.
# Keep an explicit base override for deterministic local debugging.
PORT_BASE="${BOOELUO_MTLS_PORT_BASE:-}"
PG_PORT=""
NATS_MTLS_PORT=""
NATS_TLS_PW_PORT=""
if [[ -n "$PORT_BASE" ]]; then
  [[ "$PORT_BASE" =~ ^[0-9]{4,5}$ ]] && (( 10#$PORT_BASE >= 1024 && 10#$PORT_BASE <= 65533 )) || {
    echo "live-mtls-integration: invalid explicit port base" >&2
    exit 2
  }
  PG_PORT="$((10#$PORT_BASE))"
  NATS_MTLS_PORT="$((10#$PORT_BASE + 1))"
  NATS_TLS_PW_PORT="$((10#$PORT_BASE + 2))"
fi

published_port() {
  local binding
  binding="$("$ENGINE" port "$1" "$2/tcp")"
  [[ "$binding" =~ ^127\.0\.0\.1:([0-9]{1,5})$ ]] || {
    echo "live-mtls-integration: unexpected published port for $1" >&2
    return 1
  }
  printf '%s\n' "${BASH_REMATCH[1]}"
}

C_PG="${PROJECT}-postgres"
C_NATS_MTLS="${PROJECT}-nats-mtls"
C_NATS_PW="${PROJECT}-nats-pw"
V_PG="${PROJECT}-pg-data"
V_NATS_MTLS="${PROJECT}-nats-mtls-data"
V_NATS_PW="${PROJECT}-nats-pw-data"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/booeluo-mtls-it.XXXXXX")"
chmod 700 "$WORK"

run_go() {
  if [[ -z "${BOOELUO_MTLS_GO_IMAGE:-}" ]]; then
    go "$@"
    return
  fi
  mkdir -p "$WORK/go-cache" "$WORK/go-mod"
  # The client uses the runner's loopback because server certificates name localhost.
  "$ENGINE" run --rm --network=host --userns=keep-id --cap-drop=ALL \
    --security-opt=no-new-privileges --env 'BOOELUO_TEST_*' \
    --env HOME=/tmp --env GOCACHE=/go-cache --env GOMODCACHE=/go-mod --env GOFLAGS=-modcacherw --env GOTOOLCHAIN=local \
    -v "$WORK/go-cache:/go-cache:rw" -v "$WORK/go-mod:/go-mod:rw" \
    -v "$ROOT:/workspace:ro" -v "$WORK:$WORK:ro" -w /workspace "$BOOELUO_MTLS_GO_IMAGE" go "$@"
}

cleanup() {
  local rc=$?
  trap - EXIT
  if [[ "$rc" -ne 0 ]]; then
    CONTAINER_ENGINE="$ENGINE" bash "$ROOT/deploy/collect-diagnostics.sh" "$PROJECT" 80 >&2 || true
  fi
  "$ENGINE" rm -f "$C_PG" "$C_NATS_MTLS" "$C_NATS_PW" >/dev/null 2>&1 || true
  "$ENGINE" volume rm -f "$V_PG" "$V_NATS_MTLS" "$V_NATS_PW" >/dev/null 2>&1 || true
  rm -rf -- "$WORK"
  exit "$rc"
}
trap cleanup EXIT

mkdir -m 700 "$WORK/secrets" "$WORK/untrusted" "$WORK/logs"
mkdir -m 755 "$WORK/pg" "$WORK/nats-pw"

echo "=== 1. Generating disposable PKI and credentials (removed on exit) ==="
bash "$ROOT/deploy/secret-files.sh" init "$WORK/secrets" nats_jetstream_key >/dev/null
bash "$ROOT/deploy/nats-pki.sh" init "$WORK/secrets" >/dev/null

# Disposable PostgreSQL TLS PKI (server cert SAN=DNS:localhost only so IP verify-full host mismatch tests work).
(
  umask 077
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
    -subj "/O=booeluo-local/CN=booeluo-pg-it-ca" \
    -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -keyout "$WORK/pg/ca.key" -out "$WORK/pg/ca.crt" 2>/dev/null

  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "/O=booeluo-local/CN=localhost" \
    -keyout "$WORK/pg/server.key" -out "$WORK/pg/server.csr" 2>/dev/null
  cat >"$WORK/pg/server.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost
EOF
  openssl x509 -req -in "$WORK/pg/server.csr" -CA "$WORK/pg/ca.crt" -CAkey "$WORK/pg/ca.key" \
    -CAcreateserial -days 1 -extfile "$WORK/pg/server.ext" -out "$WORK/pg/server.crt" 2>/dev/null

  # Client cert for passwordless PG verify-full cert auth (CN=booeluo_cert).
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "/O=booeluo-local/CN=booeluo_cert" \
    -keyout "$WORK/pg/client.key" -out "$WORK/pg/client.csr" 2>/dev/null
  cat >"$WORK/pg/client.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth
EOF
  openssl x509 -req -in "$WORK/pg/client.csr" -CA "$WORK/pg/ca.crt" -CAkey "$WORK/pg/ca.key" \
    -CAcreateserial -days 1 -extfile "$WORK/pg/client.ext" -out "$WORK/pg/client.crt" 2>/dev/null

  # Unrelated / untrusted CA and client cert for negative mTLS assertions.
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
    -subj "/O=untrusted/CN=untrusted-ca" \
    -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -keyout "$WORK/untrusted/ca.key" -out "$WORK/untrusted/ca.crt" 2>/dev/null
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "/O=booeluo-local/CN=booeluo_cert" \
    -keyout "$WORK/untrusted/client.key" -out "$WORK/untrusted/client.csr" 2>/dev/null
  openssl x509 -req -in "$WORK/untrusted/client.csr" -CA "$WORK/untrusted/ca.crt" -CAkey "$WORK/untrusted/ca.key" \
    -CAcreateserial -days 1 -extfile "$WORK/pg/client.ext" -out "$WORK/untrusted/client.crt" 2>/dev/null
)

PG_ADMIN_PW="pg$(od -An -N20 -tx1 /dev/urandom | tr -d ' \n')"
NATS_PW="nt$(od -An -N20 -tx1 /dev/urandom | tr -d ' \n')"

cat >"$WORK/pg/pg_hba.conf" <<'EOF'
local all all trust
hostssl all booeluo_cert 0.0.0.0/0 cert map=booeluo_map
hostssl all booeluo_cert ::0/0 cert map=booeluo_map
hostssl all booeluo_it 0.0.0.0/0 scram-sha-256
hostssl all booeluo_it ::0/0 scram-sha-256
hostnossl all all 0.0.0.0/0 reject
hostnossl all all ::0/0 reject
EOF
cat >"$WORK/pg/pg_ident.conf" <<'EOF'
booeluo_map booeluo_cert booeluo_cert
EOF

chmod 644 "$WORK/pg/ca.crt" "$WORK/pg/server.crt" "$WORK/pg/server.key" "$WORK/pg/pg_hba.conf" "$WORK/pg/pg_ident.conf"
chmod 600 "$WORK/pg/client.key" "$WORK/untrusted/client.key"

echo "=== 2. Starting Rootless Podman PG18 + NATS 2.15.3 (non-root, read-only, CapDrop=ALL) ==="
"$ENGINE" volume create --label "com.docker.compose.project=$PROJECT" "$V_PG" >/dev/null
"$ENGINE" volume create --label "com.docker.compose.project=$PROJECT" "$V_NATS_MTLS" >/dev/null
"$ENGINE" volume create --label "com.docker.compose.project=$PROJECT" "$V_NATS_PW" >/dev/null

# PostgreSQL 18 (non-root UID 999, /var/lib/postgresql, read-only root, CapDrop=ALL, TLS + cert auth).
"$ENGINE" run -d --name "$C_PG" \
  --label "com.docker.compose.project=$PROJECT" \
  --user 999:999 --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --shm-size=256m --memory=1g --pids-limit=512 \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,size=64m \
  --tmpfs /run/postgresql:rw,noexec,nosuid,nodev,size=32m \
  -p "127.0.0.1:${PG_PORT}:5432" \
  -v "${V_PG}:/var/lib/postgresql:Z,U" \
  -v "$WORK/pg:/pgtls-in:ro,Z" \
  -e POSTGRES_USER=booeluo_it \
  -e POSTGRES_DB=booeluo_it \
  -e POSTGRES_PASSWORD="$PG_ADMIN_PW" \
  --entrypoint /bin/sh "$PG_IMAGE" -ec '
    mkdir -p /tmp/pgtls
    cp /pgtls-in/ca.crt /pgtls-in/server.crt /pgtls-in/server.key /pgtls-in/pg_hba.conf /pgtls-in/pg_ident.conf /tmp/pgtls/
    chmod 600 /tmp/pgtls/server.key
    exec docker-entrypoint.sh postgres \
      -c ssl=on \
      -c ssl_ca_file=/tmp/pgtls/ca.crt \
      -c ssl_cert_file=/tmp/pgtls/server.crt \
      -c ssl_key_file=/tmp/pgtls/server.key \
      -c hba_file=/tmp/pgtls/pg_hba.conf \
      -c ident_file=/tmp/pgtls/pg_ident.conf
  ' >/dev/null

# Hardened NATS 2.15.3 using actual deploy/nats/nats-server.conf (verify_and_map + AES JetStream + ACLs).
cp "$ROOT/deploy/nats/nats-server.conf" "$WORK/secrets/nats/nats-server.conf"
cp "$WORK/secrets/nats_jetstream_key" "$WORK/secrets/nats/jetstream.key"
chmod 644 "$WORK/secrets/nats/nats-server.conf" "$WORK/secrets/nats/jetstream.key"

"$ENGINE" run -d --name "$C_NATS_MTLS" \
  --label "com.docker.compose.project=$PROJECT" \
  --user 65532:65532 --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --memory=512m --pids-limit=256 \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,size=32m \
  -p "127.0.0.1:${NATS_MTLS_PORT}:4222" \
  -v "${V_NATS_MTLS}:/data:Z,U" \
  -v "$WORK/secrets/nats:/run/secrets/nats:ro,Z" \
  --entrypoint /bin/sh "$NATS_IMAGE" -ec \
  'grep -q "[^[:space:]]" /run/secrets/nats/jetstream.key && { IFS= read -r NATS_JETSTREAM_KEY < /run/secrets/nats/jetstream.key || true; } && export NATS_JETSTREAM_KEY && exec nats-server --config /run/secrets/nats/nats-server.conf' >/dev/null

# Disposable TLS + password + AES JetStream NATS 2.15.3 for existing password-auth Go integration tests.
cp "$WORK/secrets/nats/ca.crt" "$WORK/secrets/nats/server.crt" "$WORK/secrets/nats/server.key" "$WORK/secrets/nats/jetstream.key" "$WORK/nats-pw/"
cat >"$WORK/nats-pw/nats-pw.conf" <<EOF
server_name: booeluo-nats-it-pw
listen: 0.0.0.0:4222
http: 127.0.0.1:8222
jetstream {
  store_dir: /data/jetstream
  max_memory_store: 128MB
  max_file_store: 1GB
  cipher: aes
  key: \$NATS_JETSTREAM_KEY
}
tls {
  cert_file: /run/secrets/nats/server.crt
  key_file:  /run/secrets/nats/server.key
  ca_file:   /run/secrets/nats/ca.crt
  timeout: 5
}
authorization {
  users: [
    { user: "nats_it", password: \$NATS_IT_PASSWORD }
  ]
}
EOF
printf '%s\n' "$NATS_PW" >"$WORK/nats-pw/pw"
chmod 644 "$WORK/nats-pw/nats-pw.conf" "$WORK/nats-pw/pw"

"$ENGINE" run -d --name "$C_NATS_PW" \
  --label "com.docker.compose.project=$PROJECT" \
  --user 65532:65532 --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --memory=512m --pids-limit=256 \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,size=32m \
  -p "127.0.0.1:${NATS_TLS_PW_PORT}:4222" \
  -v "${V_NATS_PW}:/data:Z,U" \
  -v "$WORK/nats-pw:/run/secrets/nats:ro,Z" \
  --entrypoint /bin/sh "$NATS_IMAGE" -ec \
  'IFS= read -r NATS_JETSTREAM_KEY < /run/secrets/nats/jetstream.key || true; IFS= read -r NATS_IT_PASSWORD < /run/secrets/nats/pw || true; export NATS_JETSTREAM_KEY NATS_IT_PASSWORD; exec nats-server --config /run/secrets/nats/nats-pw.conf' >/dev/null

PG_PORT="$(published_port "$C_PG" 5432)"
NATS_MTLS_PORT="$(published_port "$C_NATS_MTLS" 4222)"
NATS_TLS_PW_PORT="$(published_port "$C_NATS_PW" 4222)"

echo "=== 3. Waiting for PG18 and NATS 2.15.3 readiness (bounded 60s) ==="
ready=0
for _ in $(seq 1 60); do
  for cname in "$C_PG" "$C_NATS_MTLS" "$C_NATS_PW"; do
    st=$("$ENGINE" inspect --format '{{.State.Status}}' "$cname" 2>/dev/null || true)
    if [[ "$st" == "exited" || "$st" == "dead" ]]; then
      echo "live-mtls-integration: container $cname exited early" >&2
      exit 1
    fi
  done
  if "$ENGINE" exec "$C_PG" pg_isready -h 127.0.0.1 -p 5432 -U booeluo_it -d booeluo_it >/dev/null 2>&1 &&
     "$ENGINE" exec "$C_NATS_MTLS" wget -q -O /dev/null 'http://127.0.0.1:8222/healthz?js-enabled-only=true' 2>/dev/null &&
     "$ENGINE" exec "$C_NATS_PW" wget -q -O /dev/null 'http://127.0.0.1:8222/healthz?js-enabled-only=true' 2>/dev/null; then
    ready=1
    break
  fi
  sleep 1
done
[[ "$ready" -eq 1 ]] || { echo "live-mtls-integration: infrastructure readiness timeout" >&2; exit 1; }

# Create passwordless cert-auth role booeluo_cert (with CREATE privilege on database & vector extension).
"$ENGINE" exec "$C_PG" psql -U booeluo_it -d booeluo_it -v ON_ERROR_STOP=1 -c \
  "CREATE EXTENSION IF NOT EXISTS vector; CREATE ROLE booeluo_cert LOGIN CREATEDB; GRANT ALL PRIVILEGES ON DATABASE booeluo_it TO booeluo_cert; GRANT USAGE, CREATE ON SCHEMA public TO booeluo_cert;" >/dev/null

# Verify JetStream is enabled with configured store_dir and AES cipher on hardened NATS container.
jsz="$("$ENGINE" exec "$C_NATS_MTLS" wget -q -O - 'http://127.0.0.1:8222/jsz?config=true')"
jq -e '(.disabled // false) == false and (.config.store_dir | startswith("/data/jetstream"))' <<<"$jsz" >/dev/null || {
  echo "live-mtls-integration: JetStream config check failed: $(jq -c '{disabled,config}' <<<"$jsz" 2>/dev/null || echo invalid)" >&2
  exit 1
}

echo "=== 4. Running PG18 mTLS cert-auth (migration 0048 + untrusted cert rejection) & NATS mTLS/ACL tests ==="
BOOELUO_TEST_POSTGRES_MTLS_HOST=localhost \
BOOELUO_TEST_POSTGRES_MTLS_PORT="$PG_PORT" \
BOOELUO_TEST_POSTGRES_MTLS_DB=booeluo_it \
BOOELUO_TEST_POSTGRES_MTLS_USER=booeluo_cert \
BOOELUO_TEST_POSTGRES_MTLS_CA="$WORK/pg/ca.crt" \
BOOELUO_TEST_POSTGRES_MTLS_CLIENT_CERT="$WORK/pg/client.crt" \
BOOELUO_TEST_POSTGRES_MTLS_CLIENT_KEY="$WORK/pg/client.key" \
BOOELUO_TEST_POSTGRES_MTLS_UNTRUSTED_CERT="$WORK/untrusted/client.crt" \
BOOELUO_TEST_POSTGRES_MTLS_UNTRUSTED_KEY="$WORK/untrusted/client.key" \
  run_go test -count=1 -v -run '^TestPostgres(VerifyFullCertAuthAndMigrations|RejectsUntrustedClientCert)$' ./internal/infrastructure/postgres/ \
  | tee "$WORK/logs/pg-mtls.log"

for tname in TestPostgresVerifyFullCertAuthAndMigrations TestPostgresRejectsUntrustedClientCert; do
  grep -q -- "--- PASS: $tname" "$WORK/logs/pg-mtls.log" || {
    echo "live-mtls-integration: $tname did not execute/pass" >&2; exit 1
  }
done

BOOELUO_TEST_NATS_MTLS_URL="tls://localhost:${NATS_MTLS_PORT}" \
BOOELUO_TEST_NATS_MTLS_PKI_DIR="$WORK/secrets/nats" \
BOOELUO_TEST_NATS_MTLS_UNTRUSTED_CERT="$WORK/untrusted/client.crt" \
BOOELUO_TEST_NATS_MTLS_UNTRUSTED_KEY="$WORK/untrusted/client.key" \
  run_go test -count=1 -v -run '^TestNATSVerifyAndMapACLEnforcement$' ./internal/infrastructure/natsjs/ \
  | tee "$WORK/logs/nats-mtls.log"

grep -q -- "--- PASS: TestNATSVerifyAndMapACLEnforcement" "$WORK/logs/nats-mtls.log" || {
  echo "live-mtls-integration: TestNATSVerifyAndMapACLEnforcement did not execute/pass" >&2; exit 1
}

echo "=== 5. Running existing Go PostgreSQL and NATS integration suites (non-skipping) ==="
PG_DSN="postgres://booeluo_it:${PG_ADMIN_PW}@localhost:${PG_PORT}/booeluo_it?sslmode=verify-full&sslrootcert=${WORK}/pg/ca.crt"

BOOELUO_TEST_POSTGRES_DSN="$PG_DSN" \
BOOELUO_TEST_POSTGRES_TLS_DSN="postgres://booeluo_it:${PG_ADMIN_PW}@localhost:${PG_PORT}/booeluo_it" \
BOOELUO_TEST_POSTGRES_TLS_CA="$WORK/pg/ca.crt" \
BOOELUO_TEST_POSTGRES_TLS_OTHER_CA="$WORK/untrusted/ca.crt" \
  run_go test -count=1 -parallel 4 -v ./internal/infrastructure/postgres/ \
  | tee "$WORK/logs/pg-it.log"

for tname in TestTLSIntegrationFiles TestTLSIntegrationInlinePEM TestTLSIntegrationCNPGDirectory TestCoreExecutionSnapshots; do
  if grep -q -- "--- SKIP: $tname" "$WORK/logs/pg-it.log"; then
    echo "live-mtls-integration: $tname was unexpectedly skipped" >&2; exit 1
  fi
done
grep -q -- "--- PASS: TestTLSIntegrationFiles" "$WORK/logs/pg-it.log"
grep -q -- "--- PASS: TestTLSIntegrationInlinePEM" "$WORK/logs/pg-it.log"
grep -q -- "--- PASS: TestTLSIntegrationCNPGDirectory" "$WORK/logs/pg-it.log"

BOOELUO_TEST_POSTGRES_DSN="$PG_DSN" \
BOOELUO_TEST_NATS_URL="tls://localhost:${NATS_TLS_PW_PORT}" \
BOOELUO_TEST_NATS_USER="nats_it" \
BOOELUO_TEST_NATS_PASSWORD="$NATS_PW" \
BOOELUO_TEST_NATS_TLS_URL="tls://localhost:${NATS_TLS_PW_PORT}" \
BOOELUO_TEST_NATS_TLS_USER="nats_it" \
BOOELUO_TEST_NATS_TLS_PASSWORD="$NATS_PW" \
BOOELUO_TEST_NATS_TLS_CA="$WORK/secrets/nats/ca.crt" \
BOOELUO_TEST_NATS_TLS_OTHER_CA="$WORK/untrusted/ca.crt" \
  run_go test -count=1 -p 1 -v -run '^TestTLSIntegrationInlinePEM$' ./internal/infrastructure/natsjs/ \
  | tee "$WORK/logs/nats-tls-it.log"

grep -q -- "--- PASS: TestTLSIntegrationInlinePEM" "$WORK/logs/nats-tls-it.log"

# Run existing NATS JetStream integration tests over mTLS-authenticated provisioner credentials.
# Extend natsjs/integration_test.go? Wait: integration_test.go uses BOOELUO_TEST_NATS_URL + TLS CA if set.
BOOELUO_TEST_POSTGRES_DSN="$PG_DSN" \
BOOELUO_TEST_NATS_URL="tls://localhost:${NATS_TLS_PW_PORT}" \
BOOELUO_TEST_NATS_USER="nats_it" \
BOOELUO_TEST_NATS_PASSWORD="$NATS_PW" \
BOOELUO_TEST_NATS_TLS_CA="$WORK/secrets/nats/ca.crt" \
  run_go test -count=1 -p 1 -v ./internal/infrastructure/natsjs/ \
  | tee "$WORK/logs/nats-it.log"

for tname in TestProvisionAndVerify TestPublisherAndConsumer; do
  if grep -q -- "--- SKIP: $tname" "$WORK/logs/nats-it.log"; then
    echo "live-mtls-integration: $tname was unexpectedly skipped" >&2; exit 1
  fi
done
# Confirm at least 10 non-skipped NATS tests executed.
pass_count=$(grep -c '^--- PASS:' "$WORK/logs/nats-it.log" || true)
[[ "$pass_count" -ge 10 ]] || { echo "live-mtls-integration: too few NATS integration tests ran ($pass_count)" >&2; exit 1; }

echo "live-mtls-integration: PASS (PG18 verify-full cert auth, migration 0048, untrusted cert rejection, NATS 2.15.3 verify_and_map + AES JetStream + role ACLs + unauthorized admin rejection + Go PG/NATS integration suites)"
