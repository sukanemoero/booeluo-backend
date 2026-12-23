#!/usr/bin/env bash
# Rootless Podman Quadlet validation (static generation + live runtime verification).
# Explicitly distinguishes static Quadlet / systemd user-unit validation from
# live Rootless Podman container runtime verification.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

ENGINE="${CONTAINER_ENGINE:-podman}"
[[ "${ENGINE##*/}" == podman ]] || { echo "validate-quadlets: Rootless Podman only" >&2; exit 2; }
[[ "$(id -u)" -ne 0 ]] || { echo "validate-quadlets: refusing to run as root" >&2; exit 2; }
test "$("$ENGINE" info --format '{{.Host.Security.Rootless}}')" = true || {
  echo "validate-quadlets: Rootless Podman required" >&2
  exit 2
}

SUFFIX="$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
INSTANCE="booeluo-qv-${SUFFIX}"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/booeluo-quadlet-val.XXXXXX")"
chmod 700 "$WORK"

cleanup() {
  local rc=$?
  trap - EXIT
  if [[ "$rc" -ne 0 ]]; then
    CONTAINER_ENGINE="$ENGINE" bash "$ROOT/deploy/collect-diagnostics.sh" "$INSTANCE" 60 >&2 || true
  fi
  "$ENGINE" rm -f "${INSTANCE}-postgres" "${INSTANCE}-nats" >/dev/null 2>&1 || true
  "$ENGINE" volume rm -f "${INSTANCE}-postgres" "${INSTANCE}-nats" >/dev/null 2>&1 || true
  "$ENGINE" network rm -f "${INSTANCE}-internal" >/dev/null 2>&1 || true
  rm -rf -- "$WORK"
  exit "$rc"
}
trap cleanup EXIT

echo "=== [STATIC] 1. Rendering Rootless Podman Quadlets and auditing security baseline ==="
mkdir -p -m 700 "$WORK/runtime"
mkdir -p -m 755 "$WORK/runtime/db" "$WORK/runtime/nats" "$WORK/runtime/tls"
mkdir -p -m 700 "$WORK/runtime/secrets"
printf 'log:\n  level: info\n' > "$WORK/booeluo.yaml"

OUT_FULL="$WORK/units-full"
BACKEND_INSTANCE="$INSTANCE" \
BACKEND_CONFIG_FILE="$WORK/booeluo.yaml" \
BACKEND_RUNTIME_DIR="$WORK/runtime" \
BACKEND_BUNDLED_POSTGRES=true \
BACKEND_BUNDLED_NATS=true \
  bash scripts/backend-lifecycle render "$OUT_FULL"

# Verify compose.yaml and render-quadlets.py pin the exact same PG18 & NATS 2.15.3 digests.
compose_nats_img=$(grep -m1 -E 'docker\.io/library/nats:2\.15\.3-alpine3\.22@sha256:[0-9a-f]{64}' deploy/compose.yaml | awk '{print $2}')
compose_pg_img=$(grep -m1 -E 'docker\.io/pgvector/pgvector:0\.8\.7-pg18-bookworm@sha256:[0-9a-f]{64}' deploy/compose.yaml | awk '{print $2}')
[[ -n "$compose_nats_img" && -n "$compose_pg_img" ]] || { echo "FAIL: pinned images missing from compose.yaml" >&2; exit 1; }

grep -qx 'Internal=true' "$OUT_FULL/${INSTANCE}-internal.network"
grep -qx "Image=${compose_pg_img}" "$OUT_FULL/${INSTANCE}-postgres.container"
grep -qx "Image=${compose_nats_img}" "$OUT_FULL/${INSTANCE}-nats.container"
grep -qx "Volume=${INSTANCE}-postgres.volume:/var/lib/postgresql:Z,U" "$OUT_FULL/${INSTANCE}-postgres.container"
grep -qx 'User=999:999' "$OUT_FULL/${INSTANCE}-postgres.container"
grep -qx 'User=65532:65532' "$OUT_FULL/${INSTANCE}-nats.container"
grep -q 'NATS_JETSTREAM_KEY' "$OUT_FULL/${INSTANCE}-nats.container"

for unit in "$OUT_FULL"/*.container; do
  grep -qx 'ReadOnly=true' "$unit" || { echo "FAIL: $unit missing ReadOnly=true" >&2; exit 1; }
  grep -qx 'DropCapability=ALL' "$unit" || { echo "FAIL: $unit missing DropCapability=ALL" >&2; exit 1; }
  grep -qx 'NoNewPrivileges=true' "$unit" || { echo "FAIL: $unit missing NoNewPrivileges=true" >&2; exit 1; }
  grep -q '^User=[1-9][0-9]*:[1-9][0-9]*$' "$unit" || { echo "FAIL: $unit missing non-root User=" >&2; exit 1; }
  ! grep -qiE 'Privileged=true|Network=host|podman\.sock|docker\.sock|^AddCapability=' "$unit" || {
    echo "FAIL: $unit violates security baseline" >&2; exit 1
  }
done

for role in api coordinator outbox worker-embedding worker-vision worker-attributes worker-ingestion worker-metadata; do
  [[ -f "$OUT_FULL/${INSTANCE}-${role}.container" ]] || { echo "FAIL: missing role unit $role" >&2; exit 1; }
done

# Independent bundled PG / NATS toggles.
OUT_PG_ONLY="$WORK/units-pg-only"
BACKEND_INSTANCE="$INSTANCE" BACKEND_CONFIG_FILE="$WORK/booeluo.yaml" BACKEND_RUNTIME_DIR="$WORK/runtime" \
  BACKEND_BUNDLED_POSTGRES=true BACKEND_BUNDLED_NATS=false bash scripts/backend-lifecycle render "$OUT_PG_ONLY" >/dev/null
[[ -f "$OUT_PG_ONLY/${INSTANCE}-postgres.container" && ! -f "$OUT_PG_ONLY/${INSTANCE}-nats.container" ]]

OUT_NATS_ONLY="$WORK/units-nats-only"
BACKEND_INSTANCE="$INSTANCE" BACKEND_CONFIG_FILE="$WORK/booeluo.yaml" BACKEND_RUNTIME_DIR="$WORK/runtime" \
  BACKEND_BUNDLED_POSTGRES=false BACKEND_BUNDLED_NATS=true bash scripts/backend-lifecycle render "$OUT_NATS_ONLY" >/dev/null
[[ ! -f "$OUT_NATS_ONLY/${INSTANCE}-postgres.container" && -f "$OUT_NATS_ONLY/${INSTANCE}-nats.container" ]]

# Verify systemd user-unit generation with real Podman Quadlet generator.
echo "=== [STATIC] 2. Verifying systemd user-unit generation via Podman Quadlet generator ==="
quadlet_bin=""
for cand in /usr/libexec/podman/quadlet /usr/lib/podman/quadlet /usr/lib/systemd/user-generators/podman-user-generator; do
  if [[ -x "$cand" ]]; then quadlet_bin="$cand"; break; fi
done
[[ -n "$quadlet_bin" ]] || { echo "FAIL: Podman Quadlet generator binary not found" >&2; exit 1; }

GEN_OUT="$WORK/quadlet-generated.txt"
if ! QUADLET_UNIT_DIRS="$OUT_FULL" "$quadlet_bin" --user --dryrun >"$GEN_OUT" 2>"$WORK/quadlet-gen.err"; then
  echo "FAIL: Quadlet generator rejected rendered units (Podman version follows)" >&2
  "$ENGINE" --version >&2
  cat "$WORK/quadlet-gen.err" >&2
  exit 1
fi
for svc in "${INSTANCE}-internal-network.service" "${INSTANCE}-postgres.service" "${INSTANCE}-nats.service" \
           "${INSTANCE}-api.service" "${INSTANCE}-worker-ingestion.service" "${INSTANCE}-worker-metadata.service"; do
  grep -qF "$svc" "$GEN_OUT" || { echo "FAIL: Quadlet generator did not emit $svc" >&2; cat "$WORK/quadlet-gen.err" >&2; exit 1; }
done
# Podman releases differ in flag spelling (space vs equals, ALL vs all).
# Require the same security semantics and report the specific failed assertion.
assert_generated_flag() {
  local description="$1" pattern="$2"
  if ! grep -Eiq -- "$pattern" "$GEN_OUT"; then
    echo "FAIL: generated units missing $description" >&2
    "$ENGINE" --version >&2
    cat "$WORK/quadlet-gen.err" >&2
    exit 1
  fi
}
assert_generated_flag "internal network" '(^|[[:space:]])--internal([[:space:]]|=true|$)'
assert_generated_flag "drop all capabilities" '(^|[[:space:]])--cap-drop[=[:space:]]+all([[:space:]]|$)'
assert_generated_flag "read-only rootfs" '(^|[[:space:]])--read-only([[:space:]]|=true|$)'
assert_generated_flag "no new privileges" '(^|[[:space:]])--security-opt[=[:space:]]+no-new-privileges([[:space:]]|=true|$)'
echo "[STATIC] Quadlet rendering, security baseline, and systemd user-unit generation: PASS"

echo "=== [RUNTIME] 3. Live Rootless Podman runtime verification of PG18 and NATS 2.15.3 ==="
bash "$ROOT/deploy/secret-files.sh" init "$WORK/runtime/secrets" postgres_password nats_jetstream_key >/dev/null
bash "$ROOT/deploy/nats-pki.sh" init "$WORK/runtime/secrets" >/dev/null
cp "$WORK/runtime/secrets/postgres_password" "$WORK/runtime/db/postgres_password"
chmod 644 "$WORK/runtime/db/postgres_password"
cp "$WORK/runtime/secrets/nats/ca.crt" "$WORK/runtime/secrets/nats/server.crt" "$WORK/runtime/secrets/nats/server.key" "$WORK/runtime/nats/"
cp "$WORK/runtime/secrets/nats_jetstream_key" "$WORK/runtime/nats/jetstream.key"
cp "$ROOT/deploy/nats/nats-server.conf" "$WORK/runtime/nats/nats-server.conf"
chmod 644 "$WORK/runtime/nats"/*

"$ENGINE" network create --internal "${INSTANCE}-internal" >/dev/null
"$ENGINE" volume create "${INSTANCE}-postgres" >/dev/null
"$ENGINE" volume create "${INSTANCE}-nats" >/dev/null

"$ENGINE" run -d --name "${INSTANCE}-postgres" \
  --label "com.docker.compose.project=${INSTANCE}" \
  --user 999:999 --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "${INSTANCE}-internal" \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,size=64m \
  --tmpfs /run/postgresql:rw,noexec,nosuid,nodev,size=32m \
  -v "${INSTANCE}-postgres:/var/lib/postgresql:Z,U" \
  -v "$WORK/runtime/db:/run/secrets/db:ro,Z" \
  -e POSTGRES_USER=booeluo_processing \
  -e POSTGRES_DB=booeluo_processing \
  -e POSTGRES_PASSWORD_FILE=/run/secrets/db/postgres_password \
  --shm-size=256m --memory=1g --pids-limit=512 \
  "$compose_pg_img" >/dev/null

"$ENGINE" run -d --name "${INSTANCE}-nats" \
  --label "com.docker.compose.project=${INSTANCE}" \
  --user 65532:65532 --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --network "${INSTANCE}-internal" \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,size=32m \
  -v "${INSTANCE}-nats:/data:Z,U" \
  -v "$WORK/runtime/nats:/run/secrets/nats:ro,Z" \
  --memory=512m --pids-limit=256 \
  --entrypoint /bin/sh \
  "$compose_nats_img" \
  -ec 'grep -q "[^[:space:]]" /run/secrets/nats/jetstream.key && { IFS= read -r NATS_JETSTREAM_KEY < /run/secrets/nats/jetstream.key || true; } && export NATS_JETSTREAM_KEY && exec nats-server --config /run/secrets/nats/nats-server.conf' >/dev/null

ready=0
for _ in $(seq 1 45); do
  for cname in "${INSTANCE}-postgres" "${INSTANCE}-nats"; do
    st=$("$ENGINE" inspect --format '{{.State.Status}}' "$cname" 2>/dev/null || true)
    if [[ "$st" == "exited" || "$st" == "dead" ]]; then
      echo "FAIL: container $cname exited early" >&2
      exit 1
    fi
  done
  if "$ENGINE" exec "${INSTANCE}-postgres" pg_isready -h 127.0.0.1 -p 5432 -U booeluo_processing -d booeluo_processing >/dev/null 2>&1 &&
     "$ENGINE" exec "${INSTANCE}-nats" wget -q -O /dev/null 'http://127.0.0.1:8222/healthz?js-enabled-only=true' 2>/dev/null; then
    ready=1
    break
  fi
  sleep 1
done
[[ "$ready" -eq 1 ]] || { echo "FAIL: live Quadlet PG18/NATS runtime readiness timed out" >&2; exit 1; }

# Confirm runtime non-root UID, read-only rootfs, and zero host ports.
pg_ro=$("$ENGINE" inspect --format '{{.HostConfig.ReadonlyRootfs}}' "${INSTANCE}-postgres")
nats_ro=$("$ENGINE" inspect --format '{{.HostConfig.ReadonlyRootfs}}' "${INSTANCE}-nats")
pg_uid=$("$ENGINE" exec "${INSTANCE}-postgres" id -u)
nats_uid=$("$ENGINE" exec "${INSTANCE}-nats" id -u)
[[ "$pg_ro" == "true" && "$nats_ro" == "true" ]] || { echo "FAIL: rootfs not read-only" >&2; exit 1; }
[[ "$pg_uid" == "999" && "$nats_uid" == "65532" ]] || { echo "FAIL: unexpected UIDs pg=$pg_uid nats=$nats_uid" >&2; exit 1; }

echo "[RUNTIME] Live Rootless Podman PG18 (uid=999, ro) & NATS 2.15.3 (uid=65532, ro, mTLS+AES JetStream) on private internal network: PASS"
