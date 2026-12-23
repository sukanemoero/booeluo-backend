#!/usr/bin/env bash
# Full local-library acceptance of the documented operator commands. No production data or
# provider keys are used. Requires a supported Compose provider, jq, curl, python3 and OpenSSL.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
engine=${CONTAINER_ENGINE:-podman}
case "$engine" in podman) ;; *) echo 'live-stack: Rootless Podman only (CONTAINER_ENGINE=podman)' >&2; exit 2;; esac
scenario=${DEPLOY_LIVE_AI_SCENARIO:-storage}
case "$scenario" in storage|storage-to-managed) ai_enabled=false;; managed) ai_enabled=true;; *) echo 'live-stack: invalid AI scenario' >&2; exit 2;; esac
pg_count=${DEPLOY_LIVE_POSTGRES_INSTANCES:-1}
case "$pg_count" in 1|2) ;; *) echo 'live-stack: invalid PostgreSQL count' >&2; exit 2;; esac
for c in "$engine" make jq curl python3 openssl; do command -v "$c" >/dev/null; done
selinux=Disabled
if command -v getenforce >/dev/null 2>&1; then selinux=$(getenforce); fi
case "${DEPLOY_LIVE_REQUIRE_SELINUX:-0}" in 0|1) ;; *) echo 'invalid DEPLOY_LIVE_REQUIRE_SELINUX' >&2; exit 2;; esac
if [[ "${DEPLOY_LIVE_REQUIRE_SELINUX:-0}" == 1 ]]; then
  [[ "$selinux" == Enforcing ]] || { echo 'live-stack: SELinux Enforcing required' >&2; exit 2; }
  [[ $engine == docker ]] || { echo 'live-stack: SELinux integration gate currently requires Docker' >&2; exit 2; }
  docker info --format '{{json .SecurityOptions}}' | jq -e 'any(.[]; contains("name=selinux"))' >/dev/null ||
    { echo 'live-stack: Docker SELinux integration required' >&2; exit 2; }
  # Require a fresh disposable checkout so the test actually exercises
  # relabeling rather than accepting a pre-labeled NATS source.
  case "$(stat -c %C deploy/nats/nats-server.conf)" in
    *:container_file_t:s0) echo 'live-stack: use a fresh checkout with an unprepared NATS config' >&2; exit 2;;
  esac
fi
work=$(mktemp -d "${TMPDIR:-/tmp}/booeluo-deployment-live.XXXXXX")
chmod 700 "$work"
suffix=$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
project="booeluo-acc-deploy-$suffix"
tag="deploy-acc-$suffix"
api_port=${DEPLOY_LIVE_API_PORT:-18580}
pg_port=${DEPLOY_LIVE_PG_PORT:-55480}
nats_port=${DEPLOY_LIVE_NATS_PORT:-54480}
pg2_port=${DEPLOY_LIVE_BOORU_PG_PORT:-55481}
# Exercise the actual distributed dotenv defaults while keeping all state isolated.
cp .env.example "$work/compose.env"
cp deploy/config/booeluo.compose.yaml "$work/config.yaml"
# Test fixtures only; no automatic writeback even if the default changes.
printf '\nwriteback:\n  enabled: false\n' >> "$work/config.yaml"
# This test-only external config is not an automatically managed bind.
if [[ "$selinux" == Enforcing || "$selinux" == Permissive ]]; then
  label_cmd=(chcon)
  [[ "${BOOELUO_SELINUX_SUDO:-0}" != 1 ]] || label_cmd=(sudo chcon)
  "${label_cmd[@]}" -h -t container_file_t -l s0 -- "$work/config.yaml"
fi

# Drop every operator's Make/Compose/BOOELUO setting; all operations use the
# same selected endpoint and explicitly isolated project, config and secrets.
isolated() {
  local -a engine_env=()
  local name
  for name in DOCKER_HOST DOCKER_CONTEXT DOCKER_CONFIG DOCKER_TLS_VERIFY DOCKER_CERT_PATH XDG_RUNTIME_DIR DBUS_SESSION_BUS_ADDRESS PODMAN_COMPOSE_PROVIDER COMPOSE_PROVIDER CONTAINER_HOST CONTAINER_CONNECTION; do
    if [[ -v $name ]]; then engine_env+=("$name=${!name}"); fi
  done
  env -i PATH="$PATH" HOME="$HOME" "${engine_env[@]}" \
    COMPOSE_PROJECT_NAME="$project" BOOELUO_BOOTSTRAP_STATE="$work/state" \
    BOOELUO_SECRETS_DIR="$work/secrets" BOOELUO_CONFIG_FILE="$work/config.yaml" \
    BOOELUO_AI_CONFIG_FILE="$work/absent-providers.yaml" BOOELUO_AI_SECRETS_DIR="$work/secrets/ai" \
    BOOELUO_AI_ENABLED="$ai_enabled" BOOELUO_AI_MODE=managed BOOELUO_AI_MASTER_KEY_FILE=/run/secrets/ai-managed/master.key BOOELUO_API_UPLOADS_DEFAULT_PLAN=p1-storage-v2 BOOELUO_SELINUX_SUDO="${BOOELUO_SELINUX_SUDO:-0}" BOOELUO_IMAGE_TAG="$tag" BOOELUO_MOEBOORU_IMAGE_TAG="$tag" \
    BOOELUO_API_HOST_PORT="$api_port" BOOELUO_POSTGRES_HOST_PORT="$pg_port" \
    BOOELUO_NATS_HOST_PORT="$nats_port" BOOELUO_BOORU_POSTGRES_HOST_PORT="$pg2_port" "$@"
}
mk() { isolated make --no-print-directory CONTAINER_ENGINE="$engine" COMPOSE_OVERRIDE= \
  "COMPOSE_ENV_FILE=$work/compose.env" "DOTENV_FILE=$work/compose.env" "$@"; }
dc() { isolated bash deploy/compose-compat.sh "$engine" compose --env-file "$work/compose.env" -p "$project" \
  -f deploy/compose.yaml -f deploy/compose.booru.yaml -f deploy/compose.ai-managed.yaml --profile '*' "$@"; }
fail() { echo "live-stack: $*" >&2; exit 1; }

# Never install/tear down a project that already exists. A collision or an
# engine failure must stop before the cleanup trap is armed.
for kind in ps volume network; do
  case $kind in
    ps) found=$(isolated "$engine" ps -a -q --filter "label=com.docker.compose.project=$project") ;;
    *) found=$(isolated "$engine" "$kind" ls -q --filter "label=com.docker.compose.project=$project") ;;
  esac
  [[ -z $found ]] || fail 'test project already contains resources'
done
mk install CHECK=1 POSTGRES_INSTANCES="$pg_count" NATS_INSTANCES=1
[[ ! -e "$work/state" && ! -e "$work/state.install" && ! -e "$work/state.install.lock" && ! -e "$work/secrets/ai-managed/master.key" ]] || fail 'read-only installation checks initialized state or key'
cleanup() {
  rc=$?
  trap - EXIT
  if [[ $rc != 0 ]]; then
    isolated CONTAINER_ENGINE="$engine" bash deploy/collect-diagnostics.sh "$project" 60 >&2 || true
    mk status || true
    mk logs LOG_TAIL=60 || true
  fi
  if [[ ${DEPLOY_LIVE_KEEP:-0} == 1 ]]; then
    echo "live-stack: kept disposable project $project, private state $work" >&2
    exit "$rc"
  fi
  # Only the just-checked, randomly named disposable project. The explicit
  # -v is reserved for test cleanup and is never in the operator targets.
  if [[ $project =~ ^booeluo-acc-deploy-[a-f0-9]{12}$ ]] && dc down -v --remove-orphans --timeout 60; then
    rm -rf -- "$work"
  else
    echo "live-stack: cleanup failed; kept test state $work for $project" >&2
    rc=1
  fi
  exit "$rc"
}
trap cleanup EXIT
mk install INSTALL_CONFIRM=1 POSTGRES_INSTANCES="$pg_count" NATS_INSTANCES=1 DEPLOY_WAIT_TIMEOUT=600
jq -e '.version == 1 and .phase == 10' "$work/state.install" >/dev/null || fail 'installer did not complete verification checkpoint'
key="$work/secrets/ai-managed/master.key"
if [[ $ai_enabled == true ]]; then
  [[ -s "$key" ]] || fail 'Managed install omitted the master key'
  mk ai-managed-key-check
else
  [[ ! -e "$key" ]] || fail 'storage-only install initialized the AI key'
fi
if [[ "${DEPLOY_LIVE_REQUIRE_SELINUX:-0}" == 1 ]]; then
  for p in deploy/nats/nats-server.conf deploy/postgres/provision.sh \
      deploy/moebooru/booeluo.booru.compose.yaml deploy/clamav/clamd.conf \
      deploy/clamav/freshclam.conf deploy/clamav/reload-after-update.sh \
      testdata/fixtures/images/gradient-4x4.ppm; do
    case "$(stat -c %C -- "$p")" in
      *:container_file_t:s0) ;; *) fail "unexpected SELinux label: $p";;
    esac
  done
  [[ "$(getenforce)" == Enforcing ]] || fail 'SELinux enforcement changed'
fi
wait_verify() {
  local i
  for ((i=0; i<60; i++)); do
    if mk verify >/dev/null 2>&1; then mk verify; return; fi
    sleep 5
  done
  mk verify
}
# Freshclam is allowed time to initialize; scanner absence/stale signatures
# still fail the gate. Never disable the scanner to get a passing test.
wait_verify
api="http://127.0.0.1:$api_port"
token=$(<"$work/secrets/api_client_token")
python3 -I - "$work/fixture.png" <<'PY'
import os, struct, sys, zlib
w = h = 48
raw = b"".join(b"\x00" + os.urandom(w * 3) for _ in range(h))
def chunk(t, d):
    return struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d) & 0xffffffff)
with open(sys.argv[1], "wb") as f:
    f.write(b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b""))
PY
sha=$(sha256sum < "$work/fixture.png" | cut -c1-64)
response=$(curl -fsS -m 30 -X POST "$api/v1/uploads?plan=p1-storage-v2" \
  -H "Authorization: Bearer $token" -H "Idempotency-Key: deployment-$suffix" \
  -H 'Content-Type: image/png' --data-binary @"$work/fixture.png")
id=$(jq -er '.id | select(type == "string" and length > 0)' <<< "$response")
read_job() { curl -fsS -m 10 -H "Authorization: Bearer $token" "$api/v1/jobs/$id"; }
assert_stored() {
  jq -e --arg sha "$sha" '.state == "succeeded" and .plan_version == "p1-storage-v2" and .storage.state == "stored" and .storage.upload_sha256 == $sha and .storage.stored_sha256 == $sha and .metadata.state == "available" and .metadata.version == 1 and .metadata.snapshot.booru_md5 == .storage.booru_md5' <<< "$1" >/dev/null
}
for ((i=0; i<240; i++)); do
  response=$(read_job)
  state=$(jq -r .state <<< "$response")
  [[ $state != failed && $state != canceled ]] || fail "fixture job ended $state"
  [[ $state != succeeded ]] || break
  sleep 1
done
assert_stored "$response" || fail 'fixture did not reach verified storage and metadata'
post=$(jq -er '.storage.post_id | select(type == "number" and . > 0)' <<< "$response")
verify_original() {
  curl -fsS -m 30 -H "Authorization: Bearer $token" "$api/v1/booru/posts/$post/media/original" -o "$work/readback.png"
  [[ $(sha256sum < "$work/readback.png" | cut -c1-64) == "$sha" ]] || fail 'original bytes changed or are unavailable'
}
verify_original
# Exercise explicit first enable and ordinary missing-key refusal without any external provider call.
if [[ $scenario == storage-to-managed ]]; then
  ai_enabled=true
  if mk ai-up CHECK=1; then fail 'missing key accepted on existing library'; fi
  [[ ! -e "$key" ]] || fail 'read-only AI check initialized a key'
  mk ai-up INIT_KEY=1 CHECK=1
  [[ ! -e "$key" ]] || fail 'first-enable CHECK initialized a key'
  mk ai-up INIT_KEY=1 DEPLOY_WAIT_TIMEOUT=600
  wait_verify
fi
if [[ $ai_enabled == true ]]; then
  mk ai-managed-key-check
  key_hash=$(sha256sum <"$key")
  mv -- "$key" "$work/saved-master.key"
  if mk ai-up CHECK=1; then fail 'missing master key accepted'; fi
  if mk up CHECK=1; then fail 'missing master key accepted by library startup'; fi
  [[ ! -e "$key" ]] || fail 'normal startup regenerated a key'
  mv -- "$work/saved-master.key" "$key"
  mk ai-up INIT_KEY=1 DEPLOY_WAIT_TIMEOUT=600
  [[ $(sha256sum <"$key") == "$key_hash" ]] || fail 'existing key changed'
fi
# Repeated install is refused. Normal down/up preserves DB, broker, original
# volume, staging and credentials; re-read the same verified job afterwards.
if mk install INSTALL_CONFIRM=1; then fail 'reinstallation of existing library was accepted'; fi
if mk install RESUME=1 CHECK=1 POSTGRES_INSTANCES="$pg_count"; then fail 'completed installation accepted resume'; fi
before=$(find "$work/secrets" -maxdepth 2 -type f -print0 | sort -z | xargs -0 sha256sum)
mk down
for v in postgres-data nats-data staging moebooru-data; do isolated "$engine" volume inspect "${project}_$v" >/dev/null; done
if [[ $pg_count == 2 ]]; then isolated "$engine" volume inspect "${project}_postgres-booru-data" >/dev/null; fi
mk up DEPLOY_WAIT_TIMEOUT=600
wait_verify
response=$(read_job)
assert_stored "$response" && [[ $(jq -er '.storage.post_id' <<< "$response") == "$post" ]] || fail 'job or Booru binding changed after restart'
verify_original
[[ $(find "$work/secrets" -maxdepth 2 -type f -print0 | sort -z | xargs -0 sha256sum) == "$before" ]] || fail 'credentials changed after restart'
mk status
printf '%s\n' "live-stack: $engine $scenario PostgreSQL=$pg_count fresh install, scanned storage, metadata, reinstall refusal and durable restart passed"
