#!/usr/bin/env bash
# Exercise startup/recovery decisions without a daemon, network or provider.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
work=$(mktemp -d "${TMPDIR:-/tmp}/booeluo-runtime-startup.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
# Do not inspect/relabel the real host in orchestration-only tests.
printf '#!/bin/sh\necho Disabled\n' > "$work/getenforce"
chmod 700 "$work/getenforce"
export PATH="$work:$PATH"
secrets=$work/secrets
log=$work/engine.log
out=$work/output
engine=$work/fake-engine
provider=$work/providers.yaml
mkdir -m 700 "$secrets"
: > "$work/compose.env"
: > "$log"
for name in postgres_password postgres_migrator_password postgres_app_password nats_password api_admin_token api_client_token moebooru_service_api_key; do
  printf 'fixture-%s\n' "$name" > "$secrets/$name"
  chmod 644 "$secrets/$name"
done
digest() { find "$secrets" -maxdepth 1 -type f -print0 | sort -z | xargs -0 sha256sum; }
before=$(digest)
cat > "$engine" <<'FAKE'
#!/usr/bin/env bash
set -eu
# Read-only diagnostics are covered by deployment-check.sh; preserve the
# operation log below for the original mutation/order assertions.
case "$1" in version|info) exit 0;; volume) [[ "$2" == inspect ]]; exit;; esac
case " $* " in
  *" ps -q ingress "*) exit 0;;
  *" ps -a --format json clamav "*) printf '%s\n' "${FAKE_CLAMAV_JSON:-[]}"; exit 0;;
  *" version "*|*" config --quiet "*|*" ps -a "*) exit 0;;
  *" config --format json "*) printf '%s\n' '{"name":"booeluo-runtime-unit","services":{"api":{"environment":{"BOOELUO_API_PLAIN_HTTP_ONLY":"true"}},"ingress":{"environment":{"BOOELUO_INGRESS_TLS":"false"},"ports":[{"target":8080,"published":"8080","host_ip":"127.0.0.1","protocol":"tcp"}]}},"volumes":{"staging":{"name":"booeluo-runtime-unit_staging"},"moebooru-data":{"name":"booeluo-runtime-unit_moebooru-data"}}}'; exit 0;;
  *" up --help "*) printf '%s\n' '  --wait   Wait' '  --wait-timeout int'; exit 0;;
esac
printf '%s profiles=%s\n' "$*" "${COMPOSE_PROFILES:-}" >> "$FAKE_LOG"
[[ "$1" == compose ]] || exit 99
shift
ai=false
for arg in "$@"; do
  [[ "$arg" != deploy/compose.ai.yaml && "$arg" != deploy/compose.ai-managed.yaml ]] || ai=true
done
for arg in "$@"; do
  case "$arg" in
    ps) echo fake-postgres-id; exit 0 ;;
    run)
      if [[ "$*" == *'migrate -ai-check' ]]; then
        [[ "$ai" == true ]] || exit 99
        [[ "${FAKE_CATALOG:-ok}" == ok ]] || { echo 'fake invalid provider catalog' >&2; exit 3; }
      elif [[ "$*" == *'-ai-import=key-init-check'* ]]; then
        [[ "$ai" == true && "$*" == *'BOOELUO_PROVIDERS_MANAGED_CREDENTIAL_KEY_FILE='* ]] || exit 99
        [[ "${FAKE_KEY_STATE:-uninitialized}" != error ]] || exit 3
        printf '%s\n' 'fake Compose build progress' "${FAKE_KEY_STATE:-uninitialized}"
      elif [[ "$*" == *'-ai-import=state'* ]]; then
        [[ "$ai" == true && "$*" != *deploy/compose.ai-import.yaml* ]] || exit 99
        printf '%s\n' 'fake Compose progress' "${FAKE_REGISTRY:-active}"
      elif [[ "$*" == *'-ai-import=check'* ]]; then
        [[ "$ai" == true && "$*" == *deploy/compose.ai-import.yaml* ]] || exit 99
        [[ "${FAKE_IMPORT_CHECK:-ok}" == ok ]] || { echo 'fake import preflight failure' >&2; exit 3; }
      elif [[ "$*" == *'-ai-import=status'* ]]; then
        [[ "$ai" == true && "$*" != *deploy/compose.ai-import.yaml* ]] || exit 99
      elif [[ "$*" == *'-ai-import=apply'* || "$*" == *'-ai-import=draft'* ]]; then
        [[ "$ai" == true && "$*" == *deploy/compose.ai-import.yaml* ]] || exit 99
        [[ "${FAKE_IMPORT:-ok}" == ok ]] || { echo 'fake import failure' >&2; exit 3; }
      elif [[ "$*" == *'-T migrate' ]]; then
        [[ "$ai" == true ]] || exit 99
        [[ "${FAKE_PROVISION:-ok}" == ok ]] || { echo 'fake AI provisioning failure' >&2; exit 3; }
      elif [[ "$*" == *'db-provision check' ]]; then
        [[ "$ai" == false ]] || exit 99
      else
        exit 99
      fi
      exit 0 ;;
    stop) [[ "$ai" == false && "${FAKE_STOP:-ok}" == ok ]]; exit ;;
    up)
      if [[ "$ai" == true ]]; then
        [[ "${FAKE_AI_UP:-ok}" == ok ]]
      else
        [[ "${FAKE_CORE_UP:-ok}" == ok ]]
      fi
      exit ;;
    exec)
      if [[ "$*" == *'-ai-import=state'* ]]; then
        [[ "$ai" == true ]] || exit 99
        printf '%s\n' 'fake Compose progress' "${FAKE_REGISTRY:-active}"
        exit 0
      fi
      [[ "$ai" == false && "${FAKE_FEATURE:-ok}" == ok ]]; exit ;;
  esac
done
exit 99
FAKE
chmod 700 "$engine"
mk() {
  env -i PATH="$PATH" HOME="${HOME:-$work}" FAKE_LOG="$log" \
    FAKE_CATALOG="${FAKE_CATALOG:-ok}" FAKE_PROVISION="${FAKE_PROVISION:-ok}" \
    FAKE_AI_UP="${FAKE_AI_UP:-ok}" FAKE_CORE_UP="${FAKE_CORE_UP:-ok}" \
    FAKE_STOP="${FAKE_STOP:-ok}" FAKE_FEATURE="${FAKE_FEATURE:-ok}" \
    FAKE_CLAMAV_JSON="${FAKE_CLAMAV_JSON:-[]}" \
    FAKE_REGISTRY="${FAKE_REGISTRY:-active}" FAKE_IMPORT="${FAKE_IMPORT:-ok}" \
    FAKE_IMPORT_CHECK="${FAKE_IMPORT_CHECK:-ok}" FAKE_KEY_STATE="${FAKE_KEY_STATE:-uninitialized}" \
    BOOELUO_SECRETS_DIR="$secrets" BOOELUO_BOOTSTRAP_STATE="$work/no-state" \
    BOOELUO_AI_ENABLED=true BOOELUO_AI_CONFIG_FILE="$provider" \
    COMPOSE_PROJECT_NAME=booeluo-runtime-unit \
    make -s --no-print-directory "CONTAINER_ENGINE=$engine" \
    COMPOSE_OVERRIDE= COMPOSE_ENV_FILE=/dev/null "DOTENV_FILE=$work/compose.env" "$@"
}
fail() { echo "runtime-startup: $*" >&2; cat "$out" "$log" >&2; exit 1; }
expect_failure() { : > "$log"; if mk "$@" > "$out" 2>&1; then fail "unexpected success: $*"; fi; }
expect_success() { : > "$log"; mk "$@" > "$out" 2>&1 || fail "unexpected failure: $*"; }
contains() { grep -Fq -- "$1" "$2" || fail "missing '$1' in $2"; }
absent() { if grep -Fq -- "$1" "$2"; then fail "unexpected '$1' in $2"; fi; }
assert_core() {
  contains 'stop worker-attributes worker-vision profiles=bundled,semantic' "$log"
  contains 'up -d --build --wait --wait-timeout 300 profiles=bundled' "$log"
  contains 'core recovered' "$out"
  absent 'down -v' "$log"
}

# AI-off must also stop stale workers when an explicit semantic profile lingers.
expect_success compose-up BOOELUO_AI_ENABLED=false COMPOSE_PROFILES=bundled,semantic
contains 'stop worker-attributes worker-vision profiles=bundled,semantic' "$log"
contains 'up -d --build --wait --wait-timeout 300 profiles=bundled' "$log"
absent 'compose.ai.yaml' "$log"
absent 'up -d --build --wait --wait-timeout 300 profiles=bundled,semantic' "$log"

# The missing provider file and a bad catalog fail the requested AI start;
# core recovery is attempted, but the original command remains nonzero.
expect_failure compose-up
contains 'does not exist' "$out"
assert_core
absent 'compose.ai.yaml' "$log"
printf 'version: 2\n' > "$provider"
FAKE_CATALOG=bad expect_failure compose-up
contains 'fake invalid provider catalog' "$out"
assert_core
absent 'compose.ai.yaml up ' "$log"

# Failed AI activation, including an unhealthy role, must be distinguishable
# from a successful AI startup. Restore the base without removing data.
FAKE_AI_UP=bad expect_failure compose-up
contains 'compose.ai.yaml up -d --build --wait --wait-timeout 300' "$log"
assert_core
FAKE_AI_UP=bad FAKE_CORE_UP=bad expect_failure compose-up
contains 'core recovery also failed' "$out"
absent 'core recovered;' "$out"
FAKE_STOP=bad expect_failure core-up
absent 'up -d --build' "$log"

# Ordinary success: catalog precheck, then the AI-enabled stack.
expect_success compose-up
contains 'migrate -ai-check' "$log"
contains 'compose.ai.yaml up -d --build --wait --wait-timeout 300 profiles=bundled,semantic' "$log"
absent 'stop worker-attributes' "$log"

# An invalid edited provider file does not disrupt an already-running core.
FAKE_CATALOG=bad expect_failure ai-up
absent ' up ' "$log"
absent ' stop ' "$log"
FAKE_PROVISION=bad expect_failure ai-up
contains 'fake AI provisioning failure' "$out"
absent ' up ' "$log"
# An explicit activation provisions first, then restarts only the four
# affected roles, not PostgreSQL/NATS or the storage chain.
expect_success ai-up
[[ $(wc -l < "$log") == 3 ]] || fail 'expected offline check, provisioning and targeted up'
[[ $(sed -n '1p' "$log") == *'migrate -ai-check'* && $(sed -n '2p' "$log") == *'run --rm --no-deps -T migrate'* && $(sed -n '3p' "$log") == *'--no-deps --force-recreate api worker-embedding worker-attributes worker-vision'* ]] || fail 'incorrect AI activation order'
FAKE_AI_UP=bad expect_failure ai-up
assert_core
expect_failure semantic-up BOOELUO_AI_ENABLED=false
[[ ! -s "$log" ]] || fail 'disabled semantic-up contacted engine'

# Managed initial import is invocation-local; explicit ai-up defaults to auto.
mkdir -p "$secrets/ai"
expect_failure ai-up IMPORT_AI=2
contains 'IMPORT_AI must be auto, 0 or 1' "$out"
[[ ! -s "$log" ]] || fail 'invalid option contacted engine'
expect_failure ai-up IMPORT_AI=1
contains 'requires enabled Managed AI' "$out"
[[ ! -s "$log" ]] || fail 'legacy import flag contacted engine'
expect_failure compose-up BOOELUO_AI_ENABLED=false BOOELUO_AI_MODE=managed IMPORT_AI=1
contains 'requires enabled Managed AI' "$out"
[[ ! -s "$log" ]] || fail 'disabled import flag contacted engine'
expect_failure compose-up BOOELUO_AI_MODE=managed IMPORT_AI=auto
contains 'IMPORT_AI=auto is for install/up/ai-up' "$out"
[[ ! -s "$log" ]] || fail 'unsupported automatic import target contacted engine'
printf '%s\n' 'BOOELUO_AI_IMPORT_ON_INIT=true' 'IMPORT_AI=1' > "$work/compose.env"
FAKE_REGISTRY=pending expect_success ai-up BOOELUO_AI_MODE=managed IMPORT_AI=0
absent '-ai-import=' "$log"
FAKE_REGISTRY=pending expect_success compose-up BOOELUO_AI_MODE=managed
absent '-ai-import=' "$log"
: > "$work/compose.env"
expect_success ai-status BOOELUO_AI_MODE=managed
contains '-ai-import=status' "$log"
absent 'compose.ai-import.yaml' "$log"
expect_success ai-import BOOELUO_AI_MODE=managed AI_IMPORT_DRAFT_ONLY=1
contains '-ai-import=draft' "$log"
FAKE_REGISTRY=pending expect_success ai-up BOOELUO_AI_MODE=managed IMPORT_AI=1
contains 'run --build --rm --no-deps -T api -ai-import=state' "$log"
contains '-ai-import=check' "$log"
contains 'exec -T api /app -ai-import=state' "$log"
contains '-ai-import=apply' "$log"
check_line=$(grep -n -- '-ai-import=check' "$log" | cut -d: -f1)
up_line=$(grep -n -- '--force-recreate api worker-embedding' "$log" | cut -d: -f1)
apply_line=$(grep -n -- '-ai-import=apply' "$log" | cut -d: -f1)
[[ $check_line -lt $up_line && $up_line -lt $apply_line ]] || fail 'import preflight/publication order'
FAKE_REGISTRY=pending FAKE_IMPORT_CHECK=bad expect_failure ai-up BOOELUO_AI_MODE=managed IMPORT_AI=1
contains 'fake import preflight failure' "$out"
absent ' up ' "$log"
absent ' stop ' "$log"
absent '-ai-import=apply' "$log"
FAKE_REGISTRY=pending expect_success ai-up BOOELUO_AI_MODE=managed IMPORT_AI=1
contains '-ai-import=apply' "$log"
absent 'stop worker-attributes' "$log"
FAKE_REGISTRY=pending expect_success ai-up BOOELUO_AI_MODE=managed
contains 'auto selected first-release check' "$out"
contains '-ai-import=check' "$log"
contains '-ai-import=apply' "$log"
FAKE_REGISTRY=pending FAKE_IMPORT_CHECK=bad expect_failure ai-up BOOELUO_AI_MODE=managed
absent ' up ' "$log"
absent '-ai-import=apply' "$log"
expect_success ai-up BOOELUO_AI_MODE=managed
contains 'existing active release retained' "$out"
absent 'compose.ai-import.yaml' "$log"
expect_success ai-up BOOELUO_AI_MODE=managed CHECK=1
contains 'apply will inspect the active Registry' "$out"
absent '-ai-import=' "$log"
absent 'compose.ai-import.yaml' "$log"
FAKE_AI_UP=bad expect_failure ai-up BOOELUO_AI_MODE=managed IMPORT_AI=1
assert_core
absent '-ai-import=apply' "$log"
absent 'compose.ai-import.yaml' "$log"
FAKE_REGISTRY=pending FAKE_IMPORT=bad expect_failure ai-up BOOELUO_AI_MODE=managed IMPORT_AI=1
contains 'fake import failure' "$out"
absent 'stop worker-attributes' "$log"
# An existing active release skips the source entirely, even if it is gone.
rm -- "$provider"
FAKE_REGISTRY=pending expect_success ai-up BOOELUO_AI_MODE=managed
contains 'no provider source; Registry unchanged' "$out"
absent '-ai-import=' "$log"
FAKE_REGISTRY=pending expect_failure ai-up BOOELUO_AI_MODE=managed IMPORT_AI=1
contains 'provider YAML is missing or unreadable' "$out"
absent ' up ' "$log"
ln -s "$work/absent-provider.yaml" "$provider"
FAKE_REGISTRY=pending expect_failure ai-up BOOELUO_AI_MODE=managed
contains 'provider YAML is missing or unreadable' "$out"
absent '-ai-import=apply' "$log"
rm -- "$provider"
expect_success ai-up BOOELUO_AI_MODE=managed IMPORT_AI=1
contains 'existing active release retained' "$out"
absent 'compose.ai-import.yaml' "$log"
expect_success ai-up BOOELUO_AI_MODE=managed CHECK=1
absent 'compose.ai-import.yaml' "$log"
printf 'version: 2\n' > "$provider"

# Storage commands and diagnostics must not load the AI provider overlay.
# A missing provider file must not prevent the storage chain from starting.
rm -- "$provider"
expect_success ai-down
contains 'stop worker-attributes worker-vision' "$log"
absent 'compose.ai.yaml' "$log"
expect_success ingestion-up DEPLOY_WAIT_TIMEOUT=600
contains 'up -d --build --wait --wait-timeout 600 clamav worker-ingestion' "$log"
absent '--force-recreate' "$log"
absent 'compose.ai.yaml' "$log"
FAKE_CLAMAV_JSON='[{"Service":"clamav","State":"running","Health":"unhealthy"}]' expect_success ingestion-up DEPLOY_WAIT_TIMEOUT=600
contains 'up -d --no-deps --force-recreate --wait --wait-timeout 600 clamav' "$log"
contains 'up -d --build --wait --wait-timeout 600 clamav worker-ingestion' "$log"
[[ $(grep -c -- '--force-recreate' "$log") == 1 ]] || fail 'expected exactly one scanner recovery'
absent 'compose.ai.yaml' "$log"
expect_success metadata-up
contains 'up -d --build --wait --wait-timeout 300 worker-metadata' "$log"
absent 'compose.ai.yaml' "$log"
expect_success ingestion-check
contains 'exec -T worker-ingestion /app -feature-check' "$log"
absent 'compose.ai.yaml' "$log"
FAKE_FEATURE=bad expect_failure metadata-check
contains 'exec -T worker-metadata /app -feature-check' "$log"
absent ' up ' "$log"
# Existing-library first-enable uses an explicit authoritative probe, not the
# active release pointer. The fake engine exercises success, refusal and a
# database error; the integration test covers the real database query.
key="$secrets/ai-managed/master.key"
state="$work/state"
printf 'version=1\nproject=booeluo-runtime-unit\nsecrets_dir=%s\nprofiles=bundled-postgres,bundled-nats\n' "$secrets" > "$state"
key_args=(BOOELUO_AI_MODE=managed BOOELUO_AI_MASTER_KEY_FILE=/run/secrets/ai-managed/master.key "BOOELUO_BOOTSTRAP_STATE=$state" BOOTSTRAP=true)
[[ ! -e "$key" ]] || fail 'keyless startup created a key'
FAKE_KEY_STATE=initialized expect_failure ai-managed-key-init-existing "${key_args[@]}"
contains '-ai-import=key-init-check' "$log"
[[ ! -e "$key" ]] || fail 'initialized authority was given a new key'
FAKE_KEY_STATE=error expect_failure ai-managed-key-init-existing "${key_args[@]}"
[[ ! -e "$key" ]] || fail 'database failure generated a key'
expect_failure ai-up "${key_args[@]}"
[[ ! -e "$key" ]] || fail 'ordinary AI startup generated a key'
expect_success ai-up CHECK=1 INIT_KEY=1 "${key_args[@]}"
absent '-ai-import=key-init-check' "$log"
[[ ! -e "$key" ]] || fail 'CHECK generated a key'
expect_success ai-up INIT_KEY=1 "${key_args[@]}"
contains '-ai-import=key-init-check' "$log"
[[ -s "$key" && $(stat -c %a "$key") == 444 ]] || fail 'first enable did not initialize valid key'
key_hash=$(sha256sum <"$key")
FAKE_KEY_STATE=error expect_success ai-up INIT_KEY=1 "${key_args[@]}"
absent '-ai-import=key-init-check' "$log"
[[ $(sha256sum <"$key") == "$key_hash" ]] || fail 'first enable replaced existing key'
expect_failure up INIT_KEY=1 "${key_args[@]}"
[[ ! -s "$log" ]] || fail 'invalid INIT_KEY invocation contacted engine'
[[ $(digest) == "$before" ]] || fail 'a credential changed'
printf '%s\n' 'runtime-startup: all orchestration checks passed (fake engine; no containers started)'
