#!/usr/bin/env bash
# Test Make orchestration without a daemon or a real Compose project.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
root=$PWD
work=$(mktemp -d "${TMPDIR:-/tmp}/booeluo-core-startup.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
# Do not inspect/relabel the real host in orchestration-only tests.
printf '#!/bin/sh\necho Disabled\n' > "$work/getenforce"
chmod 700 "$work/getenforce"
export PATH="$work:$PATH"
secrets=$work/secrets
state=$work/state
log=$work/engine.log
out=$work/output
engine=$work/fake-engine
bootstrap=$work/fake-bootstrap
mkdir -m 700 "$secrets"
: > "$log"
: > "$work/compose.env"

cat > "$engine" <<'FAKE'
#!/usr/bin/env bash
set -eu
# Read-only diagnostics are covered by deployment-check.sh; preserve the
# operation log below for the original mutation/order assertions.
case "$1" in version|info) exit 0;; esac
case " $* " in
  *" config --format json "*) printf '%s\n' '{"name":"booeluo-core-unit","services":{"api":{"environment":{"BOOELUO_API_PLAIN_HTTP_ONLY":"true"}},"ingress":{"environment":{"BOOELUO_INGRESS_TLS":"false"},"ports":[{"target":8080,"published":"8080","host_ip":"127.0.0.1","protocol":"tcp"}]}}}'; exit 0;;
  *" ps -q ingress "*) exit 0;;
  *" version "*|*" config --quiet "*|*" ps -a "*) exit 0;;
  *" up --help "*) printf '%s\n' '  --wait   Wait' '  --wait-timeout int'; exit 0;;
esac
printf '%s\n' "$*" >> "$FAKE_LOG"
case "$1" in
  image) [[ "${FAKE_IMAGE:-present}" == present ]]; exit ;;
  compose) shift ;;
  *) exit 99 ;;
esac
for arg in "$@"; do
  case "$arg" in
    ps)
      case "${FAKE_PG:-running}" in
        running) printf 'fake-postgres-id\n' ;;
        stopped) ;;
        error) exit 125 ;;
        *) exit 99 ;;
      esac
      exit 0 ;;
    run) [[ "${FAKE_CHECK:-ok}" == ok ]] || { echo 'FAILED: fake role check' >&2; exit 3; }; exit 0 ;;
    up|stop) exit 0 ;;
  esac
done
exit 99
FAKE
cat > "$bootstrap" <<'FAKE'
#!/bin/sh
printf 'bootstrap %s\n' "$*" >> "$FAKE_LOG"
[ "${FAKE_BOOTSTRAP:-ok}" = ok ]
FAKE
chmod 700 "$engine" "$bootstrap"

# Never inherit the operator's Compose, provider, state or secret settings.
mk() {
  env -i PATH="$PATH" HOME="${HOME:-$work}" \
    FAKE_LOG="$log" FAKE_PG="${FAKE_PG:-running}" \
    FAKE_CHECK="${FAKE_CHECK:-ok}" FAKE_IMAGE="${FAKE_IMAGE:-present}" \
    FAKE_BOOTSTRAP="${FAKE_BOOTSTRAP:-ok}" \
    BOOELUO_SECRETS_DIR="$secrets" BOOELUO_BOOTSTRAP_STATE="$state" \
    BOOELUO_AI_ENABLED=false COMPOSE_PROJECT_NAME=booeluo-core-unit \
    make -s --no-print-directory -C "$root" \
    "CONTAINER_ENGINE=$engine" "COMPOSE=$engine compose -f deploy/compose.yaml" \
    "BOOTSTRAP=$bootstrap" "DOTENV_FILE=$work/compose.env" "$@"
}
fail() { echo "core-startup: $*" >&2; cat "$out" "$log" >&2; exit 1; }
expect_failure() { if mk "$@" > "$out" 2>&1; then fail "unexpected success: $*"; fi; }
expect_success() { mk "$@" > "$out" 2>&1 || fail "unexpected failure: $*"; }
contains() { grep -Fq -- "$1" "$2" || fail "missing '$1' in $2"; }
no_up() { if grep -Eq '(^| )up ' "$log"; then fail 'unexpected Compose up'; fi; }
put() { printf 'fixture-%s\n' "$1" > "$secrets/$1"; chmod 644 "$secrets/$1"; }

# A fresh or missing credential must fail before contacting the engine.
expect_failure compose-up
contains 'make bootstrap' "$out"
[[ ! -s "$log" && ! -e "$secrets/postgres_password" ]] || fail 'fresh startup generated a database password or contacted the engine'
for name in postgres_password postgres_migrator_password postgres_app_password; do put "$name"; done
expect_failure compose-up
contains 'nats_password' "$out"
[[ ! -s "$log" && ! -e "$secrets/nats_password" ]] || fail 'missing broker password was regenerated'
put nats_password
before=$(sha256sum "$secrets"/*_password)

# No unrecorded, stopped local database is initialized by compose-up.
FAKE_PG=stopped expect_failure compose-up
contains 'no local PostgreSQL topology is recorded' "$out"
no_up
: > "$log"
FAKE_PG=error expect_failure compose-up
contains 'cannot inspect postgres' "$out"
no_up
: > "$log"
FAKE_CHECK=bad expect_failure compose-up
contains 'the Processing database roles are not provisioned' "$out"
no_up
: > "$log"
expect_success -j4 compose-up
contains 'run --rm --no-deps -T db-provision check' "$log"
contains 'up -d --build --wait' "$log"
[[ $(wc -l < "$log") == 4 ]] || fail 'expected ps, read-only role check, semantic stop, then up'
[[ $(sed -n '1p' "$log") == *' ps --status running -q postgres' && $(sed -n '2p' "$log") == *'db-provision check' && $(sed -n '3p' "$log") == *'stop worker-attributes worker-vision' && $(sed -n '4p' "$log") == *'up -d --build --wait --wait-timeout 300' ]] || fail 'incorrect running-stack start order'
[[ $(sha256sum "$secrets"/*_password) == "$before" ]] || fail 'existing credential changed'

# A recorded topology is checked before any new secret or container.
printf 'profiles=bundled-postgres,bundled-nats\npostgres_instances=1\n' > "$state"
: > "$log"
FAKE_BOOTSTRAP=bad expect_failure -j4 compose-up
[[ $(cat "$log") == 'bootstrap check' ]] || fail 'refused topology contacted another service'
: > "$log"
FAKE_PG=stopped expect_success -j4 compose-up
[[ $(wc -l < "$log") == 6 ]] || fail 'expected topology, ps, postgres up, check, semantic stop, app up'
[[ $(sed -n '1p' "$log") == 'bootstrap check' && $(sed -n '2p' "$log") == *' ps --status running -q postgres' && $(sed -n '3p' "$log") == *'up -d --wait --wait-timeout 180 postgres' && $(sed -n '4p' "$log") == *'db-provision check' && $(sed -n '5p' "$log") == *'stop worker-attributes worker-vision' && $(sed -n '6p' "$log") == *'up -d --build --wait --wait-timeout 300' ]] || fail 'incorrect recorded-stack restart order'
[[ $(sha256sum "$secrets"/*_password) == "$before" ]] || fail 'restart changed a credential'

# External PostgreSQL does not require or create an administrator password.
# Only files in this disposable test directory are removed.
rm -- "$state" "$secrets/postgres_password"
: > "$log"
expect_success compose-up COMPOSE_PROFILES=
[[ ! -e "$secrets/postgres_password" && $(wc -l < "$log") == 2 ]] || fail 'external startup contacted local postgres or generated admin credentials'
contains 'up -d --build --wait' "$log"

# Docker and Podman builds must use the same configured tag as Compose.
printf 'BOOELUO_MOEBOORU_IMAGE_TAG=core-test\nBOOELUO_MOEBOORU_HOST_PORT=18300\n' > "$work/compose.env"
expect_success -n booru-image CONTAINER_ENGINE=docker
contains 'docker buildx build --load --platform linux/amd64' "$out"
contains 'localhost/booeluo/moebooru:core-test' "$out"
expect_success -n booru-image CONTAINER_ENGINE=podman
contains 'podman build --platform linux/amd64' "$out"
expect_success -n booru-up CONTAINER_ENGINE=docker
contains "BOOELUO_MOEBOORU_IMAGE_TAG='core-test'" "$out"
contains "BOOELUO_MOEBOORU_HOST_PORT='18300'" "$out"
contains 'deploy/moebooru/compose.publish.yaml' "$out"
expect_success -n booru-image CONTAINER_ENGINE=docker BOOELUO_MOEBOORU_IMAGE_TAG=override
contains 'localhost/booeluo/moebooru:override' "$out"
: > "$log"
FAKE_IMAGE=missing expect_failure booru-up
contains 'required local image' "$out"
no_up

printf '%s\n' 'core-startup: all orchestration checks passed (fake engine; no containers started)'
