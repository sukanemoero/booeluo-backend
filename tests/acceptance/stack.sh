#!/usr/bin/env bash
# Acceptance stack runner: starts deploy/compose.yaml as an isolated,
# clearly named test project, runs the end-to-end check (fixture job and
# staged upload over HTTP, REST + SSE, vector determinism), restarts the
# stack and checks again, and tears the project down.
#
#   BOOELUO_ACC_PROJECT=booeluo-acc-mytest tests/acceptance/stack.sh run
#   tests/acceptance/stack.sh up | e2e | restart | status | logs | down
#
# Safety:
#   - BOOELUO_ACC_PROJECT is required and must match
#     ^booeluo-acc-[a-z0-9][a-z0-9-]{0,40}$; the default project "booeluo"
#     (and anything else) is refused.
#   - Containers, networks and volumes are scoped to that project; `down`
#     runs `compose -p <project> down -v`, which removes only the volumes of
#     that project.
#   - Secrets are test-only random values in a per-project state directory
#     (BOOELUO_ACC_STATE_DIR, default ${TMPDIR:-/tmp}/booeluo-acc/<project>);
#     deploy/secrets/ is never read or written.
#   - Images are built with their own tag (BOOELUO_ACC_IMAGE_TAG, default
#     0.1.0-p0-acc), so the development images are not replaced.
#   - BOOELUO_* variables of the calling shell (other than BOOELUO_ACC_*)
#     are ignored, so a developer's overrides cannot leak into the test.
#
# Modes (BOOELUO_ACC_MODE):
#   normal    (default) the usual environment: Compose service DNS and
#             health checks run by the engine; `up --wait` waits for every
#             role to be healthy. Ports are published on 127.0.0.1.
#   isolated  for engines without container DNS or health check scheduling
#             (e.g. rootless Podman without a systemd user session): adds
#             tests/acceptance/compose.isolated.yaml (host networking,
#             loopback ports, no engine health checks) and starts the stack
#             in phases, running the health check commands itself.
#
# Other settings:
#   BOOELUO_ACC_COMPOSE    compose command (default "podman compose"; e.g.
#                          "docker compose", or "docker-compose" with DOCKER_HOST)
#   BOOELUO_ACC_API_PORT   (default 18090)  BOOELUO_ACC_PG_PORT (default 55450)
#   BOOELUO_ACC_NATS_PORT  (default 54240)  BOOELUO_ACC_NATS_MON_PORT (isolated, default 54241)
#   BOOELUO_ACC_BUILD=0    skip building the images (they must exist with the tag)
#   BOOELUO_ACC_KEEP=1     `run` leaves the project up for inspection
#   BOOELUO_ACC_IDLE       idle time before the first submission (default 20s)
set -euo pipefail

die() { echo "stack.sh: $*" >&2; exit 2; }
log() { echo "stack.sh: $*" >&2; }

PROJECT=${BOOELUO_ACC_PROJECT:-}
[[ "$PROJECT" =~ ^booeluo-acc-[a-z0-9][a-z0-9-]{0,40}$ ]] ||
  die "BOOELUO_ACC_PROJECT must be set to a test project name matching ^booeluo-acc-[a-z0-9-]+ (got '${PROJECT}')"
MODE=${BOOELUO_ACC_MODE:-normal}
[[ "$MODE" == normal || "$MODE" == isolated ]] || die "BOOELUO_ACC_MODE must be normal or isolated"
read -r -a COMPOSE <<<"${BOOELUO_ACC_COMPOSE:-podman compose}"
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
STATE=${BOOELUO_ACC_STATE_DIR:-${TMPDIR:-/tmp}/booeluo-acc/$PROJECT}
# Create the state directory private (0700, also for missing parents) and
# make it absolute: dc() runs compose after `cd "$ROOT"`, and the secrets
# directory and env file below are derived from it.
(umask 077 && mkdir -p -- "$STATE/secrets") || die "cannot create state directory $STATE"
chmod 700 -- "$STATE" "$STATE/secrets"
STATE=$(cd -- "$STATE" && pwd) || die "cannot resolve state directory $STATE"
API_PORT=${BOOELUO_ACC_API_PORT:-18090}
PG_PORT=${BOOELUO_ACC_PG_PORT:-55450}
NATS_PORT=${BOOELUO_ACC_NATS_PORT:-54240}
NATS_MON_PORT=${BOOELUO_ACC_NATS_MON_PORT:-54241}
ROLES=(api coordinator outbox worker-embedding)
SECRETS=(postgres_password postgres_migrator_password postgres_app_password nats_jetstream_key api_admin_token api_client_token moebooru_service_api_key)

# Drop the caller's BOOELUO_* overrides (pass-through variables of the
# Compose file), keep only the acceptance settings.
while read -r v; do
  [[ "$v" == BOOELUO_ACC_* ]] || unset "$v"
done < <(compgen -e | grep '^BOOELUO_' || true)

export COMPOSE_PROFILES=bundled
export BOOELUO_ACC_SECRETS_DIR="$STATE/secrets"
export BOOELUO_IMAGE_TAG="${BOOELUO_ACC_IMAGE_TAG:-0.1.0-p0-acc}"
FILES=(-f deploy/compose.yaml -f tests/acceptance/compose.acceptance.yaml)
if [[ "$MODE" == isolated ]]; then
  FILES+=(-f tests/acceptance/compose.isolated.yaml)
  export BOOELUO_ACC_PG_PORT="$PG_PORT" BOOELUO_ACC_NATS_PORT="$NATS_PORT" \
    BOOELUO_ACC_NATS_MON_PORT="$NATS_MON_PORT" BOOELUO_ACC_API_PORT="$API_PORT"
  # Host networking: the role readiness listeners need distinct host ports.
  export BOOELUO_COORDINATOR_HEALTH_ADDRESS="127.0.0.1:$((API_PORT + 101))"
  export BOOELUO_OUTBOX_HEALTH_ADDRESS="127.0.0.1:$((API_PORT + 102))"
  export BOOELUO_WORKER_HEALTH_ADDRESS="127.0.0.1:$((API_PORT + 103))"
else
  export BOOELUO_API_HOST_PORT="$API_PORT" BOOELUO_POSTGRES_HOST_PORT="$PG_PORT" BOOELUO_NATS_HOST_PORT="$NATS_PORT"
fi

# An empty env file replaces .env (the developer's Compose knobs,
# which Compose would otherwise read from the project directory), so the
# test project never picks up local settings.
: >"$STATE/compose.env"
dc() { (cd "$ROOT" && "${COMPOSE[@]}" --env-file "$STATE/compose.env" -p "$PROJECT" "${FILES[@]}" "$@"); }

# wait_for <description> <seconds> <command...>
wait_for() {
  local what=$1 secs=$2
  shift 2
  for ((i = 0; i < secs; i++)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  "$@" || true
  die "timed out after ${secs}s waiting for $what"
}

make_secrets() {
  (umask 077 && mkdir -p -- "$BOOELUO_ACC_SECRETS_DIR")
  chmod 700 -- "$BOOELUO_ACC_SECRETS_DIR"
  for f in "${SECRETS[@]}"; do
    local p="$BOOELUO_ACC_SECRETS_DIR/$f"
    if [[ ! -e "$p" ]]; then
      # Alphanumeric, starting with a letter (NATS variable resolution).
      printf 'acc%s\n' "$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')" >"$p"
      # Readable by the container users (which differ from the host user).
      chmod 644 "$p"
    fi
  done
  bash "$ROOT/deploy/nats-pki.sh" init "$BOOELUO_ACC_SECRETS_DIR"
}

healthcheck_roles() {
  for r in "${ROLES[@]}"; do
    wait_for "$r healthy (/app -healthcheck)" 120 dc exec -T "$r" /app -healthcheck
    log "$r: healthy"
  done
}

cmd_up() {
  make_secrets
  if [[ "${BOOELUO_ACC_BUILD:-1}" != 0 ]]; then
    log "building images (tag $BOOELUO_IMAGE_TAG)"
    dc build
  fi
  # The infrastructure first, then the explicit privileged provisioning of
  # the Processing database roles (db-provision, as `make bootstrap` does on
  # a new volume), then migrate (migration role) and the roles (runtime role).
  if [[ "$MODE" == normal ]]; then
    log "starting project $PROJECT (normal mode, up --wait)"
    dc up -d --wait --wait-timeout 300 postgres nats
    log "provisioning the Processing database roles"
    dc run --rm --no-deps -T db-provision apply
    dc up -d --wait --wait-timeout 300
  else
    log "starting project $PROJECT (isolated mode, phased start)"
    dc up -d postgres nats
    wait_for "PostgreSQL" 120 dc exec -T postgres pg_isready -h 127.0.0.1 -p "$PG_PORT" -U booeluo_processing -d booeluo_processing
    wait_for "NATS JetStream" 60 dc exec -T nats wget -q -O /dev/null "http://127.0.0.1:$NATS_MON_PORT/healthz?js-enabled-only=true"
    log "provisioning the Processing database roles"
    dc run --rm --no-deps -T db-provision apply
    # migrate runs first (the roles depend on its successful exit).
    dc up -d
  fi
  healthcheck_roles
  dc ps -a
}

cmd_e2e() {
  local pw
  pw=$(<"$BOOELUO_ACC_SECRETS_DIR/postgres_password")
  log "running the end-to-end check against http://127.0.0.1:$API_PORT"
  (cd "$ROOT" && BOOELUO_ACC_STACK=1 BOOELUO_ACC_API_URL="http://127.0.0.1:$API_PORT" \
    BOOELUO_ACC_POSTGRES_DSN="postgres://booeluo_processing:$pw@127.0.0.1:$PG_PORT/booeluo_processing?sslmode=disable" \
    BOOELUO_ACC_FIXTURE_DIR="$ROOT/testdata/fixtures" \
    go test -count=1 -v -run '^TestStackEndToEnd$' ./tests/acceptance/)
  # Privilege model of the running stack (tests/dbprivileges): the roles are
  # connected as the runtime role, which has DML only; the migration role
  # owns the schema; neither is a superuser. Provisioning is idempotent.
  log "checking the database privilege model"
  dc run --rm --no-deps -T db-provision check
  local mpw apw base="127.0.0.1:$PG_PORT/booeluo_processing?sslmode=disable"
  mpw=$(<"$BOOELUO_ACC_SECRETS_DIR/postgres_migrator_password")
  apw=$(<"$BOOELUO_ACC_SECRETS_DIR/postgres_app_password")
  (cd "$ROOT" && BOOELUO_DBPRIV_EXPECT_SESSIONS=1 \
    BOOELUO_DBPRIV_ADMIN_DSN="postgres://booeluo_processing:$pw@$base" \
    BOOELUO_DBPRIV_MIGRATOR_DSN="postgres://booeluo_migrator:$mpw@$base" \
    BOOELUO_DBPRIV_APP_DSN="postgres://booeluo_app:$apw@$base" \
    go test -count=1 -v ./tests/dbprivileges/)
}

# restart: stop the roles, run migrate again (repeated setup), start them;
# durable state must survive (checked by the next e2e run).
cmd_restart() {
  log "restarting the roles and re-running migrate"
  dc stop "${ROLES[@]}"
  # Graceful stop (SIGTERM, within stop_grace_period): every role exits 0.
  local states
  states=$(dc ps -a --format '{{.Service}} {{.State}} {{.ExitCode}}' "${ROLES[@]}")
  log "after stop: $(tr '\n' ';' <<<"$states")"
  while read -r svc state code; do
    [[ "$state" == exited && "$code" == 0 ]] || die "$svc did not stop cleanly (state $state, exit code $code)"
  done <<<"$states"
  dc run --rm --no-deps -T migrate
  dc start "${ROLES[@]}"
  healthcheck_roles
}

cmd_down() {
  log "removing project $PROJECT (containers, network, project volumes)"
  dc down -v --remove-orphans --timeout 60
  for f in "${SECRETS[@]}"; do rm -f -- "$BOOELUO_ACC_SECRETS_DIR/$f"; done
  rm -f -- "$STATE/compose.env"
  rmdir -- "$BOOELUO_ACC_SECRETS_DIR" "$STATE" 2>/dev/null || true
}

case "${1:-}" in
up) cmd_up ;;
e2e) cmd_e2e ;;
restart) cmd_restart ;;
status) dc ps -a ;;
logs) dc logs --no-color --tail "${2:-200}" ;;
down) cmd_down ;;
run)
  if [[ "${BOOELUO_ACC_KEEP:-}" != 1 ]]; then trap cmd_down EXIT; fi
  cmd_up
  cmd_e2e
  cmd_restart
  BOOELUO_ACC_IDLE=${BOOELUO_ACC_IDLE:-20s} BOOELUO_ACC_MIN_PRIOR_JOBS=2 cmd_e2e
  log "acceptance stack run passed"
  ;;
*) die "usage: $0 run|up|e2e|restart|status|logs [n]|down" ;;
esac
