#!/usr/bin/env bash
# Exercise the public lifecycle commands and real guard without a daemon.
set -euo pipefail
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/booeluo-lifecycle-unit.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
cd "$work"
mkdir deploy secrets
cp -R "$root/deploy/caddy" deploy/caddy
cp "$root/deploy/lifecycle.mk" "$root/deploy/lifecycle-guard.sh" "$root/deploy/secret-files.sh" "$root/deploy/deployment-check.mk" "$root/deploy/deployment-check.sh" "$root/deploy/lifecycle-control.sh" "$root/deploy/compose-model.sh" "$root/deploy/sync-images.sh" "$root/deploy/ai-managed-key-check.sh" "$root/deploy/install-lifecycle.sh" deploy/
cp "$root/go.mod" "$root/go.sum" "$root/Dockerfile" .
chmod 700 secrets
for n in postgres_password postgres_migrator_password postgres_app_password nats_password api_admin_token api_client_token moebooru_service_api_key moebooru_owner_password; do
  printf 'test-%s\n' "$n" >"secrets/$n"; chmod 644 "secrets/$n"
done
export FAKE_LOG=$work/log FAKE_MODEL=$work/model.json
cat > engine <<'FAKE'
#!/usr/bin/env bash
set -eu
case "$1" in version|info) exit 0;; esac
case " $* " in
  *" version "*|*" config --quiet "*) exit 0;;
  *" up --help "*) printf '%s\n' '  --wait   Wait' '  --wait-timeout int'; exit 0;;
esac
printf 'engine %s\n' "$*" >> "$FAKE_LOG"
case "$*" in
  'compose config --format json') cat "$FAKE_MODEL" ;;
  'compose ps -q ingress') exit 0 ;;
  'compose exec -T ingress cat /run/caddy/transport') printf 'http\n\n' ;;
  'compose port ingress 8080') printf '127.0.0.1:8080\n' ;;
  'compose exec -T ingress wget -q -O /dev/null http://127.0.0.1:2019/config/') exit 0 ;;
  'volume ls --format {{.Name}}') printf '%s' "${FAKE_VOLUME_NAMES:-}" ;;
  'volume inspect '*) [[ "${FAKE_MISSING_VOLUME:-}" != "$3" ]] ;;
  'ps -a -q --filter '*|'volume ls -q --filter '*|'network ls -q --filter '*) [[ "${FAKE_INSPECT_ERROR:-0}" == 0 ]] || exit 125; printf '%s' "${FAKE_RESOURCES:-}" ;;
  'pull '*) [[ "${FAKE_PULL_FAIL:-0}" == 0 ]] ;;
  'compose stop --timeout 60 '*) [[ "${FAKE_STOP_FAIL:-0}" == 0 ]] ;;
  'compose down --timeout 60'|'compose build '*|'compose ps -a'|'compose logs '*|'compose exec -T '*) ;;
  *) exit 99 ;;
esac
FAKE
chmod 700 engine
cat > Makefile <<'MAKE'
CONTAINER_ENGINE := $(CURDIR)/engine
BOOTSTRAP_STATE := $(CURDIR)/state
SECRETS_DIR := $(CURDIR)/secrets
RECORDED_PROFILES := $(shell if test -f state; then sed -n 's/^profiles=//p' state; fi)
COMPOSE_PROFILES := $(RECORDED_PROFILES)
BOORU_DB_SERVER ?= postgres
BOORU_COMPOSE = $(CONTAINER_ENGINE) compose
COMPOSE = $(CONTAINER_ENGINE) compose
SECRET_FILES = bash deploy/secret-files.sh
CORE_REQUIRED_SECRETS = postgres_password postgres_migrator_password postgres_app_password nats_password
DEPLOY_APP_SECRETS = api_admin_token api_client_token moebooru_service_api_key
BOORU_SECRETS = moebooru_service_api_key moebooru_owner_password
comma := ,
IMPORT_AI ?= $(if $(filter install install-plan ai-up,$(MAKECMDGOALS)),auto,0)
AI_CONFIG_HOST := $(CURDIR)/deploy/providers.yaml
INSTALL_VERIFY_TIMEOUT := 0
.PHONY: ai-import-source-check ai-managed-key-init ai-managed-key-check ai-status ai-require-file
ai-import-source-check ai-managed-key-init ai-managed-key-check ai-status ai-require-file:
	@printf 'target %s\n' '$@' >> "$$FAKE_LOG"
.PHONY: bootstrap bootstrap-plan booru-plan application-secrets-init booru-secrets-init booru-image booru-provision core-up booru-up ingestion-up metadata-up ai-up bootstrap-check booru-image-check ingestion-check metadata-check
bootstrap bootstrap-plan booru-plan application-secrets-init booru-secrets-init booru-image booru-provision core-up booru-up ingestion-up metadata-up ai-up bootstrap-check booru-image-check ingestion-check metadata-check:
	@printf 'target %s\n' '$@' >> "$$FAKE_LOG"
	@if [ '$@' = core-up ] || [ '$@' = ai-up ]; then printf 'import %s %s\n' '$@' '$(IMPORT_AI)' >> "$$FAKE_LOG"; fi
	@test "$${FAKE_FAIL_TARGET:-}" != '$@'
	@if [ '$@' = bootstrap ]; then printf 'version=1\nproject=booeluo-lifecycle-unit\nsecrets_dir=%s/secrets\npostgres_instances=1\nnats_instances=1\nprofiles=bundled-postgres,bundled-nats\n' '$(CURDIR)' >state; fi
include deploy/lifecycle.mk
include deploy/deployment-check.mk
MAKE
jq -n --arg root "$PWD" '{name:"booeluo-lifecycle-unit", services:{"moebooru-provision":{volumes:[{target:"/etc/booeluo/config.yaml",source:($root+"/deploy/moebooru/booeluo.booru.compose.yaml")}],environment:{MB_PROVISION_ADMIN_USER:"booeluo_processing"}},"db-provision":{environment:{PROVISION_HOST:"postgres",PROVISION_PORT:"5432",PROVISION_DATABASE:"booeluo_processing",PROVISION_ADMIN_USER:"booeluo_processing",PROVISION_ADOPT_OWNER:""}}},secrets:{booru_db_admin_password:{file:($root+"/secrets/postgres_password")}},volumes:{staging:{name:"booeluo-lifecycle-unit_staging"},"moebooru-data":{name:"booeluo-lifecycle-unit_moebooru-data"}}}' > "$FAKE_MODEL"
# Upstream runtime pins in the fake effective model; local images are built.
pin=$(printf 'a%.0s' {1..64})
jq --arg pin "$pin" '.services += {
  clamav:{image:("docker.io/clamav/clamav@sha256:"+$pin)},
  ingress:{image:("docker.io/library/caddy@sha256:"+$pin),environment:{BOOELUO_INGRESS_TLS:"false"},ports:[{target:8080,published:"8080",host_ip:"127.0.0.1",protocol:"tcp"}]},
  api:{image:"api",ports:[],environment:{BOOELUO_API_PLAIN_HTTP_ONLY:"true"}},
  postgres:{image:("docker.io/pgvector/pgvector@sha256:"+$pin)},
  "postgres-booru":{image:("docker.io/pgvector/pgvector@sha256:"+$pin)},
  nats:{image:("docker.io/library/nats@sha256:"+$pin)}}' "$FAKE_MODEL" >model-with-pins
mv model-with-pins "$FAKE_MODEL"
cp "$FAKE_MODEL" good-model
mk() { make -s --no-print-directory "$@"; }
fail() { echo "lifecycle: $*" >&2; cat log output >&2; exit 1; }
ok() { : >log; mk "$@" >output 2>&1 || fail "unexpected failure: $*"; }
bad() { : >log; if mk "$@" >output 2>&1; then fail "unexpected success: $*"; fi; }
no_targets() { if grep -q '^target ' log; then fail 'a mutating target was reached'; fi; }
seq_targets() { local want=$1; [[ $(sed -n 's/^target //p' log | paste -sd ' ' -) == "$want" ]] || fail 'incorrect target order'; }
reset_fixture_install() { rm -f -- state state.install state.install.lock; }
bad install
no_targets
ok install CHECK=1
seq_targets 'bootstrap-plan booru-plan'
[[ ! -e state && ! -e state.install && ! -e state.install.lock ]] || fail 'CHECK created installation state'
ok install-plan
seq_targets 'bootstrap-plan booru-plan'
[[ ! -e odel ]] || fail 'Compose model escaped private temporary file'
ok cleanup CHECK=1
grep -Fxq 'Project: booeluo-lifecycle-unit' output || fail 'cleanup plan did not read the private Compose model'
grep -Fxq 'Volume: booeluo-lifecycle-unit_staging (review ownership; protected)' output || fail 'cleanup plan omitted staging volume'
[[ ! -e odel ]] || fail 'cleanup plan leaked Compose model into the working directory'
no_targets
! grep -Eq '^engine (compose (down|stop|rm)|volume rm)' log || fail 'cleanup plan changed resources'
FAKE_RESOURCES=occupied bad install INSTALL_CONFIRM=1
no_targets
FAKE_INSPECT_ERROR=1 bad install INSTALL_CONFIRM=1
no_targets
FAKE_VOLUME_NAMES=booeluo-lifecycle-unit_moebooru-data bad install INSTALL_CONFIRM=1
no_targets
bad install INSTALL_CONFIRM=1 POSTGRES_INSTANCES=0
no_targets
jq '.services["moebooru-provision"].environment.BOOELUO_BOORU_POSTGRES_HOST="external.example"' good-model > "$FAKE_MODEL"
bad install INSTALL_CONFIRM=1
no_targets
jq '.volumes.staging.name="some-other-library"' good-model > "$FAKE_MODEL"
bad install INSTALL_CONFIRM=1
no_targets
cp good-model "$FAKE_MODEL"
standard_key=/run/secrets/ai-managed/master.key
ok install-plan AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH="$standard_key"
grep -Fq 'will be initialized create-only' output || fail 'missing normal managed key plan'
[[ ! -e secrets/ai-managed ]] || fail 'read-only plan created key directory'
ok -j4 install INSTALL_CONFIRM=1 AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH="$standard_key"
seq_targets 'bootstrap-plan booru-plan bootstrap application-secrets-init ai-managed-key-init ai-managed-key-check booru-secrets-init booru-image booru-provision core-up booru-up ingestion-up metadata-up ai-up ingestion-check metadata-check ai-status'
[[ $(jq -r .phase state.install) == 10 ]] || fail 'install did not record verified completion'
bad install RESUME=1 CHECK=1 AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH="$standard_key"
reset_fixture_install
mkdir -m 755 secrets/ai-managed
printf 'invalid\n' >secrets/ai-managed/master.key
chmod 444 secrets/ai-managed/master.key
bad install-plan AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH="$standard_key"
no_targets
bad install INSTALL_CONFIRM=1 AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH="$standard_key"
no_targets
rm secrets/ai-managed/master.key
rmdir secrets/ai-managed
bad install-plan AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH=/custom/key
no_targets
ok -j4 install INSTALL_CONFIRM=1 AI_ON=true
seq_targets 'bootstrap-plan booru-plan bootstrap application-secrets-init booru-secrets-init booru-image booru-provision core-up booru-up ingestion-up metadata-up ai-up ingestion-check metadata-check'
reset_fixture_install
bad install INSTALL_CONFIRM=1 IMPORT_AI=1 AI_ON=true AI_MODE=legacy
no_targets
bad install-plan IMPORT_AI=1 AI_ON=true AI_MODE=managed
no_targets
grep -Fq 'requires BOOELUO_AI_MASTER_KEY_FILE' output || fail 'missing master key path diagnostic'
bad install INSTALL_CONFIRM=1 IMPORT_AI=1 AI_ON=true AI_MODE=managed
no_targets
printf 'version: 2\n' > deploy/providers.yaml
ok install CHECK=1 AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH="$standard_key"
seq_targets 'ai-import-source-check bootstrap-plan booru-plan'
grep -Fq 'initial import=1' output || fail 'auto install did not select import'
ok install CHECK=1 IMPORT_AI=0 AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH="$standard_key"
seq_targets 'bootstrap-plan booru-plan'
ok install INSTALL_CONFIRM=1 AI_ON=true AI_MODE=managed AI_MASTER_KEY_PATH="$standard_key"
seq_targets 'ai-import-source-check bootstrap-plan booru-plan bootstrap application-secrets-init ai-managed-key-init ai-managed-key-check booru-secrets-init booru-image booru-provision core-up booru-up ingestion-up metadata-up ai-up ingestion-check metadata-check ai-status'
grep -qx 'import core-up 0' log || fail 'import flag leaked into core startup'
grep -qx 'import ai-up 1' log || fail 'import flag lost before AI startup'
[[ $(jq -r .context.import state.install) == 1 ]] || fail 'journal did not record resolved import policy'
rm deploy/providers.yaml
reset_fixture_install
FAKE_FAIL_TARGET=booru-up bad install INSTALL_CONFIRM=1 AI_ON=true
seq_targets 'bootstrap-plan booru-plan bootstrap application-secrets-init booru-secrets-init booru-image booru-provision core-up booru-up'
[[ $(jq -r .phase state.install) == 5 ]] || fail 'failed start did not retain phase'
bad up
no_targets
bad install RESUME=1 CHECK=1 AI_ON=
! grep -Eq '^target (bootstrap|booru-provision|core-up)$' log || fail 'mismatched resume mutated resources'
FAKE_MISSING_VOLUME=booeluo-lifecycle-unit_staging bad install RESUME=1 CHECK=1 AI_ON=true
grep -Fq 'never create a blank replacement' output || fail 'missing resume volume diagnostic'
! grep -Eq '^target (bootstrap|booru-provision|core-up)$' log || fail 'missing volume resume mutated resources'
journal_hash=$(sha256sum <state.install)
ok install RESUME=1 CHECK=1 AI_ON=true
[[ $(sha256sum <state.install) == "$journal_hash" ]] || fail 'resume CHECK changed journal'
ok install RESUME=1 INSTALL_CONFIRM=1 AI_ON=true
seq_targets 'bootstrap-check bootstrap-plan booru-plan core-up booru-up ingestion-up metadata-up ai-up ingestion-check metadata-check'
[[ $(jq -r .phase state.install) == 10 ]] || fail 'resume did not complete'
reset_fixture_install
printf 'version=1\nproject=booeluo-lifecycle-unit\nsecrets_dir=%s/secrets\nprofiles=bundled-postgres,bundled-nats\n' "$PWD" > state
bad install INSTALL_CONFIRM=1
no_targets
FAKE_MISSING_VOLUME=booeluo-lifecycle-unit_moebooru-data bad up
no_targets
rm secrets/moebooru_owner_password
bad up
[[ ! -e secrets/moebooru_owner_password ]] || fail 'regenerated a credential'
printf 'restored\n' >secrets/moebooru_owner_password; chmod 644 secrets/moebooru_owner_password
ok up AI_ON=true
seq_targets 'bootstrap-check booru-image-check core-up booru-up ingestion-up metadata-up ai-up'
grep -qx 'import ai-up 0' log || fail 'ordinary up enabled automatic import'
ok down
[[ $(tail -n1 log) == 'engine compose down --timeout 60' ]] || fail 'down was not volume-preserving'
ok status
ok down CHECK=1
! grep -Eq 'compose (down|stop)' log || fail 'check-only down changed the project'
ok logs SERVICE=api LOG_TAIL=20
bad logs SERVICE=--follow
ok verify AI_ON=true
seq_targets 'ingestion-check metadata-check'
bad sync
no_targets
! grep -Eq '^engine (pull|compose (build|stop|down))' log || fail 'unconfirmed sync changed the project'
bad sync SYNC_CONFIRM=1 SERVICE=clamav
no_targets
# Reject initial import on updates before any engine operation.
for check in 0 1; do
  for target in redeploy sync upgrade restart; do
    bad "$target" CHECK="$check" SYNC_CONFIRM=1 IMPORT_AI=1
    grep -Fq 'IMPORT_AI=1 is for initial install/up/ai-up, not rebuild/restart/sync.' output || fail 'missing import rejection diagnostic'
    no_targets
    [[ ! -s log ]] || fail 'import rejection reached engine operations'
  done
done
ok sync CHECK=1
grep -Fq 'sync images: plan docker.io/clamav/clamav@sha256:' output || fail 'scanner omitted from sync plan'
! grep -Eq '^engine (pull|compose (build|stop|down))' log || fail 'check-only sync changed the project'
ok sync SYNC_CONFIRM=1
seq_targets 'bootstrap-check booru-image bootstrap-check booru-image-check core-up booru-up ingestion-up metadata-up'
# All pulls and builds finish before downtime, and no new migration runs until
# all old roles have stopped.
[[ $(grep -c '^engine pull ' log) == 4 ]] || fail 'expected four unique bundled image pulls'
grep -q '^engine pull docker.io/clamav/clamav@sha256:' log || fail 'scanner image not pulled'
pull_line=$(grep -n '^engine pull ' log | tail -n1 | cut -d: -f1)
build_line=$(grep -n '^engine compose build ' log | cut -d: -f1)
stop_line=$(grep -n '^engine compose stop --timeout 60 worker-ingestion ' log | cut -d: -f1)
down_line=$(grep -n '^engine compose down --timeout 60$' log | cut -d: -f1)
start_line=$(grep -n '^target core-up$' log | cut -d: -f1)
[[ $pull_line -lt $build_line && $build_line -lt $stop_line && $stop_line -lt $down_line && $down_line -lt $start_line ]] || fail 'sync did not pull/build before quiescing old roles'
FAKE_PULL_FAIL=1 bad sync SYNC_CONFIRM=1
! grep -Eq '^engine compose (build|stop|down)' log || fail 'sync stopped or rebuilt after pull failure'
! grep -q '^target core-up$' log || fail 'sync started new roles after pull failure'
FAKE_STOP_FAIL=1 bad sync SYNC_CONFIRM=1
! grep -q '^target core-up$' log || fail 'sync started new roles after stop failure'
ok upgrade UPGRADE_CONFIRM=1
grep -Fq 'upgrade is deprecated' output || fail 'legacy alias did not explain replacement'
grep -q '^engine pull docker.io/clamav/clamav@sha256:' log || fail 'legacy alias did not sync images'
ok upgrade CHECK=1
! grep -Eq '^engine (pull|compose (build|stop|down))' log || fail 'check-only legacy alias changed the project'
# Project mismatch cannot lead to a down/upgrade on another project.
sed -i 's/project=booeluo-lifecycle-unit/project=other/' state
bad down
! grep -q 'compose down' log || fail 'stopped wrong project'
printf '%s\n' 'lifecycle: guard and orchestration checks passed (no containers started)'
