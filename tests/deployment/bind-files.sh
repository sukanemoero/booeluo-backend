#!/usr/bin/env bash
# Host-only: emulate SELinux labels without modifying the checkout or host.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SCRIPT="$ROOT/deploy/bind-files.sh"
TMP=$(mktemp -d)
trap 'rm -rf -- "$TMP"' EXIT
mkdir "$TMP/bin" "$TMP/project"
cd "$TMP/project"
mkdir -p deploy/nats deploy/postgres deploy/config deploy/secrets/ai deploy/secrets/ai-managed testdata/fixtures deploy/clamav
for f in clamd.conf freshclam.conf reload-after-update.sh; do printf 'config\n' > "deploy/clamav/$f"; done
printf 'config\n' > deploy/nats/nats-server.conf
printf 'provision\n' > deploy/postgres/provision.sh
printf 'provider\n' > deploy/config/providers.yaml
printf 'private-fixture-value\n' > deploy/secrets/ai/key
printf 'private-fixture-value\n' > deploy/secrets/ai-managed/master.key
printf 'external\n' > "$TMP/external.conf"
export PATH="$TMP/bin:$PATH" LABEL_LOG="$TMP/labels" MODEL="$TMP/model.json"
export SELINUX_STATE=Enforcing CONTAINER_ENGINE=podman
unset BOOELUO_SELINUX_SUDO CONTAINER_HOST CONTAINER_CONNECTION DOCKER_CONTEXT DOCKER_HOST
export REAL_STAT=$(command -v stat)
cat >"$TMP/bin/getenforce" <<'SH'
#!/bin/sh
printf '%s\n' "$SELINUX_STATE"
SH
cat >"$TMP/bin/stat" <<'SH'
#!/bin/sh
if [ "$1" = -c ] && [ "$2" = %C ]; then
  if grep -Fxq -- "$4" "$LABEL_LOG" 2>/dev/null; then
    echo 'unconfined_u:object_r:container_file_t:s0'
  else echo 'unconfined_u:object_r:user_home_t:s0'; fi
else exec "$REAL_STAT" "$@"; fi
SH
cat >"$TMP/bin/chcon" <<'SH'
#!/bin/sh
[ "$1 $2 $3 $4 $5 $6" = '-h -t container_file_t -l s0 --' ] || exit 42
[ "${FAIL_LABEL:-0}" = 0 ] || exit 1
[ "${NO_LABEL:-0}" = 0 ] || exit 0
printf '%s\n' "$7" >>"$LABEL_LOG"
SH
cat >"$TMP/bin/sudo" <<'SH'
#!/bin/sh
[ "$1" = chcon ] || exit 42
exec "$@"
SH
cat >"$TMP/bin/fake-compose" <<'SH'
#!/bin/sh
[ "$*" = 'config --format json' ] || exit 42
[ "${FAIL_MODEL:-0}" = 0 ] || exit 1
cat "$MODEL"
SH
chmod +x "$TMP/bin/"*
jq -n --arg root "$PWD" --arg external "$TMP/external.conf" '
 def bind($s;$t): {type:"bind",source:$s,target:$t,read_only:true,bind:{create_host_path:false,selinux:"z"}};
 {services:{
  clamav:{volumes:[bind($root+"/deploy/clamav/clamd.conf";"/etc/clamav/clamd.conf"),bind($root+"/deploy/clamav/freshclam.conf";"/etc/clamav/freshclam.conf"),bind($root+"/deploy/clamav/reload-after-update.sh";"/etc/clamav/reload-after-update.sh")]},
  nats:{volumes:[(bind($root+"/deploy/nats/nats-server.conf";"/etc/nats/booeluo/nats-server.conf")|del(.bind.selinux))]},
  "db-provision":{volumes:[bind($root+"/deploy/postgres";"/opt/booeluo/provision")]},
  api:{volumes:[bind($root+"/deploy/config/providers.yaml";"/etc/booeluo/providers.yaml"),bind($root+"/deploy/secrets/ai";"/run/secrets/ai"),bind($external;"/custom")]},
  importer:{volumes:[bind($root+"/deploy/config/providers.yaml";"/etc/booeluo/import/providers.yaml"),bind($root+"/deploy/secrets/ai-managed";"/run/secrets/ai-managed")]},
  external:{volumes:[bind($external;"/etc/booeluo/import/providers.yaml"),bind($external;"/etc/nats/booeluo/nats-server.conf"),(bind($root+"/deploy/nats/nats-server.conf";"/ignored")|.read_only=false)]}
 },environment:{secret:"private-fixture-value"}}' >"$MODEL"
run() { bash "$SCRIPT" "$@" -- fake-compose; }
bad() { if run "$@" >"$TMP/error" 2>&1; then echo "unexpected success: $*" >&2; exit 1; fi; }
SELINUX_STATE=Disabled FAIL_MODEL=1 run
[ ! -e "$LABEL_LOG" ]
run nats db-provision
[ "$(wc -l <"$LABEL_LOG")" = 3 ]
grep -Fxq "$PWD/deploy/nats/nats-server.conf" "$LABEL_LOG"
grep -Fxq "$PWD/deploy/postgres/provision.sh" "$LABEL_LOG"
if grep -q providers.yaml "$LABEL_LOG"; then echo 'unexpected label or private content' >&2; exit 1; fi
run nats db-provision
[ "$(wc -l <"$LABEL_LOG")" = 3 ]
# Importer-only mounts must work on an unlabelled fresh checkout, without a
# legacy ai-check ever having mounted providers.yaml.
run importer
grep -Fxq "$PWD/deploy/config/providers.yaml" "$LABEL_LOG"
grep -Fxq "$PWD/deploy/secrets/ai-managed" "$LABEL_LOG"
grep -Fxq "$PWD/deploy/secrets/ai-managed/master.key" "$LABEL_LOG"
[ "$(wc -l <"$LABEL_LOG")" = 6 ]
run importer
[ "$(wc -l <"$LABEL_LOG")" = 6 ]
# Reboot/replaced-file regression: every built-in ClamAV bind is prepared
# before scanner startup, with the actual bad label and path diagnosed.
run clamav >"$TMP/clamav-output" 2>&1
for f in clamd.conf freshclam.conf reload-after-update.sh; do
  grep -Fxq "$PWD/deploy/clamav/$f" "$LABEL_LOG"
  grep -Fq "SELinux context mismatch for $PWD/deploy/clamav/$f" "$TMP/clamav-output"
done
grep -Fq 'found unconfined_u:object_r:user_home_t:s0; expected container_file_t:s0' "$TMP/clamav-output"
[ "$(wc -l <"$LABEL_LOG")" = 9 ]
run clamav
[ "$(wc -l <"$LABEL_LOG")" = 9 ]
run >"$TMP/output" 2>&1
grep -Fxq "$PWD/deploy/secrets/ai/key" "$LABEL_LOG"
if grep -Fxq "$TMP/external.conf" "$LABEL_LOG"; then echo 'unexpected label or private content' >&2; exit 1; fi
if grep -Fq 'private-fixture-value' "$TMP/output"; then echo 'unexpected label or private content' >&2; exit 1; fi
grep -Fq 'custom source' "$TMP/output"
bad missing-service
grep -Fq 'selected service missing' "$TMP/error"
: >"$LABEL_LOG"
FAIL_MODEL=1 bad nats
[ ! -s "$LABEL_LOG" ]
FAIL_LABEL=1 bad nats
grep -Fq 'keep Enforcing' "$TMP/error"
NO_LABEL=1 bad nats
grep -Fq 'unexpected label' "$TMP/error"
BOOELUO_SELINUX_SUDO=1 run nats
grep -Fxq "$PWD/deploy/nats/nats-server.conf" "$LABEL_LOG"
: >"$LABEL_LOG"
ln -s "$TMP/external.conf" deploy/postgres/link
bad db-provision
[ ! -s "$LABEL_LOG" ]
grep -Fq 'symlink' "$TMP/error"
rm -f -- deploy/postgres/link
ln deploy/postgres/provision.sh "$TMP/hardlink"
bad db-provision
[ ! -s "$LABEL_LOG" ]
grep -Fq 'multiply-linked' "$TMP/error"
rm -f -- "$TMP/hardlink"
mv deploy/nats/nats-server.conf deploy/nats/saved
ln -s "$TMP/external.conf" deploy/nats/nats-server.conf
bad nats
[ ! -s "$LABEL_LOG" ]
grep -Fq 'symlink' "$TMP/error"
rm -f -- deploy/nats/nats-server.conf
bad nats
grep -Fq 'missing bind source' "$TMP/error"
CONTAINER_ENGINE=docker DOCKER_HOST=tcp://remote:2375 bad nats
grep -Fq 'non-local Docker context' "$TMP/error"
if grep -Fq 'private-fixture-value' "$TMP/error"; then echo 'unexpected label or private content' >&2; exit 1; fi
echo 'bind-files: PASS (selected model, idempotency, scoped relabel, failure, sudo, symlink/hardlink, remote)'
