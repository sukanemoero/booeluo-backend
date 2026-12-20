#!/usr/bin/env bash
# Exercise exact image selection and fail-before-pull behavior without a daemon.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf -- "$TMP"' EXIT
export MODEL="$TMP/model" LOG="$TMP/log"
cat >"$TMP/engine" <<'FAKE'
#!/usr/bin/env bash
set -eu
case "$*" in
  'compose config --format json') cat "$MODEL";;
  'pull '*) printf '%s\n' "$2" >>"$LOG"; [[ ${FAIL_PULL:-0} == 0 ]];;
  *) exit 99;;
esac
FAKE
chmod +x "$TMP/engine"
pin=$(printf 'a%.0s' {1..64})
pg="docker.io/pgvector/pgvector:pg18@sha256:$pin"
nats="docker.io/library/nats:2@sha256:$pin"
clam="docker.io/clamav/clamav@sha256:$pin"
caddy="docker.io/library/caddy@sha256:$pin"
jq -n --arg pg "$pg" --arg nats "$nats" --arg clam "$clam" --arg caddy "$caddy" '{services:{postgres:{image:$pg},"postgres-booru":{image:$pg},nats:{image:$nats},clamav:{image:$clam},ingress:{image:$caddy},api:{image:"localhost/booeluo/api",build:{}},moebooru:{image:"localhost/booeluo/moebooru",pull_policy:"never"}}}' >"$MODEL"
cp "$MODEL" "$TMP/good"
run() { bash "$ROOT/deploy/sync-images.sh" "$1" "$TMP/engine" "$2" -- "$TMP/engine" compose; }
reject() { if run "$@" >"$TMP/out" 2>&1; then echo 'unexpected success' >&2; exit 1; fi; }
: >"$LOG"
run plan bundled >"$TMP/out"
[[ ! -s $LOG ]]
grep -Fq "$clam" "$TMP/out"
run pull bundled-postgres,bundled-postgres-booru,bundled-nats
[[ $(wc -l <"$LOG") == 4 ]]
for image in "$pg" "$nats" "$clam" "$caddy"; do grep -Fxq "$image" "$LOG"; done
: >"$LOG"
run pull ''
[[ $(wc -l <"$LOG") == 2 ]]
for image in "$clam" "$caddy"; do grep -Fxq "$image" "$LOG"; done
: >"$LOG"
jq '.services.clamav.image="docker.io/clamav/clamav:latest"' "$TMP/good" >"$MODEL"
reject pull bundled
[[ ! -s $LOG ]]
jq 'del(.services.clamav)' "$TMP/good" >"$MODEL"
reject pull bundled
[[ ! -s $LOG ]]
jq '.services.postgres.pull_policy="never"' "$TMP/good" >"$MODEL"
reject pull bundled
[[ ! -s $LOG ]]
cp "$TMP/good" "$MODEL"
FAIL_PULL=1 reject pull bundled
[[ $(wc -l <"$LOG") == 1 ]]
echo 'sync-images: PASS (read-only plan, recorded topology, deduplication, pinned references, fail-before-pull, bounded failure)'
