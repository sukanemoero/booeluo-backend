#!/usr/bin/env bash
# Host-only deterministic test, including a simulated SELinux label provider.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SCRIPT="$ROOT/deploy/secret-files.sh"
TMP=$(mktemp -d)
trap 'rm -rf -- "$TMP"' EXIT
mkdir "$TMP/bin"
export PATH="$TMP/bin:$PATH" LABEL_LOG="$TMP/labels" SELINUX_STATE=Disabled
unset BOOELUO_SELINUX_SUDO
cat >"$TMP/bin/getenforce" <<'SH'
#!/bin/sh
printf '%s\n' "$SELINUX_STATE"
SH
# Simulate stat %C and chcon; delegate ordinary stat to GNU stat.
REAL_STAT=$(command -v stat)
export REAL_STAT
cat >"$TMP/bin/stat" <<'SH'
#!/bin/sh
if [ "$1" = -c ] && [ "$2" = %C ]; then
  if grep -Fxq -- "$4" "$LABEL_LOG" 2>/dev/null; then
    echo 'unconfined_u:object_r:container_file_t:s0'
  else echo 'unconfined_u:object_r:user_tmp_t:s0'; fi
else exec "$REAL_STAT" "$@"; fi
SH
cat >"$TMP/bin/chcon" <<'SH'
#!/bin/sh
[ "$1 $2 $3 $4 $5 $6" = '-h -t container_file_t -l s0 --' ] || exit 42
[ "${FAIL_LABEL:-0}" = 0 ] || exit 1
printf '%s\n' "$7" >>"$LABEL_LOG"
SH
chmod +x "$TMP/bin/"*
D="$TMP/secrets"
bash "$SCRIPT" init "$D" postgres_password nats_password moebooru_secret_key_base moebooru_service_api_key
[ "$(stat -c %a "$D")" = 700 ]
[ "$(stat -c %a "$D/postgres_password")" = 644 ]
[ "$(wc -c <"$D/postgres_password")" = 49 ]
[ "$(wc -c <"$D/moebooru_secret_key_base")" = 129 ]
[ "$(wc -c <"$D/moebooru_service_api_key")" = 44 ]
before=$(sha256sum "$D/postgres_password")
bash "$SCRIPT" init "$D" postgres_password
[ "$(sha256sum "$D/postgres_password")" = "$before" ]
[ ! -e "$LABEL_LOG" ]
export SELINUX_STATE=Enforcing
bash "$SCRIPT" prepare "$D" postgres_password nats_password
[ "$(wc -l <"$LABEL_LOG")" = 2 ]
bash "$SCRIPT" prepare "$D" postgres_password nats_password
[ "$(wc -l <"$LABEL_LOG")" = 2 ]
[ "$(sha256sum "$D/postgres_password")" = "$before" ]
# A moved/replaced credential loses its label; next prepare rechecks it.
: >"$LABEL_LOG"
FAIL_LABEL=1 bash "$SCRIPT" prepare "$D" postgres_password >"$TMP/error" 2>&1 && exit 1
grep -q 'keep Enforcing' "$TMP/error"
[ "$(sha256sum "$D/postgres_password")" = "$before" ]
chmod 600 "$D/postgres_password"
bash "$SCRIPT" init "$D" postgres_password >"$TMP/error" 2>&1 && exit 1
grep -q 'chmod 644' "$TMP/error"
[ "$(stat -c %a "$D/postgres_password")" = 600 ]
chmod 644 "$D/postgres_password"
ln -s "$D/postgres_password" "$D/link"
bash "$SCRIPT" prepare "$D" link >"$TMP/error" 2>&1 && exit 1
ln "$D/postgres_password" "$D/hardlink"
bash "$SCRIPT" prepare "$D" postgres_password >"$TMP/error" 2>&1 && exit 1
grep -q 'multiply-linked' "$TMP/error"
rm -f -- "$D/hardlink"
bash "$SCRIPT" prepare-existing "$D" missing
bash "$SCRIPT" prepare "$D" missing >"$TMP/error" 2>&1 && exit 1
[ ! -e "$D/missing" ]
export SELINUX_STATE=Disabled
bash "$SCRIPT" init "$D" api_client_token & a=$!
bash "$SCRIPT" init "$D" api_client_token & b=$!
wait "$a"; wait "$b"
[ "$(wc -c <"$D/api_client_token")" = 49 ]
[ -z "$(find "$D" -name '.secret.*' -print)" ]
# No secret values are printed in errors.
! grep -Fq -- "$(cat "$D/postgres_password")" "$TMP/error"
echo 'secret-files: PASS (DAC, add-only, simulated SELinux, symlink/hardlink, concurrency)'
