#!/usr/bin/env bash
# Exercise actual Make expansion and host validation with isolated secrets.
# No engine, database or provider requests.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/bin"
printf '#!/bin/sh\necho Disabled\n' > "$work/bin/getenforce"
chmod 700 "$work/bin/getenforce"
secrets="$work/secrets"
key="$secrets/ai-managed/master.key"
envfile="$work/compose.env"
printf 'BOOELUO_AI_MODE=managed\nBOOELUO_AI_MASTER_KEY_FILE=/run/secrets/ai-managed/master.key\n' > "$envfile"
mk() {
  env -i PATH="$work/bin:$PATH" HOME="${HOME:-$work}" \
    BOOELUO_SECRETS_DIR="$secrets" \
    make -s --no-print-directory "DOTENV_FILE=$envfile" "$@"
}
reject() {
  if mk ai-managed-key-check "$@" > "$work/error" 2>&1; then
    echo 'ai-managed-key: unexpected successful validation' >&2
    exit 1
  fi
}
reject
mk ai-managed-key-check BOOELUO_AI_MASTER_KEY_FILE=
bash deploy/ai-managed-key-check.sh "$secrets/ai-managed" /run/secrets/ai-managed/master.key fresh-plan
[[ ! -e "$secrets" ]]
mk ai-managed-key-init
[[ -s "$key" && $(stat -c %a "$key") == 444 && $(stat -c %s "$key") == 45 ]]
[[ $(stat -c %a "$secrets") == 700 ]]
mk ai-managed-key-check
cp -- "$key" "$work/original"
mk ai-managed-key-init
cmp -s "$key" "$work/original"
[[ -z "$(find "$secrets/ai-managed" -name '.key.*' -print)" ]]
chmod 600 "$key"
reject
chmod 444 "$key"
# Only modify this isolated fixture. A malformed existing key is never replaced.
chmod 644 "$key"
printf 'invalid\n' > "$key"
chmod 444 "$key"
reject
if mk ai-managed-key-init > "$work/error" 2>&1; then echo 'invalid existing key accepted by initializer' >&2; exit 1; fi
reject
if bash deploy/ai-managed-key-check.sh "$secrets/ai-managed" /run/secrets/ai-managed/master.key fresh-plan; then echo 'invalid existing key accepted by fresh plan' >&2; exit 1; fi
# A symlink is not a valid built-in key source.
rm -f -- "$key"
ln -s "$work/original" "$key"
reject
rm -f -- "$key"
cp -- "$work/original" "$key"
chmod 444 "$key"
mk ai-managed-key-check
mk ai-managed-key-check BOOELUO_AI_MODE=legacy
echo 'ai-managed-key: PASS (initialization, no overwrite, missing/invalid key, permissions, keyless mode)'
