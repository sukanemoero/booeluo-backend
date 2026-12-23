#!/usr/bin/env bash
# Collect sanitized container and systemd diagnostics on deployment failure
# before cleanup removes disposable resources. Never prints secrets, private
# keys, tokens, or container environment dumps.
#
# Usage:
#   deploy/collect-diagnostics.sh [PROJECT] [TAIL_LINES]
set -uo pipefail

engine="${CONTAINER_ENGINE:-podman}"
project="${1:-${COMPOSE_PROJECT_NAME:-}}"
tail_lines="${2:-60}"
case "$tail_lines" in ''|*[!0-9]*) tail_lines=60 ;; esac

sanitize() {
  sed -E \
    -e 's/(Bearer[[:space:]]+)[A-Za-z0-9._~+/-]+=*/\1[REDACTED]/gi' \
    -e 's/(password|token|secret|api[_-]?key|jetstream[_-]?key)([[:space:]]*[:=][[:space:]]*)[^[:space:]",}]+/\1\2[REDACTED]/gi' \
    -e '/-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----/,/-----END [A-Z0-9 ]*PRIVATE KEY-----/c\[REDACTED PRIVATE KEY]'
}

echo "=== Sanitized Deployment Diagnostics (engine=$engine project=${project:-<all>}) ==="

if ! command -v "$engine" >/dev/null 2>&1; then
  echo "diagnostics: container engine '$engine' not found"
  exit 0
fi

filter_args=()
if [[ -n "$project" ]]; then
  filter_args=(--filter "label=com.docker.compose.project=$project")
fi

echo "--- Container status ---"
"$engine" ps -a "${filter_args[@]}" --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}' 2>&1 | sanitize || true

echo "--- Networks ---"
"$engine" network ls "${filter_args[@]}" 2>&1 | sanitize || true

echo "--- Volumes ---"
"$engine" volume ls "${filter_args[@]}" 2>&1 | sanitize || true

echo "--- Health and exit status ---"
mapfile -t cids < <("$engine" ps -a -q "${filter_args[@]}" 2>/dev/null || true)
for cid in "${cids[@]}"; do
  [[ -n "$cid" ]] || continue
  "$engine" inspect --type container --format \
    '{{.Name}} status={{.State.Status}} exit={{.State.ExitCode}} health={{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' \
    "$cid" 2>&1 | sanitize || true
  status=$("$engine" inspect --type container --format '{{.State.Status}}' "$cid" 2>/dev/null || true)
  exit_code=$("$engine" inspect --type container --format '{{.State.ExitCode}}' "$cid" 2>/dev/null || true)
  health=$("$engine" inspect --type container --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$cid" 2>/dev/null || true)
  cname=$("$engine" inspect --type container --format '{{.Name}}' "$cid" 2>/dev/null | sed 's#^/##' || echo "$cid")
  if [[ "$status" != "running" || "$exit_code" != "0" || ( -n "$health" && "$health" != "healthy" ) ]]; then
    echo "--- Logs for $cname (last $tail_lines lines, sanitized) ---"
    "$engine" logs --tail "$tail_lines" "$cid" 2>&1 | sanitize || true
  fi
done

if command -v systemctl >/dev/null 2>&1 && [[ -n "${XDG_RUNTIME_DIR:-}" ]]; then
  echo "--- Systemd user units (booeluo / podman) ---"
  systemctl --user list-units --all --no-pager 'booeluo*' 'podman*' 2>&1 | sanitize || true
fi

echo "=== End Sanitized Diagnostics ==="
