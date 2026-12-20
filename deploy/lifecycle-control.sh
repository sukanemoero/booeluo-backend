#!/usr/bin/env bash
# Only operate on existing long-running project services. Never start or
# restart an exited migration/provisioning container.
set -euo pipefail
[[ $# -ge 5 && $4 == -- ]] || { echo 'invalid lifecycle control invocation' >&2; exit 2; }
action=$1 service=$2 ai_enabled=$3; shift 4
cmd=("$@")
allowed() { case "$1" in postgres|postgres-booru|nats|moebooru|ingress|api|coordinator|outbox|clamav|worker-embedding|worker-ingestion|worker-metadata|worker-attributes|worker-vision) return 0;; *) return 1;; esac; }
case "$action" in start|stop|restart|plan-start|plan-stop|plan-restart) ;; *) exit 2;; esac
case "$ai_enabled" in true|false) ;; *) echo "Invalid AI enablement" >&2; exit 2;; esac
if [[ $ai_enabled == false && $action != *stop && ( $service == worker-attributes || $service == worker-vision ) ]]; then
  echo "[FAIL] LIFE-005 AI is disabled; use the explicit AI activation path." >&2; exit 1
fi
existing=$("${cmd[@]}" ps -a --services) || { echo '[FAIL] LIFE-001 Cannot enumerate existing services' >&2; exit 1; }
selected=()
while IFS= read -r name; do
  if [[ $ai_enabled == false && $action != *stop && ( $name == worker-attributes || $name == worker-vision ) ]]; then continue; fi
  if allowed "$name" && [[ -z $service || $service == "$name" ]]; then selected+=("$name"); fi
done <<<"$existing"
if [[ -n $service ]] && ! allowed "$service"; then echo '[FAIL] LIFE-002 SERVICE must be one known long-running service' >&2; exit 1; fi
if (("${#selected[@]}" == 0)); then echo '[FAIL] LIFE-003 No matching existing runtime service; use make up or the granular start targets.' >&2; exit 1; fi
printf 'Lifecycle operation %s: %s\n' "$action" "${selected[*]}"
[[ $action != plan-* ]] || exit 0
"${cmd[@]}" "$action" "${selected[@]}"
"${cmd[@]}" ps -a
echo 'Container operation completed. Run make verify for application readiness.'
