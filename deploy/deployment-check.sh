#!/usr/bin/env bash
# Read-only deployment gate. Never run/build/pull containers or prepare secrets.
# Command output may contain credentials; report safe step IDs, exit codes and
# remediation instead of dumping the rendered Compose model or engine config.
set -uo pipefail
if [[ $# -lt 7 || $6 != -- ]]; then echo 'deployment-check: invalid invocation' >&2; exit 2; fi
target=$1 engine=$2 go_cmd=$3 toolchain=$4 capability=$5
shift 6
compose=("$@")
failed=0
step() {
  local id=$1 title=$2 hint=$3 start=$SECONDS rc
  shift 3
  if "$@" >/dev/null 2>&1; then
    printf '[PASS] %s %s (%ss)\n' "$id" "$title" "$((SECONDS-start))"
    return 0
  else
    rc=$?
    printf '[FAIL] %s %s (exit %s, %ss)\n  Hint: %s\n' "$id" "$title" "$rc" "$((SECONDS-start))" "$hint" >&2
    failed=$((failed+1))
    return 1
  fi
}
blocked() { printf '[BLOCKED] %s %s\n' "$1" "$2"; }
go_pin() {
  local required pinned
  required=$(awk '$1=="go" {print $2; exit}' go.mod) || return 1
  pinned=$(sed -nE 's/^ARG GO_IMAGE=.*golang:([0-9.]+)-[^@]+@sha256:[0-9a-f]+$/\1/p' Dockerfile) || return 1
  [[ $required =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ && $pinned == "$required" && -f go.sum ]]
}
host_go() {
  local required actual
  required=$(awk '$1=="go" {print $2; exit}' go.mod) || return 1
  actual=$(GOTOOLCHAIN=local "$go_cmd" version | awk '{sub(/^go/,"",$3); print $3}') || return 1
  [[ $actual =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ && -n $required ]] || return 1
  [[ $(printf '%s\n' "$required" "$actual" | sort -V | head -n1) == "$required" ]]
}
wait_supported() {
  local help
  help=$("${compose[@]}" up --help) || return 1
  grep -q -- '--wait-timeout' <<<"$help" && grep -Eq -- '(^|[[:space:]])--wait([[:space:]]|$)' <<<"$help"
}
printf 'Deployment validation: %s\n' "$target"
case "$toolchain" in
  host)
    step GO-001 'Host Go version' 'Install the Go version required by go.mod (or newer).' host_go || :
    step GO-002 'Pinned container Go toolchain' 'Keep Dockerfile GO_IMAGE, go.mod and go.sum consistent.' go_pin || :
    ;;
  pin)
    step GO-002 'Pinned container Go toolchain' 'Keep Dockerfile GO_IMAGE, go.mod and go.sum consistent.' go_pin || :
    printf '[SKIP] GO-003 Host Go is not required for container builds; actual build/test is separate.\n'
    ;;
  none) printf '[SKIP] GO-002 No Go build in this operation.\n' ;;
  *) echo 'invalid toolchain mode' >&2; exit 2 ;;
esac
if step ENG-001 'Container CLI' 'Install the selected Docker or Podman executable.' command -v "$engine"; then
  step ENG-002 'Engine version' 'Check the selected engine/context and permissions.' "$engine" version || :
  if step ENG-003 'Engine available' 'Start the selected engine/session; check permissions and context.' "$engine" info; then
    if step CMP-001 'Compose provider' 'Select COMPOSE_PROVIDER=auto, docker-compose or podman-compose; native provider requires podman-compose >= 1.6.0 plus Python 3/PyYAML/python-dotenv.' "${compose[@]}" version; then
      if [[ $capability == wait ]]; then
        step CMP-002 'Compose readiness flags' 'Use a supported Compose provider and the native adapter for bounded readiness.' wait_supported || :
      fi
      if step CMP-003 'Effective Compose configuration' 'Check profiles, overlays, .env and service dependencies; use make compose-config for local debugging.' "${compose[@]}" config --quiet; then
        case "$target" in
          compose-up|core-up|ai-start-configured|ai-up|ai-recreate|install|install-plan|up|sync|upgrade|redeploy)
            step ING-001 'Single endpoint and TLS policy' 'Review ingress settings, client CA and local port overrides; do not publish api directly.' bash deploy/caddy/check.sh -- "${compose[@]}" || :;;
        esac
        step CMP-004 'Project containers accessible' 'Check the current engine/project and container permissions.' "${compose[@]}" ps -a || :
      else
        blocked CMP-004 'Project container inspection depends on a valid model.'
      fi
    else
      blocked CMP-002 'Compose configuration and status require a provider.'
    fi
    if [[ ${engine##*/} == docker && $capability == wait ]]; then
      step ENG-004 'Docker Buildx' 'Install Docker Buildx for the image build paths.' "$engine" buildx version || :
    fi
  else
    blocked CMP-001 'Compose checks require a reachable engine.'
  fi
else
  blocked ENG-002 'Engine and Compose checks require the selected CLI.'
fi
if ((failed)); then
  printf 'Validation FAILED: %s independent check(s); no deployment authorized.\n' "$failed" >&2
  exit 1
fi
printf 'Validation PASS (static/engine checks only; live DNS, mounts, readiness and application behavior are not proven).\n'
