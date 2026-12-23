#!/usr/bin/env bash
# The native provider is selected per invocation; never change containers.conf.
set -euo pipefail
fail() { echo "compose compatibility: $*" >&2; exit 2; }
[[ $# -ge 3 && $2 == compose ]] || fail 'usage: compose-compat.sh ENGINE compose ARGS...'
engine=$1; shift 2
# This repository's deployment adapter must not fall back to deploy/.env.
# Preserve an explicit global --env-file (especially isolated test/restore
# files). Scan only global options, not a service command's arguments.
args=("$@")
has_env_file=0
for ((i=0; i<${#args[@]}; i++)); do
  case "${args[i]}" in
    --env-file|--env-file=*) has_env_file=1; break;;
    -f|--file|-p|--project-name|--project-directory|--profile|--ansi|--progress|--parallel) ((i+=1));;
    -*) ;;
    *) break;;
  esac
done
if [[ $has_env_file == 0 && $1 != provider && $1 != version && $1 != --help && $1 != help ]]; then
  repo_root=$(cd "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
  env_file="$repo_root/.env"
  [[ -f "$env_file" ]] || env_file=/dev/null
  set -- --env-file "$env_file" "$@"
fi
provider=${COMPOSE_PROVIDER:-auto}
case "$provider" in auto|docker-compose|podman-compose) ;; *) fail 'COMPOSE_PROVIDER must be auto, docker-compose or podman-compose';; esac
if [[ ${engine##*/} != podman ]]; then
  [[ $provider != podman-compose ]] || fail 'podman-compose requires the Podman engine'
  if [[ $# == 1 && $1 == provider ]]; then echo docker-compose; exit 0; fi
  exec "$engine" compose "$@"
fi
# Explicit selection wins over the ambient Podman configuration. Auto keeps
# Podman's own provider discovery and PODMAN_COMPOSE_PROVIDER override.
case "$provider" in
  podman-compose)
    selected=$(command -v podman-compose) || fail 'install podman-compose >= 1.6.0'
    export PODMAN_COMPOSE_PROVIDER="$selected"
    ;;
  docker-compose)
    selected=''
    for candidate in "${PODMAN_COMPOSE_PROVIDER:-}" \
      "$HOME/.docker/cli-plugins/docker-compose" /usr/local/lib/docker/cli-plugins/docker-compose \
      /usr/local/libexec/docker/cli-plugins/docker-compose /usr/lib/docker/cli-plugins/docker-compose \
      /usr/libexec/docker/cli-plugins/docker-compose "$(command -v docker-compose || true)"; do
      [[ -n $candidate ]] || continue
      path=$(command -v "$candidate" || true)
      [[ -n $path && -x $path ]] || continue
      version=$("$path" version 2>/dev/null) || continue
      if grep -qi 'docker compose version\|docker-compose version' <<<"$version"; then selected=$path; break; fi
    done
    [[ -n $selected ]] || fail 'install Docker Compose v2.20.2+ or select COMPOSE_PROVIDER=podman-compose'
    export PODMAN_COMPOSE_PROVIDER="$selected"
    ;;
esac
version=$("$engine" compose version 2>/dev/null) || fail 'cannot run selected Compose provider'
if grep -qi '^podman-compose version ' <<<"$version"; then
  [[ $provider != docker-compose ]] || fail 'selected provider is not Docker Compose'
  native_version=$(sed -nE 's/^podman-compose version v?([0-9]+\.[0-9]+\.[0-9]+).*$/\1/p' <<<"$version" | head -n1)
  [[ -n $native_version && $(printf '%s\n' 1.6.0 "$native_version" | sort -V | head -n1) == 1.6.0 ]] ||
    fail 'native podman-compose 1.6.0 or newer required'
  if [[ $# == 1 && $1 == provider ]]; then echo podman-compose; exit 0; fi
  command -v python3 >/dev/null || fail 'native Compose adapter requires Python 3, PyYAML and python-dotenv'
  # Stable container naming, without changing volume names or the user's global configuration.
  export PODMAN_COMPOSE_NAME_SEPARATOR_COMPAT=true
  exec python3 "$(dirname -- "${BASH_SOURCE[0]}")/compose-native.py" "$engine" "$@"
elif grep -qi 'docker compose version\|docker-compose version' <<<"$version"; then
  [[ $provider != podman-compose ]] || fail 'selected provider is not podman-compose'
  if [[ $# == 1 && $1 == provider ]]; then echo docker-compose; exit 0; fi
  exec "$engine" compose "$@"
else
  fail 'unknown provider; select docker-compose or podman-compose explicitly'
fi
