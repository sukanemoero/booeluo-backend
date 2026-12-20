#!/usr/bin/env bash
# Synchronize upstream runtime images for the recorded local topology only.
# Do not print the effective Compose model; it can contain credentials.
set -euo pipefail
fail() { printf 'sync images: %s\n' "$*" >&2; exit 1; }
[[ $# -ge 5 && $4 == -- ]] || fail 'usage: sync-images.sh plan|pull ENGINE PROFILES -- COMPOSE ...'
mode=$1 engine=$2 profiles=$3; shift 4
case "$mode" in plan|pull) ;; *) fail 'invalid mode';; esac
services=(clamav ingress)
case ",$profiles," in *,bundled,*|*,bundled-postgres,*) services+=(postgres);; esac
case ",$profiles," in *,bundled-postgres-booru,*) services+=(postgres-booru);; esac
case ",$profiles," in *,bundled,*|*,bundled-nats,*) services+=(nats);; esac
model=$(bash "$(dirname -- "${BASH_SOURCE[0]}")/compose-model.sh" render -- "$@") || fail 'cannot render selected Compose model'
selected=$(printf '%s\n' "${services[@]}" | jq -Rsc 'split("\n") | map(select(length > 0))')
# Validate every selected reference before the first pull. Require a digest
# even for overrides of these managed dependencies; never resolve :latest.
images=$(jq -er --argjson selected "$selected" '
  .services as $services |
  [$selected[] as $name | $services[$name] as $service |
    if ($service | type) != "object" then error("missing service: " + $name)
    elif $service.build != null or $service.pull_policy == "never" then error("not a pullable managed image: " + $name)
    elif ($service.image | type) != "string" or ($service.image | test("^[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[0-9a-f]{64}$") | not) then error("digest-pinned image required: " + $name)
    else $service.image end] | unique[]
' <<<"$model") || fail 'invalid runtime image plan; review the checked-out image pins and overrides'
unset model
while IFS= read -r image; do
  [[ -n $image ]] || fail 'empty runtime image reference'
  printf 'sync images: %s %s\n' "$mode" "$image"
  if [[ $mode == pull ]]; then
    "$engine" pull "$image" || fail "pull failed: $image; running services have not been stopped by sync"
  fi
done <<<"$images"
