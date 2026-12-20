#!/usr/bin/env bash
# Read-only validation of the effective model, including local overrides.
# No engine mutations, private key reads, CA creation, or config dumps.
set -euo pipefail
fail() { printf 'ingress check: %s\n' "$*" >&2; exit 1; }
[[ ${1:-} == -- && $# -ge 2 ]] || fail 'expected -- COMPOSE ...'
shift
umask 077
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
bash deploy/compose-model.sh render -- "$@" > "$work/model"
# Do not silently accept an override which bypasses ingress, uses host
# networking, publishes its admin endpoint, or switches the API transport.
jq -e '
  .services as $s |
  ($s.ingress | type == "object") and
  (($s.api.ports // []) | length == 0) and
  (($s.api.environment.BOOELUO_API_PLAIN_HTTP_ONLY | tostring) == "true") and
  ($s.api.network_mode // "" | . != "host" and (test("^(service|container):") | not)) and
  ($s.ingress.network_mode // "" | . != "host" and (test("^(service|container):") | not)) and
  ($s.ingress.ports | length == 1 and .[0].target == 8080 and (.[0].protocol // "tcp") == "tcp") and
  (["BOOELUO_API_TLS_CERT_FILE","BOOELUO_API_TLS_KEY_FILE","BOOELUO_API_TLS_CERT","BOOELUO_API_TLS_KEY","BOOELUO_API_TLS_DIR"] |
     all(.[]; . as $k | ($s.api.environment[$k] // "") == ""))
' "$work/model" >/dev/null || fail 'require one ingress port, private API, isolated networking and plain API upstream; review overrides/native API TLS'
get() { jq -r --arg key "$1" '.services.ingress.environment[$key] // ""' "$work/model"; }
export BOOELUO_INGRESS_TLS=$(get BOOELUO_INGRESS_TLS)
export BOOELUO_INGRESS_SERVER_NAME=$(get BOOELUO_INGRESS_SERVER_NAME)
export BOOELUO_INGRESS_CLIENT_CA_FILE=$(get BOOELUO_INGRESS_CLIENT_CA_FILE)
sh deploy/caddy/render.sh >/dev/null
if [[ -n $BOOELUO_INGRESS_CLIENT_CA_FILE ]]; then
    command -v openssl >/dev/null || fail 'openssl is required to validate a client CA bundle'
    ca=$(bash deploy/compose-model.sh bind-path "$work/model" ingress /run/ingress/client-ca.pem -- "$@")
    [[ -s $ca ]] || fail 'client CA bundle is empty'
    # Public certificates only; never accept accidentally supplied private keys.
    ! grep -q 'PRIVATE KEY' "$ca" || fail 'client CA bundle must not contain a private key'
    awk -v dir="$work" '
      /-----BEGIN CERTIFICATE-----/ { if(open) exit 1; open=1; n++; f=dir "/ca-" n ".pem" }
      open { print >f }
      /-----END CERTIFICATE-----/ { if(!open) exit 1; close(f); open=0 }
      END { if(open || n==0) exit 1 }
    ' "$ca" || fail 'invalid PEM certificate bundle'
    for cert in "$work"/ca-*.pem; do
        openssl x509 -in "$cert" -noout -ext basicConstraints 2>/dev/null | grep -q 'CA:TRUE' || fail 'client trust certificates must be CAs'
        openssl verify -partial_chain -CAfile "$ca" "$cert" >/dev/null 2>&1 || fail 'client CA is expired, not yet valid, or unverifiable'
    done
fi
running=$("$@" ps -q ingress) || fail 'cannot inspect current ingress'
if [[ -n $running ]]; then
    current=$("$@" exec -T ingress cat /run/caddy/transport) || fail 'cannot verify running ingress policy'
    old=${current%%$'\n'*}
    case "$old" in http|tls|mtls) ;; *) fail 'invalid active ingress policy';; esac
    requested=http
    if [[ $BOOELUO_INGRESS_TLS == true ]]; then
        requested=tls
        [[ -z $BOOELUO_INGRESS_CLIENT_CA_FILE ]] || requested=mtls
    fi
    case "$old:$requested" in tls:http|mtls:tls|mtls:http)
        [[ $(get TLS_DOWNGRADE_CONFIRM) == 1 ]] || fail 'security downgrade requires invocation-local TLS_DOWNGRADE_CONFIRM=1'
        ;;
    esac
fi
printf 'ingress check: one endpoint; HTTP/TLS/mTLS configuration valid (not a live handshake).\n'
