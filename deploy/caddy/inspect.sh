#!/usr/bin/env bash
# Public status/export only; never read/export tokens, client keys or CA keys.
set -euo pipefail
fail() { printf 'tls: %s\n' "$*" >&2; exit 1; }
[[ $# -ge 3 && $2 == -- ]] || fail 'expected tls-status|tls-export -- COMPOSE ...'
action=$1; shift 2
cmd=("$@")
case "$action" in tls-status|tls-export) ;; *) fail 'unsupported action';; esac
active=$("${cmd[@]}" exec -T ingress cat /run/caddy/transport) || fail 'ingress is not running; no active TLS status available'
mode=$(printf '%s\n' "$active" | sed -n 1p)
name=$(printf '%s\n' "$active" | sed -n 2p)
case "$mode" in http) scheme=http;; tls|mtls) scheme=https;; *) fail 'invalid runtime transport';; esac
binding=$("${cmd[@]}" port ingress 8080) || fail 'cannot inspect the active endpoint'
[[ $binding != *$'\n'* && $binding == *:* ]] || fail 'expected exactly one published endpoint'
port=${binding##*:}
[[ $port =~ ^[0-9]+$ ]] || fail 'invalid published port'
if [[ $mode == http && -z $name ]]; then name=${binding%:*}; fi
case "$name" in 0.0.0.0|'[::]'|::)
    [[ $action != tls-export ]] || fail 'wildcard bind is not a client address; set BOOELUO_INGRESS_SERVER_NAME to the intended hostname and sync'
    ;;
esac
root= fingerprint=
if [[ $mode != http ]]; then
    command -v openssl >/dev/null || fail 'openssl is required to export a verified public CA fingerprint'
    root=$("${cmd[@]}" exec -T ingress cat /data/caddy/pki/authorities/local/root.crt) || fail 'public CA missing; never generate a replacement here'
    fingerprint=$(printf '%s\n' "$root" | openssl x509 -noout -fingerprint -sha256) || fail 'invalid public CA'
    fingerprint=${fingerprint#*=}
fi
if [[ $action == tls-status ]]; then
    printf 'Active transport: %s\nEndpoint: %s://%s:%s\n' "$mode" "$scheme" "$name" "$port"
    "${cmd[@]}" exec -T ingress wget -q -O /dev/null http://127.0.0.1:2019/config/ || fail 'Caddy readiness check failed'
    if [[ $mode != http ]]; then
        printf 'Signing CA SHA-256: %s\n' "$fingerprint"
        printf '%s\n' "$root" | openssl x509 -noout -enddate
    fi
    printf 'Caddy configuration is loaded; client trust/mTLS/PQC negotiation requires a separate client probe.\n'
    exit 0
fi
jq -n --arg endpoint "$scheme://$name:$port" --arg mode "$mode" --arg ca "$root" --arg fp "$fingerprint" \
    '{version:1,endpoint:$endpoint,transport:$mode,server_ca_pem:$ca,server_ca_sha256:$fp}'
