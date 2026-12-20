#!/bin/sh
# Same official image and listener for HTTP, TLS and mandatory mTLS.
set -eu
umask 077
fail() { printf 'ingress: %s\n' "$*" >&2; exit 1; }
mkdir -p /run/caddy /data/booeluo-ingress
sh /etc/booeluo-ingress/render.sh > /run/caddy/Caddyfile
mode=http
if [ "${BOOELUO_INGRESS_TLS:-false}" = true ]; then
    mode=tls
    if [ -n "${BOOELUO_INGRESS_CLIENT_CA_FILE:-}" ]; then
        [ -f /run/ingress/client-ca.pem ] && [ -s /run/ingress/client-ca.pem ] || fail 'missing client CA; mTLS cannot be relaxed'
        mode=mtls
    fi
fi
state=/data/booeluo-ingress/transport-policy
old=
if [ -e "$state" ]; then
    old=$(cat "$state")
    case "$old" in http|tls|mtls) ;; *) fail 'invalid persisted transport policy; restore state';; esac
fi
case "$old:$mode" in
    tls:http|mtls:tls|mtls:http)
        [ "${TLS_DOWNGRADE_CONFIRM:-0}" = 1 ] || fail 'security downgrade requires invocation-local TLS_DOWNGRADE_CONFIRM=1'
        ;;
esac
# A surviving policy must not hide a lost signing authority. Never replace it
# silently. Losing the whole volume also requires recovery from backup.
authority=/data/booeluo-ingress/ca-initialized
had_tls=false
case "$old" in tls|mtls) had_tls=true;; esac
[ ! -e "$authority" ] || had_tls=true
if [ "$had_tls" = true ]; then
    [ -s /data/caddy/pki/authorities/local/root.crt ] && [ -s /data/caddy/pki/authorities/local/root.key ] || fail 'existing CA is missing; restore the original caddy-data volume'
fi
# Provision/validate before publishing the policy. Failure never starts HTTP.
caddy validate --config /run/caddy/Caddyfile --adapter caddyfile
# Preserve the authority requirement even after an acknowledged HTTP switch.
if [ "$mode" != http ]; then printf 'initialized\n' > "$authority"; fi
printf '%s\n' "$mode" > "$state.tmp"
mv "$state.tmp" "$state"
# This is a conservative policy marker, not proof of a successful handshake.
printf '%s\n%s\n' "$mode" "${BOOELUO_INGRESS_SERVER_NAME:-}" > /run/caddy/transport
exec caddy run --config /run/caddy/Caddyfile --adapter caddyfile
