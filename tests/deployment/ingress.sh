#!/usr/bin/env bash
# No daemon: rendering, no-bypass model validation and public CA checks.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export MODEL="$work/model" LOG="$work/log"
cat >"$work/compose" <<'MOCK'
#!/bin/sh
printf '%s\n' "$*" >>"$LOG"
case "$*" in
  'config --format json') cat "$MODEL";;
  'ps -q ingress') printf '%s' "${ACTIVE_MODE:+fake-ingress}";;
  'exec -T ingress cat /run/caddy/transport') printf '%s\n' "$ACTIVE_MODE";;
  *) exit 99;;
esac
MOCK
chmod +x "$work/compose"
jq -n '{services:{api:{environment:{BOOELUO_API_PLAIN_HTTP_ONLY:"true"},ports:[]},ingress:{environment:{BOOELUO_INGRESS_TLS:"false"},ports:[{target:8080,published:"8080",host_ip:"127.0.0.1",protocol:"tcp"}]}}}' >"$work/base"
check() { bash deploy/caddy/check.sh -- "$work/compose"; }
bad() { if check >"$work/error" 2>&1; then echo "unexpected acceptance: $*" >&2; exit 1; fi; }
cp "$work/base" "$MODEL"
check
for patch in '.services.api.ports=[{target:8080,published:"8081"}]' '.services.ingress.ports += [{target:2019,published:"2019"}]' '.services.api.environment.BOOELUO_API_PLAIN_HTTP_ONLY="false"' '.services.api.network_mode="host"' '.services.api.network_mode="container:other"' '.services.ingress.network_mode="service:api"' '.services.api.environment.BOOELUO_API_TLS_CERT_FILE="/tmp/cert"' '.services.ingress.environment.BOOELUO_INGRESS_TLS="maybe"' '.services.ingress.environment.BOOELUO_INGRESS_CLIENT_CA_FILE="/missing"'; do
    jq "$patch" "$work/base" >"$MODEL"; bad "$patch"
done
jq '.services.ingress.environment={BOOELUO_INGRESS_TLS:"true",BOOELUO_INGRESS_SERVER_NAME:"backend.home.arpa"}' "$work/base" >"$work/tls"
cp "$work/tls" "$MODEL"; check
for name in '' 'https://backend.test' 'backend:8080' '*.test' 'a b' '-name.test' 'foo..test' "$(printf 'good.test\n:80')"; do
    jq --arg name "$name" '.services.ingress.environment.BOOELUO_INGRESS_SERVER_NAME=$name' "$work/tls" >"$MODEL"; bad 'invalid server name'
done
# Harmless throwaway CA; no committed private key or external enrollment.
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=ingress-test -days 2 -addext basicConstraints=critical,CA:TRUE -keyout "$work/ca.key" -out "$work/ca.pem" >/dev/null 2>&1
jq --arg ca "$work/ca.pem" '.services.ingress.environment.BOOELUO_INGRESS_CLIENT_CA_FILE=$ca | .services.ingress.volumes=[{type:"bind",source:$ca,target:"/run/ingress/client-ca.pem"}]' "$work/tls" >"$work/mtls"
cp "$work/mtls" "$MODEL"; check
cat "$work/ca.key" >>"$work/ca.pem"; bad 'private key accidentally included'
sed -n '/BEGIN CERTIFICATE/,/END CERTIFICATE/p' "$work/ca.pem" >"$work/public.pem"; mv "$work/public.pem" "$work/ca.pem"
printf '\n-----BEGIN CERTIFICATE-----\n' >>"$work/ca.pem"; bad 'truncated certificate'
rm "$work/ca.pem"; bad 'missing CA cannot downgrade'
# Renderer never interpolates a client-supplied path into Caddy syntax.
BOOELUO_INGRESS_TLS=true BOOELUO_INGRESS_SERVER_NAME=backend.test BOOELUO_INGRESS_CLIENT_CA_FILE=/ignored sh deploy/caddy/render.sh >"$work/caddy"
grep -q 'mode require_and_verify' "$work/caddy"
grep -q 'trust_pool file /run/ingress/client-ca.pem' "$work/caddy"
grep -q 'auto_https disable_redirects' "$work/caddy"
[[ -z $(grep -v -E '^(config --format json|ps -q ingress|exec -T ingress cat /run/caddy/transport)$' "$LOG") ]] || { echo 'read-only check performed another engine action' >&2; exit 1; }
cp "$work/base" "$MODEL"
ACTIVE_MODE=tls bad 'unconfirmed downgrade'
jq '.services.ingress.environment.TLS_DOWNGRADE_CONFIRM="1"' "$work/base" >"$MODEL"
ACTIVE_MODE=tls check
cp "$work/tls" "$MODEL"
ACTIVE_MODE=mtls bad 'mTLS relaxation'
ACTIVE_MODE=http check
printf '%s\n' 'ingress: PASS (HTTP/TLS/mTLS, hostile config, no bypass, CA validation, read-only)'
