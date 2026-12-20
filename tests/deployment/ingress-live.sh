#!/usr/bin/env bash
# Disposable Caddy transport acceptance, never a real library or provider.
# The upstream is a deterministic HTTP fixture, not PostgreSQL/Moebooru.
set -euo pipefail
cd "$(dirname "$0")/../.."
root=$PWD
engine=${CONTAINER_ENGINE:-docker}
work=$(mktemp -d)
project="booeluo-ingress-test-${GITHUB_RUN_ID:-local}-$$"
app="$project-ingress"
upstream="$project-api"
image=$(sed -n '/^  ingress:/,/^  api:/p' deploy/compose.yaml | sed -n 's/^    image: //p')
[[ $image == docker.io/library/caddy:*@sha256:* ]] || { echo 'missing pinned Caddy image' >&2; exit 1; }
cleanup() {
    status=$?
    if ((status)); then "$engine" logs "$app" 2>/dev/null | tail -40 >&2 || true; fi
    "$engine" rm -f "$app" "$upstream" >/dev/null 2>&1 || true
    "$engine" volume rm "$project-data" "$project-config" >/dev/null 2>&1 || true
    "$engine" network rm "$project" >/dev/null 2>&1 || true
    rm -rf -- "$work"
}
trap cleanup EXIT
"$engine" pull "$image" >/dev/null
"$engine" network create "$project" >/dev/null
"$engine" volume create "$project-data" >/dev/null
"$engine" volume create "$project-config" >/dev/null
cat >"$work/Caddyfile" <<'CADDY'
{
    admin off
    auto_https off
}
http://:8080 {
    handle /busy {
        header Retry-After 2
        respond "busy" 429
    }
    handle /created {
        respond "created" 201
    }
    handle {
        respond "ok" 200
    }
}
CADDY
"$engine" run -d --name "$upstream" --network "$project" --network-alias api --read-only --cap-drop ALL \
    --tmpfs /tmp --entrypoint caddy -v "$work/Caddyfile:/etc/caddy/Caddyfile:ro" \
    "$image" run --config /etc/caddy/Caddyfile --adapter caddyfile >/dev/null
# All keys below are disposable test material, never uploaded as artifacts.
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=client-test-ca -days 2 \
    -addext basicConstraints=critical,CA:TRUE -keyout "$work/ca.key" -out "$work/ca.pem" >/dev/null 2>&1
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=frontend-test \
    -keyout "$work/client.key" -out "$work/client.csr" >/dev/null 2>&1
printf 'basicConstraints=critical,CA:FALSE\nextendedKeyUsage=clientAuth\nkeyUsage=critical,digitalSignature\n' >"$work/client.ext"
openssl x509 -req -in "$work/client.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" -CAcreateserial \
    -days 1 -extfile "$work/client.ext" -out "$work/client.pem" >/dev/null 2>&1
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=untrusted-client -days 1 \
    -addext extendedKeyUsage=clientAuth -keyout "$work/wrong.key" -out "$work/wrong.pem" >/dev/null 2>&1
port=
start() {
    local tls=$1 ca=$2 acknowledge=${3:-0}
    "$engine" rm -f "$app" >/dev/null 2>&1 || true
    "$engine" run -d --name "$app" --network "$project" --read-only --cap-drop ALL --security-opt no-new-privileges:true \
        -p "127.0.0.1:${port}:8080" --tmpfs /run/caddy:rw,noexec,nosuid,size=8m,mode=0700 \
        --tmpfs /tmp:rw,noexec,nosuid,size=16m,mode=1777 \
        -v "$root/deploy/caddy:/etc/booeluo-ingress:ro" \
        -v "$work/ca.pem:/run/ingress/client-ca.pem:ro" \
        -v "$project-data:/data" -v "$project-config:/config" \
        -e "BOOELUO_INGRESS_TLS=$tls" -e BOOELUO_INGRESS_SERVER_NAME=backend.test \
        -e "BOOELUO_INGRESS_CLIENT_CA_FILE=$ca" -e "TLS_DOWNGRADE_CONFIRM=$acknowledge" \
        --entrypoint /bin/sh "$image" /etc/booeluo-ingress/entrypoint.sh >/dev/null
    if [[ -z $port ]]; then port=$("$engine" port "$app" 8080/tcp);port=${port##*:};fi
}
ready() {
    for ((i=0;i<60;i++)); do
        if "$engine" exec "$app" wget -q -O /dev/null http://127.0.0.1:2019/config/ 2>/dev/null;then return;fi
        sleep 0.5
    done
    echo 'ingress did not become ready' >&2;return 1
}
refused() {
    local reason=$1
    for ((i=0;i<40;i++));do
        if [[ $("$engine" inspect --format '{{.State.Running}}' "$app") == false ]];then
            [[ $("$engine" inspect --format '{{.State.ExitCode}}' "$app") != 0 ]]
            "$engine" logs "$app" 2>&1 | grep -Fq "$reason"
            return
        fi
        sleep 0.25
    done
    echo 'expected startup refusal' >&2;return 1
}
request() { curl --noproxy '*' --connect-timeout 3 --max-time 5 -sS "$@"; }
start false '';ready
[[ $(request "http://127.0.0.1:$port/") == ok ]]
[[ $(request -X POST -d fixture -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/created") == 201 ]]
[[ $(request -D "$work/headers" -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/busy") == 429 ]]
grep -qi '^Retry-After: 2' "$work/headers"
start true '';ready
"$engine" exec "$app" cat /data/caddy/pki/authorities/local/root.crt >"$work/root.pem"
before=$(sha256sum "$work/root.pem" | cut -d' ' -f1)
url="https://backend.test:$port/"
resolve="backend.test:$port:127.0.0.1"
if request --resolve "$resolve" "$url" >/dev/null 2>&1;then echo 'untrusted server accepted' >&2;exit 1;fi
[[ $(request --cacert "$work/root.pem" --resolve "$resolve" "$url") == ok ]]
if request --cacert "$work/root.pem" --resolve "wrong.test:$port:127.0.0.1" "https://wrong.test:$port/" >/dev/null 2>&1;then echo 'wrong name accepted' >&2;exit 1;fi
start true /run/ingress/client-ca.pem;ready
if request --cacert "$work/root.pem" --resolve "$resolve" "$url" >/dev/null 2>&1;then echo 'mTLS accepted missing client' >&2;exit 1;fi
if request --cacert "$work/root.pem" --cert "$work/wrong.pem" --key "$work/wrong.key" --resolve "$resolve" "$url" >/dev/null 2>&1;then echo 'mTLS accepted wrong client' >&2;exit 1;fi
[[ $(request --cacert "$work/root.pem" --cert "$work/client.pem" --key "$work/client.key" --resolve "$resolve" "$url") == ok ]]
"$engine" exec "$app" cat /data/caddy/pki/authorities/local/root.crt >"$work/after.pem"
[[ $(sha256sum "$work/after.pem" | cut -d' ' -f1) == "$before" ]]
start true '';refused 'security downgrade requires'
start false '';refused 'security downgrade requires'
start false '' 1;ready
[[ $(request "http://127.0.0.1:$port/") == ok ]]
# Re-enable TLS without rotating the existing CA.
start true '';ready
[[ $(request --cacert "$work/root.pem" --resolve "$resolve" "$url") == ok ]]
# A temporary, acknowledged HTTP switch must not forget the existing CA.
start false '' 1;ready
# Simulated partial PKI loss must not initialize a replacement authority.
"$engine" exec "$app" rm /data/caddy/pki/authorities/local/root.key
start true '';refused 'existing CA is missing'
echo "ingress-live: PASS ($engine; HTTP/TLS/mTLS, trust, name verification, refusal, stable CA, downgrade, PKI loss)"
echo 'Not evidence of PQC negotiation, full-library restore, or frontend integration.'
