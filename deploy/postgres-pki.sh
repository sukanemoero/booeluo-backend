#!/usr/bin/env bash
# Server certificate of the bundled Quadlet PostgreSQL (BACKEND_BUNDLED_POSTGRES=true).
#
# Usage: deploy/postgres-pki.sh init|renew|check RUNTIME_DIR [HOST]
#
#   init    create what is missing; never overwrites:
#             postgres/server.{crt,key}  the only TLS files PostgreSQL mounts
#             postgres-ca/ca.{crt,key}   local CA; the key is never mounted
#             tls/db-ca.crt              CA bundle the roles verify the server with
#   renew   replace server.{crt,key} with a new pair from the same local CA
#   check   verify the installed files (also run before provision, up and restart)
#
# HOST is the server name clients verify, default booeluo-backend-postgres
# (<BACKEND_INSTANCE>-postgres). To use another CA, supply postgres/server.{crt,key}
# and tls/db-ca.crt yourself and skip init.
set -euo pipefail

fail() { printf 'postgres pki: %s\n' "$*" >&2; exit 1; }

[ "$#" -ge 2 ] && [ "$#" -le 3 ] || fail 'usage: postgres-pki.sh init|renew|check RUNTIME_DIR [HOST]'
operation=$1; runtime=$2; host=${3:-booeluo-backend-postgres}
case "$operation" in init|renew|check) ;; *) fail "unknown operation: $operation" ;; esac
[[ "$host" =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]] || fail "invalid host name: $host"
[ -d "$runtime" ] && [ ! -L "$runtime" ] || fail "missing runtime directory: $runtime"
mode=$(stat -c %a -- "$runtime")
(( (8#$mode & 0077) == 0 )) || fail "private runtime directory required (chmod 700): $runtime"
command -v openssl >/dev/null 2>&1 || fail 'openssl is required'

ca_dir="$runtime/postgres-ca"
crt="$runtime/postgres/server.crt"
key="$runtime/postgres/server.key"
trust="$runtime/tls/db-ca.crt"

check() {
  local f key_mode
  for f in "$crt" "$key" "$trust"; do
    [ ! -L "$f" ] && [ -f "$f" ] && [ -s "$f" ] && [ -r "$f" ] || \
      fail "missing or unreadable $f; run: bash deploy/postgres-pki.sh init $runtime $host (or supply your own certificate)"
  done
  # In the rootless container the deploying user and group appear as root:root.
  # PostgreSQL accepts such a key at 0640 at most, and reads it through group 0.
  key_mode=$(stat -c %a -- "$key")
  [ "$(stat -c %u:%g -- "$key")" = "$(id -u):$(id -g)" ] && [ "$key_mode" = 640 ] || \
    fail "$key must belong to $(id -un):$(id -gn) with mode 640"
  (( (8#$(stat -c %a -- "$crt") & 0044) == 0044 )) || fail "$crt must be readable by the container (chmod 644)"
  (( (8#$(stat -c %a -- "$trust") & 0004) != 0 )) || fail "$trust must be readable by the containers (chmod 644)"
  [ "$(openssl x509 -in "$crt" -noout -pubkey 2>/dev/null)" = "$(openssl pkey -in "$key" -passin pass: -pubout 2>/dev/null)" ] || \
    fail "$crt and $key are invalid or do not belong together"
  openssl verify -purpose sslserver -verify_hostname "$host" -CAfile "$trust" -untrusted "$crt" "$crt" >/dev/null 2>&1 || \
    fail "$crt is expired, not valid for host $host, or not issued by $trust; inspect: openssl verify -purpose sslserver -verify_hostname $host -CAfile $trust $crt"
  openssl x509 -in "$crt" -noout -checkend 2592000 >/dev/null || \
    printf 'postgres pki: warning: %s expires within 30 days; renew it (docs/started.md)\n' "$crt" >&2
}

if [ "$operation" = check ]; then check; exit 0; fi

umask 077
tmp=$(mktemp -d "$runtime/.postgres-pki.XXXXXXXX") || fail 'cannot create temporary working directory'
trap 'rm -rf -- "$tmp"' EXIT

issue() {
  [ -f "$ca_dir/ca.crt" ] && [ -f "$ca_dir/ca.key" ] || \
    fail "signing needs $ca_dir/ca.crt and ca.key; restore them, or supply $crt and $key yourself"
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/O=booeluo-local/CN=postgres" \
    -keyout "$tmp/server.key" -out "$tmp/server.csr" 2>/dev/null || fail 'cannot create the server key'
  printf '%s\n' 'basicConstraints=critical,CA:FALSE' 'keyUsage=critical,digitalSignature' \
    'extendedKeyUsage=serverAuth' "subjectAltName=DNS:$host" >"$tmp/server.ext"
  openssl x509 -req -in "$tmp/server.csr" -CA "$ca_dir/ca.crt" -CAkey "$ca_dir/ca.key" \
    -set_serial "0x$(openssl rand -hex 16)" -days 825 -extfile "$tmp/server.ext" -out "$tmp/server.crt" 2>/dev/null || \
    fail 'cannot sign the server certificate'
  openssl verify -CAfile "$trust" "$tmp/server.crt" >/dev/null 2>&1 || \
    fail "$trust does not contain $ca_dir/ca.crt; clients would refuse the new certificate"
  chmod 640 -- "$tmp/server.key"; chmod 644 -- "$tmp/server.crt"
  mv -fT -- "$tmp/server.key" "$key"
  mv -fT -- "$tmp/server.crt" "$crt"
  printf 'created %s (host %s)\n' "$crt" "$host"
}

if [ "$operation" = renew ]; then
  [ -f "$crt" ] && [ -f "$key" ] || fail "nothing to renew in $runtime/postgres; run init"
  issue; check; exit 0
fi

for f in "$crt" "$key"; do
  [ ! -L "$f" ] || fail "refusing a symlink: $f"
done
if [ -e "$crt" ] || [ -e "$key" ]; then
  check
  exit 0
fi
[ -d "$runtime/postgres" ] || mkdir -m 755 -- "$runtime/postgres"
[ -d "$runtime/tls" ] || mkdir -m 755 -- "$runtime/tls"
[ -d "$ca_dir" ] || mkdir -m 700 -- "$ca_dir"
if [ ! -e "$ca_dir/ca.crt" ]; then
  [ ! -e "$ca_dir/ca.key" ] || fail "found $ca_dir/ca.key without ca.crt; restore ca.crt"
  [ ! -e "$trust" ] || fail "$trust exists but there is no local CA; supply $crt and $key issued by that CA, or remove $trust to create a local CA"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 \
    -subj "/O=booeluo-local/CN=booeluo-local-postgres-ca" \
    -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout "$tmp/ca.key" -out "$tmp/ca.crt" 2>/dev/null || fail 'cannot create the local CA'
  mv -nT -- "$tmp/ca.key" "$ca_dir/ca.key"
  mv -nT -- "$tmp/ca.crt" "$ca_dir/ca.crt"
  printf 'created %s\n' "$ca_dir/ca.crt"
fi
if [ ! -e "$trust" ]; then
  install -m 644 -- "$ca_dir/ca.crt" "$trust"
  printf 'created %s\n' "$trust"
fi
issue
check
printf 'postgres pki: keep %s offline; only renew needs it\n' "$ca_dir/ca.key"
