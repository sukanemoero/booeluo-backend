#!/usr/bin/env bash
# Add-only local NATS mTLS PKI provisioning and verification for booeluo-backend.
# Generates a private local CA, NATS server certificate, and per-role client
# certificates whose RFC2253 subject DNs match deploy/nats/nats-server.conf
# (verify_and_map: true). Never overwrites existing certificates or keys.
#
# Usage:
#   deploy/nats-pki.sh init|prepare|prepare-existing SECRETS_DIR [ROLE ...]
#
# When no ROLE arguments are given, all roles (server plus client roles) are
# checked/generated. Supported roles:
#   server provision outbox coordinator worker-embedding worker-ingestion
#   worker-metadata worker-attributes worker-vision
set -euo pipefail

fail() { printf 'nats pki: %s\n' "$*" >&2; exit 1; }
usage() { fail 'usage: nats-pki.sh init|prepare|prepare-existing SECRETS_DIR [ROLE ...]'; }

[ "$#" -ge 2 ] || usage
operation=$1; secrets_dir=$2; shift 2
case "$operation" in init|prepare|prepare-existing) ;; *) usage ;; esac
[ -n "$secrets_dir" ] || fail 'empty secrets directory'

absolute=$(realpath -m -- "$secrets_dir")
case "$absolute" in
  /|/tmp|/var|/var/tmp|/home|/root|/etc|/usr|/run|/srv|/opt|/var/lib|/var/lib/docker|/var/lib/containers|"$PWD"|"${HOME:-/nonexistent}")
    fail 'select a dedicated secrets directory' ;;
esac
[ ! -L "$secrets_dir" ] || fail "secrets directory is a symlink: $secrets_dir"

ALL_ROLES=(server provision outbox coordinator worker-embedding worker-ingestion worker-metadata worker-attributes worker-vision)
if [ "$#" -gt 0 ]; then
  ROLES=("$@")
else
  ROLES=("${ALL_ROLES[@]}")
fi

dn_for_role() {
  case "$1" in
    provision)         printf 'CN=nats_provision,O=booeluo-local' ;;
    outbox)            printf 'CN=nats_outbox,O=booeluo-local' ;;
    coordinator)       printf 'CN=nats_coordinator,O=booeluo-local' ;;
    worker-embedding)  printf 'CN=nats_worker_embedding,O=booeluo-local' ;;
    worker-ingestion)  printf 'CN=nats_worker_ingestion,O=booeluo-local' ;;
    worker-metadata)   printf 'CN=nats_worker_metadata,O=booeluo-local' ;;
    worker-attributes) printf 'CN=nats_worker_attributes,O=booeluo-local' ;;
    worker-vision)     printf 'CN=nats_worker_vision,O=booeluo-local' ;;
    server)            printf 'CN=nats,O=booeluo-local' ;;
    *) fail "unknown NATS PKI role: $1" ;;
  esac
}

subj_for_role() {
  case "$1" in
    provision)         printf '/O=booeluo-local/CN=nats_provision' ;;
    outbox)            printf '/O=booeluo-local/CN=nats_outbox' ;;
    coordinator)       printf '/O=booeluo-local/CN=nats_coordinator' ;;
    worker-embedding)  printf '/O=booeluo-local/CN=nats_worker_embedding' ;;
    worker-ingestion)  printf '/O=booeluo-local/CN=nats_worker_ingestion' ;;
    worker-metadata)   printf '/O=booeluo-local/CN=nats_worker_metadata' ;;
    worker-attributes) printf '/O=booeluo-local/CN=nats_worker_attributes' ;;
    worker-vision)     printf '/O=booeluo-local/CN=nats_worker_vision' ;;
    server)            printf '/O=booeluo-local/CN=nats' ;;
    *) fail "unknown NATS PKI role: $1" ;;
  esac
}

for r in "${ROLES[@]}"; do
  dn_for_role "$r" >/dev/null
done

pki_dir="$secrets_dir/nats"
if [ "$operation" = init ]; then
  (umask 077; mkdir -p -- "$secrets_dir") || fail "cannot create $secrets_dir"
  [ -d "$secrets_dir" ] && [ ! -L "$secrets_dir" ] || fail "not a regular directory: $secrets_dir"
  chmod 700 -- "$secrets_dir" || fail "cannot protect $secrets_dir"
elif [ "$operation" = prepare-existing ] && [ ! -e "$pki_dir" ]; then
  exit 0
fi

[ -d "$secrets_dir" ] && [ ! -L "$secrets_dir" ] || fail "missing dedicated secrets directory: $secrets_dir"
mode=$(stat -c %a -- "$secrets_dir")
(( (8#$mode & 0077) == 0 )) || fail "private parent secrets directory required (chmod 700): $secrets_dir"

selinux=Disabled
if command -v getenforce >/dev/null 2>&1; then
  selinux=$(getenforce) || fail 'cannot determine SELinux state'
elif [ -e /sys/fs/selinux/enforce ]; then
  fail 'SELinux is active but getenforce is unavailable; install the host SELinux utilities'
fi
case "$selinux" in Enforcing|Permissive|Disabled) ;; *) fail 'unrecognized SELinux state' ;; esac
case "${BOOELUO_SELINUX_SUDO:-0}" in 0|1) ;; *) fail 'BOOELUO_SELINUX_SUDO must be 0 or 1' ;; esac
label_cmd=(chcon)
[ "${BOOELUO_SELINUX_SUDO:-0}" != 1 ] || label_cmd=(sudo chcon)

prepare_file() {
  local p=$1 mode label
  [ ! -L "$p" ] && [ -f "$p" ] && [ -s "$p" ] && [ -r "$p" ] || fail "missing, empty, unreadable or non-regular NATS TLS file: $p"
  mode=$(stat -c %a -- "$p")
  (( (8#$mode & 0004) != 0 && (8#$mode & 0133) == 0 && (8#$mode & 07000) == 0 )) || \
    fail "container-readable non-executable file required (normally chmod 644): $p; keep parent secrets directory mode 700"
  [ "$selinux" != Disabled ] || return 0
  label=$(stat -c %C -- "$p" 2>/dev/null) || fail "cannot read SELinux context: $p"
  case "$label" in *:container_file_t:s0) return 0 ;; esac
  [ "$(stat -c %h -- "$p")" = 1 ] || fail "refusing to relabel a multiply-linked file: $p"
  if ! "${label_cmd[@]}" -h -t container_file_t -l s0 -- "$p"; then
    printf 'nats pki: shared container label required; review and run: sudo chcon -h -t container_file_t -l s0 -- %q\n' "$p" >&2
    fail 'SELinux preparation failed; keep Enforcing. For dedicated local files, retry with BOOELUO_SELINUX_SUDO=1'
  fi
}

verify_cert_dn() {
  local role=$1 crt=$2 expected actual
  expected=$(dn_for_role "$role")
  actual=$(openssl x509 -in "$crt" -noout -subject -nameopt RFC2253 2>/dev/null | sed 's/^subject=//') || \
    fail "cannot inspect certificate subject for $crt"
  [ "$actual" = "$expected" ] || fail "certificate $crt has subject '$actual', expected '$expected'"
}

if [ "$operation" != init ]; then
  [ -d "$pki_dir" ] && [ ! -L "$pki_dir" ] || fail "missing NATS PKI directory: $pki_dir (run make bootstrap or make secrets-init)"
  if [ -e "$pki_dir/ca.crt" ] || [ -L "$pki_dir/ca.crt" ]; then
    prepare_file "$pki_dir/ca.crt"
  elif [ "$operation" = prepare ]; then
    fail "required NATS CA certificate is missing: $pki_dir/ca.crt"
  fi
  for role in "${ROLES[@]}"; do
    for ext in crt key; do
      p="$pki_dir/$role.$ext"
      if [ -e "$p" ] || [ -L "$p" ]; then
        prepare_file "$p"
      elif [ "$operation" = prepare ]; then
        fail "required NATS TLS file is missing: $p"
      fi
    done
    if [ -f "$pki_dir/$role.crt" ] && command -v openssl >/dev/null 2>&1; then
      verify_cert_dn "$role" "$pki_dir/$role.crt"
    fi
  done
  exit 0
fi

command -v openssl >/dev/null 2>&1 || fail 'openssl is required to generate local NATS mTLS certificates'

if [ ! -e "$pki_dir" ]; then
  mkdir -m 755 -- "$pki_dir" || fail "cannot create $pki_dir"
fi
[ -d "$pki_dir" ] && [ ! -L "$pki_dir" ] || fail "not a regular directory: $pki_dir"

tmp=$(mktemp -d "$pki_dir/.pki.XXXXXXXX") || fail 'cannot create temporary working directory'
trap 'rm -rf -- "$tmp"' EXIT

# 1. Local NATS CA (add-only; ca.key stays 0600 and is never mounted into any container).
if [ ! -e "$pki_dir/ca.crt" ]; then
  [ ! -e "$pki_dir/ca.key" ] || fail "found $pki_dir/ca.key without ca.crt; restore ca.crt or inspect $pki_dir"
  (umask 077 && openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 \
    -subj "/O=booeluo-local/CN=booeluo-local-nats-ca" \
    -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -keyout "$tmp/ca.key" -out "$tmp/ca.crt" 2>/dev/null) || fail 'failed to generate NATS CA'
  chmod 600 -- "$tmp/ca.key"
  chmod 644 -- "$tmp/ca.crt"
  ln -T -- "$tmp/ca.key" "$pki_dir/ca.key" || fail 'cannot publish NATS CA key'
  rm -f -- "$tmp/ca.key"
  ln -T -- "$tmp/ca.crt" "$pki_dir/ca.crt" || fail 'cannot publish NATS CA cert'
  rm -f -- "$tmp/ca.crt"
  printf 'created %s\n' "$pki_dir/ca.crt"
fi
prepare_file "$pki_dir/ca.crt"

# 2. Server and per-role client certificates (add-only; never overwrite existing files).
for role in "${ROLES[@]}"; do
  crt="$pki_dir/$role.crt"
  key="$pki_dir/$role.key"
  if [ -e "$crt" ] || [ -e "$key" ]; then
    prepare_file "$crt"
    prepare_file "$key"
    verify_cert_dn "$role" "$crt"
    continue
  fi
  [ -f "$pki_dir/ca.key" ] && [ -r "$pki_dir/ca.key" ] || \
    fail "missing host-private $pki_dir/ca.key needed to sign missing $role certificate; supply $role.crt and $role.key manually"
  subj=$(subj_for_role "$role")
  (umask 077 && openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "$subj" -keyout "$tmp/$role.key" -out "$tmp/$role.csr" 2>/dev/null) || fail "failed to generate CSR for $role"
  if [ "$role" = server ]; then
    cat >"$tmp/$role.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:nats,DNS:booeluo-backend-nats,DNS:localhost,IP:127.0.0.1
EOF
  else
    cat >"$tmp/$role.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth
EOF
  fi
  openssl x509 -req -in "$tmp/$role.csr" -CA "$pki_dir/ca.crt" -CAkey "$pki_dir/ca.key" \
    -CAcreateserial -CAserial "$tmp/ca.srl" -days 825 -extfile "$tmp/$role.ext" \
    -out "$tmp/$role.crt" 2>/dev/null || fail "failed to sign certificate for $role"
  chmod 644 -- "$tmp/$role.crt" "$tmp/$role.key"
  ln -T -- "$tmp/$role.crt" "$crt" || fail "cannot publish $crt"
  rm -f -- "$tmp/$role.crt"
  ln -T -- "$tmp/$role.key" "$key" || fail "cannot publish $key"
  rm -f -- "$tmp/$role.key"
  prepare_file "$crt"
  prepare_file "$key"
  verify_cert_dn "$role" "$crt"
  printf 'created %s\n' "$crt"
done
