#!/bin/sh
# Pure rendering: no CA creation, downloads, engine access or state changes.
set -eu
fail() { printf 'ingress: %s\n' "$*" >&2; exit 1; }
tls=${BOOELUO_INGRESS_TLS:-false}
name=${BOOELUO_INGRESS_SERVER_NAME:-}
client_ca=${BOOELUO_INGRESS_CLIENT_CA_FILE:-}
case "$tls" in true|false) ;; *) fail 'BOOELUO_INGRESS_TLS must be true or false';; esac
# Validate any explicitly supplied name, also in HTTP mode where helpers may
# export it. TLS additionally requires a name.
if [ -n "$name" ]; then
    printf '%s\n' "$name" | awk '
      NR != 1 { exit 1 }
      length($0)>253 || $0 !~ /^[A-Za-z0-9][A-Za-z0-9.-]*$/ { exit 1 }
      { n=split($0,a,"."); for(i=1;i<=n;i++) if(length(a[i])<1 || length(a[i])>63 || a[i] !~ /^[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?$/) exit 1 }
    ' || fail 'server name must be one DNS name or IPv4 address, without scheme, port or wildcard'
fi
if [ "$tls" = false ]; then
    [ -z "$client_ca" ] || fail 'client CA requires TLS; refusing HTTP downgrade'
    site=http://:8080
else
    [ -n "$name" ] || fail 'TLS server name is required'
    site="https://$name:8080"
fi
cat <<'CONFIG'
{
    admin 127.0.0.1:2019
    persist_config off
    auto_https disable_redirects
    skip_install_trust
CONFIG
# IP clients normally omit SNI. Behind port forwarding, Caddy sees the
# container's address, not the host IP on the certificate.
if [ "$tls" = true ] && printf '%s\n' "$name" | grep -Eq '^[0-9]+(\.[0-9]+){3}$'; then
    printf '    default_sni %s\n' "$name"
fi
cat <<'CONFIG'
    servers {
        protocols h1 h2
        timeouts {
            read_header 10s
        }
    }
}
CONFIG
printf '%s {\n' "$site"
if [ "$tls" = true ]; then
    if [ -n "$client_ca" ]; then
        cat <<'CONFIG'
    tls {
        issuer internal
        client_auth {
            mode require_and_verify
            trust_pool file /run/ingress/client-ca.pem
        }
    }
CONFIG
    else
        printf '    tls internal\n'
    fi
fi
cat <<'CONFIG'
    reverse_proxy api:8080 {
        # No automatic replay of uploads or other mutating requests.
        lb_retries 0
        transport http {
            dial_timeout 5s
            response_header_timeout 120s
            keepalive 30s
        }
    }
}
CONFIG
