#!/usr/bin/env bash
# Host-only verification of Rootless Podman Quadlet rendering, security
# hardening, ownership guards, strict config parsing, and lifecycle separation
# (no live containers or systemd user mutations outside temp dirs).
set -euo pipefail

cd "$(dirname "$0")/../.."
work="$(mktemp -d)"
trap 'rm -rf -- "$work"' EXIT

mkdir -p "$work/bin" "$work/quadlet-dest" "$work/runtime/secrets" "$work/runtime/tls"
cfg_file="$work/booeluo.yaml"
printf 'log:\n  level: info\n' > "$cfg_file"

log="$work/calls.log"
: > "$log"

cat > "$work/bin/fake-podman" <<'EOF'
#!/usr/bin/env bash
echo "podman $*" >> "${FAKE_LOG}"
EOF
cat > "$work/bin/fake-systemctl" <<'EOF'
#!/usr/bin/env bash
echo "systemctl $*" >> "${FAKE_LOG}"
if [[ "${2:-}" == "is-active" ]]; then
  echo "active"
fi
EOF
cat > "$work/bin/fake-journalctl" <<'EOF'
#!/usr/bin/env bash
echo "journalctl $*" >> "${FAKE_LOG}"
EOF
chmod 700 "$work/bin/fake-podman" "$work/bin/fake-systemctl" "$work/bin/fake-journalctl"

run_lc() {
  FAKE_LOG="$log" \
  PODMAN_BIN="$work/bin/fake-podman" \
  SYSTEMCTL_BIN="$work/bin/fake-systemctl" \
  JOURNALCTL_BIN="$work/bin/fake-journalctl" \
  SYSTEMD_ANALYZE_BIN="true" \
  QUADLET_DEST_ROOT="$work/quadlet-dest" \
  BACKEND_SKIP_SYSTEMD=0 \
  BACKEND_SKIP_HTTP_PROBE=1 \
  BACKEND_CONFIG_FILE="$cfg_file" \
  BACKEND_RUNTIME_DIR="$work/runtime" \
    bash scripts/backend-lifecycle "$@"
}

# 1. Strict BACKEND_CONFIG rejects shell injection and unknown keys.
bad_cfg="$work/bad.env"
printf 'BACKEND_INSTANCE=$(id)\n' > "$bad_cfg"
if BACKEND_CONFIG="$bad_cfg" run_lc render "$work/bad1" >/dev/null 2>&1; then
  echo "FAIL: shell injection accepted in BACKEND_CONFIG" >&2; exit 1
fi
printf 'UNKNOWN_KEY=123\n' > "$bad_cfg"
if BACKEND_CONFIG="$bad_cfg" run_lc render "$work/bad2" >/dev/null 2>&1; then
  echo "FAIL: unknown key accepted in BACKEND_CONFIG" >&2; exit 1
fi

# 2. Docker daemon binary name refused unconditionally.
if PODMAN_BIN=/usr/bin/docker bash scripts/backend-lifecycle build >/dev/null 2>&1; then
  echo "FAIL: docker binary accepted" >&2; exit 1
fi

# 3. Render native_tls Quadlets and audit mandatory R3 hardening on EVERY unit.
out_native="$work/render-native"
run_lc render "$out_native" >/dev/null

[[ -f "$out_native/booeluo-backend-internal.network" ]]
grep -qx 'Internal=true' "$out_native/booeluo-backend-internal.network"

for role in api coordinator outbox worker-embedding worker-vision worker-attributes worker-ingestion worker-metadata; do
  f="$out_native/booeluo-backend-${role}.container"
  [[ -f "$f" ]] || { echo "FAIL: missing $f" >&2; exit 1; }
  grep -qx 'User=65532:65532' "$f"
  grep -qx 'ReadOnly=true' "$f"
  grep -qx 'DropCapability=ALL' "$f"
  grep -qx 'NoNewPrivileges=true' "$f"
  grep -q '^Tmpfs=/tmp:rw,noexec,nosuid,nodev' "$f"
  grep -q '^PodmanArgs=.*--memory=.*--pids-limit=.*--cpus=' "$f"
  grep -qx 'Label=io.booeluo.managed=true' "$f"
  ! grep -qiE 'Privileged=true|Network=host|podman\.sock|docker\.sock' "$f"
done

# API publishes loopback-only; DB and NATS publish ZERO host ports.
grep -qx 'PublishPort=127.0.0.1:18080:8080' "$out_native/booeluo-backend-api.container"
! grep -q '^PublishPort=' "$out_native/booeluo-backend-postgres.container"
! grep -q '^PublishPort=' "$out_native/booeluo-backend-nats.container"
# PG18 non-root hardening + volume mount, and NATS 2.15.3 non-root hardening + digest + JetStream key injection.
grep -qx 'User=999:999' "$out_native/booeluo-backend-postgres.container"
grep -qx 'ReadOnly=true' "$out_native/booeluo-backend-postgres.container"
grep -qx 'DropCapability=ALL' "$out_native/booeluo-backend-postgres.container"
! grep -q '^AddCapability=' "$out_native/booeluo-backend-postgres.container"
grep -qx 'NoNewPrivileges=true' "$out_native/booeluo-backend-postgres.container"
grep -qx 'Volume=booeluo-backend-postgres.volume:/var/lib/postgresql:Z,U' "$out_native/booeluo-backend-postgres.container"
grep -qx 'User=65532:65532' "$out_native/booeluo-backend-nats.container"
grep -qx 'ReadOnly=true' "$out_native/booeluo-backend-nats.container"
grep -qx 'DropCapability=ALL' "$out_native/booeluo-backend-nats.container"
grep -qx 'NoNewPrivileges=true' "$out_native/booeluo-backend-nats.container"
grep -q 'nats:2.15.3-alpine3.22@sha256:558394a23dd3c36f2d3a64b51865fd09908010e80a542cea5e75c2af543ed62a' "$out_native/booeluo-backend-nats.container"
grep -q ':/run/secrets/nats:ro,Z' "$out_native/booeluo-backend-nats.container"
grep -q 'NATS_JETSTREAM_KEY' "$out_native/booeluo-backend-nats.container"
grep -q '/run/secrets/nats/jetstream.key' "$out_native/booeluo-backend-nats.container"
grep -q '/run/secrets/nats/nats-server.conf' "$out_native/booeluo-backend-nats.container"
! grep -qiE 'Privileged=true|Network=host|podman\.sock|docker\.sock' "$out_native/booeluo-backend-postgres.container"
! grep -qiE 'Privileged=true|Network=host|podman\.sock|docker\.sock' "$out_native/booeluo-backend-nats.container"

# Independent bundled Postgres / NATS split toggle.
out_split="$work/render-split"
BACKEND_BUNDLED_POSTGRES=false BACKEND_BUNDLED_NATS=true run_lc render "$out_split" >/dev/null
[[ ! -f "$out_split/booeluo-backend-postgres.container" ]]
[[ -f "$out_split/booeluo-backend-nats.container" ]]

# 4. Explicit proxy mode renders explicit proxy env and rejects missing proxy URL.
if BACKEND_TRANSPORT_MODE=explicit_proxy run_lc render "$work/bad-proxy" >/dev/null 2>&1; then
  echo "FAIL: explicit_proxy without proxy URL accepted" >&2; exit 1
fi
out_proxy="$work/render-proxy"
BACKEND_TRANSPORT_MODE=explicit_proxy BACKEND_PROXY_URL=http://127.0.0.1:15001 \
  run_lc render "$out_proxy" >/dev/null
grep -qx 'Environment=BOOELUO_FEDERATION_CORE_TRANSPORT_MODE=explicit_proxy' "$out_proxy/booeluo-backend-api.container"
grep -qx 'Environment=BOOELUO_FEDERATION_CORE_PROXY_URL=http://127.0.0.1:15001' "$out_proxy/booeluo-backend-api.container"

# 5. Foreign destination ownership guard refuses overwrite.
mkdir -p "$work/quadlet-dest/booeluo-backend"
if run_lc install-quadlets "$out_native" >/dev/null 2>&1; then
  echo "FAIL: foreign Quadlet destination overwritten" >&2; exit 1
fi
rmdir "$work/quadlet-dest/booeluo-backend"

# 6. Install, routine up (MUST NOT call provision or migrate), status, logs, down, uninstall.
run_lc install-quadlets "$out_native" >/dev/null
[[ -L "$work/quadlet-dest/booeluo-backend" ]]

: > "$log"
run_lc up >/dev/null
! grep -q 'provision\|migrate' "$log" || { echo "FAIL: routine up triggered provision/migrate" >&2; exit 1; }
grep -q 'systemctl --user start booeluo-backend-api.service' "$log"

run_lc status >/dev/null
run_lc logs >/dev/null
run_lc down >/dev/null
grep -q 'systemctl --user stop booeluo-backend-api.service' "$log"

# Explicit migrate runs separately and read-only/non-root.
: > "$log"
run_lc migrate >/dev/null
grep -q 'podman run --rm --read-only --user=65532:65532 --cap-drop=ALL --security-opt=no-new-privileges' "$log"

run_lc uninstall-quadlets >/dev/null
[[ ! -e "$work/quadlet-dest/booeluo-backend" ]]

echo "quadlet-lifecycle: PASS (hardening, native_tls/explicit_proxy, ownership guard, strict config, lifecycle separation)"
