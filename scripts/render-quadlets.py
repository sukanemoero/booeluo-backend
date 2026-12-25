#!/usr/bin/env python3
"""Render hardened Rootless Podman Quadlet units for booeluo-backend.

Security baseline (21-rootless-podman-security-baseline.md & CONTRACT.md):
  - Rootless Podman only; zero privileged containers, zero engine sockets,
    zero host networking, zero public database/broker ports.
  - Non-root UID/GID 65532:65532 for all Backend Go roles.
  - ReadOnly=true root filesystems with explicit writable volumes and bounded
    noexec,nosuid,nodev tmpfs mounts.
  - DropCapability=ALL and NoNewPrivileges=true on every unit.
  - Explicit bounded memory, PID, and CPU limits on every container.
  - Separate private internal network for PostgreSQL and NATS; optional
    platform network attached only to API/worker roles that talk to peers.
  - Explicit native_tls vs explicit_proxy transport mode (never automatic
    direct bypass).
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

INSTANCE_RE = re.compile(r"^[a-z][a-z0-9-]{0,47}$")
IMAGE_RE = re.compile(r"^[a-zA-Z0-9._/:@-]{1,256}$")
NETWORK_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")

# Pinned third-party infrastructure image digests matching deploy/compose.yaml.
DEFAULT_POSTGRES_IMAGE = (
    "docker.io/pgvector/pgvector:0.8.7-pg18-bookworm"
    "@sha256:38681dc6eaf55308e2a4c6de392d131652dcfac70e1263e35cd9b5ea3fe39782"
)
DEFAULT_NATS_IMAGE = (
    "docker.io/library/nats:2.15.3-alpine3.22"
    "@sha256:558394a23dd3c36f2d3a64b51865fd09908010e80a542cea5e75c2af543ed62a"
)

ROLE_SPECS = [
    ("api", "512m", "256", "2.0", True, True, True),
    ("coordinator", "256m", "128", "1.0", False, False, False),
    ("outbox", "256m", "128", "1.0", False, False, False),
    ("worker-embedding", "512m", "256", "2.0", False, True, True),
    ("worker-vision", "512m", "256", "2.0", False, True, True),
    ("worker-attributes", "512m", "256", "2.0", False, True, False),
    ("worker-ingestion", "512m", "256", "2.0", False, True, True),
    ("worker-metadata", "512m", "256", "2.0", False, True, True),
]


def validate_path(label: str, raw: str) -> str:
    if not raw or "\n" in raw or "\r" in raw or "\x00" in raw or ":" in raw:
        raise ValueError(f"{label} contains forbidden characters: {raw!r}")
    if not os.path.isabs(raw):
        raise ValueError(f"{label} must be an absolute path: {raw!r}")
    return raw


def render_network(instance: str) -> str:
    return f"""[Unit]
Description=Booeluo Backend internal private network ({instance})

[Network]
NetworkName={instance}-internal
Internal=true
Label=io.booeluo.managed=true
Label=io.booeluo.service=booeluo-backend
Label=io.booeluo.instance={instance}
"""


def render_volume(instance: str, name: str) -> str:
    return f"""[Unit]
Description=Booeluo Backend persistent volume {name} ({instance})

[Volume]
VolumeName={instance}-{name}
Label=io.booeluo.managed=true
Label=io.booeluo.service=booeluo-backend
Label=io.booeluo.instance={instance}
"""


def render_postgres(instance: str, image: str, runtime_dir: str) -> str:
    # The key is root:root 0640 inside the rootless container (see
    # deploy/postgres-pki.sh), so the server reads it through group 0. The hba
    # file is rebuilt at every start: it also covers existing data volumes, and
    # without a "host" line every unencrypted network connection is refused.
    return f"""[Unit]
Description=Booeluo Backend PostgreSQL/pgvector ({instance})
After={instance}-internal-network.service
Requires={instance}-internal-network.service

[Container]
ContainerName={instance}-postgres
Image={image}
User=999:999
Network={instance}-internal.network
ReadOnly=true
DropCapability=ALL
NoNewPrivileges=true
Tmpfs=/tmp:rw,noexec,nosuid,nodev,size=64m
Tmpfs=/run/postgresql:rw,noexec,nosuid,nodev,size=32m
Volume={instance}-postgres.volume:/var/lib/postgresql:Z,U
Volume={runtime_dir}/db:/run/secrets/db:ro,Z
Volume={runtime_dir}/postgres:/run/secrets/postgres:ro,Z
Environment=POSTGRES_USER=booeluo_processing
Environment=POSTGRES_DB=booeluo_processing
Environment=POSTGRES_PASSWORD_FILE=/run/secrets/db/postgres_password
Exec=-ec '{{ echo "local all all trust"; echo "hostssl all all all scram-sha-256"; }} > /tmp/pg_hba.conf && exec docker-entrypoint.sh postgres -c hba_file=/tmp/pg_hba.conf -c ssl=on -c ssl_cert_file=/run/secrets/postgres/server.crt -c ssl_key_file=/run/secrets/postgres/server.key'
HealthCmd=pg_isready -h 127.0.0.1 -p 5432 -U booeluo_processing -d booeluo_processing
HealthInterval=5s
HealthTimeout=3s
HealthRetries=12
HealthStartPeriod=30s
PodmanArgs=--entrypoint=/bin/sh --group-add=0 --shm-size=256m --memory=1g --pids-limit=512 --cpus=2.0
Label=io.booeluo.managed=true
Label=io.booeluo.service=booeluo-backend
Label=io.booeluo.instance={instance}
Label=io.booeluo.role=postgres

[Service]
Restart=on-failure
RestartSec=5
TimeoutStopSec=60

[Install]
WantedBy=default.target
"""


def render_nats(instance: str, image: str, runtime_dir: str) -> str:
    return f"""[Unit]
Description=Booeluo Backend NATS JetStream ({instance})
After={instance}-internal-network.service
Requires={instance}-internal-network.service

[Container]
ContainerName={instance}-nats
Image={image}
User=65532:65532
Network={instance}-internal.network
ReadOnly=true
DropCapability=ALL
NoNewPrivileges=true
Tmpfs=/tmp:rw,noexec,nosuid,nodev,size=32m
Volume={instance}-nats.volume:/data:Z,U
Volume={runtime_dir}/nats:/run/secrets/nats:ro,Z
Exec=-ec 'grep -q "[^[:space:]]" /run/secrets/nats/jetstream.key && {{ IFS= read -r NATS_JETSTREAM_KEY < /run/secrets/nats/jetstream.key || true; }} && export NATS_JETSTREAM_KEY && exec nats-server --config /run/secrets/nats/nats-server.conf'
HealthCmd=wget -q -O /dev/null http://127.0.0.1:8222/healthz?js-enabled-only=true
HealthInterval=5s
HealthTimeout=3s
HealthRetries=12
HealthStartPeriod=10s
PodmanArgs=--entrypoint=/bin/sh --memory=512m --pids-limit=256 --cpus=1.0
Label=io.booeluo.managed=true
Label=io.booeluo.service=booeluo-backend
Label=io.booeluo.instance={instance}
Label=io.booeluo.role=nats

[Service]
Restart=on-failure
RestartSec=5
TimeoutStopSec=30

[Install]
WantedBy=default.target
"""


def render_role(
    instance: str,
    role: str,
    image: str,
    mem: str,
    pids: str,
    cpus: str,
    is_api: bool,
    mounts_artifacts: bool,
    needs_peer_net: bool,
    config_file: str,
    runtime_dir: str,
    api_port: int,
    publish_loopback: bool,
    platform_network: str,
    bundled_postgres: bool,
    bundled_nats: bool,
    transport_mode: str,
    proxy_url: str,
) -> str:
    after_units = [f"{instance}-internal-network.service"]
    if bundled_postgres:
        after_units.append(f"{instance}-postgres.service")
    if bundled_nats and role in (
        "outbox",
        "coordinator",
        "worker-embedding",
        "worker-vision",
        "worker-attributes",
        "worker-ingestion",
        "worker-metadata",
    ):
        after_units.append(f"{instance}-nats.service")

    lines = [
        "[Unit]",
        f"Description=Booeluo Backend role {role} ({instance})",
        f"After={' '.join(after_units)}",
        f"Requires={instance}-internal-network.service",
        "",
        "[Container]",
        f"ContainerName={instance}-{role}",
        f"Image={image}",
        "User=65532:65532",
        "ReadOnly=true",
        "DropCapability=ALL",
        "NoNewPrivileges=true",
        f"Network={instance}-internal.network",
    ]
    if platform_network and (is_api or needs_peer_net):
        lines.append(f"Network={platform_network}")
    if is_api and publish_loopback:
        lines.append(f"PublishPort=127.0.0.1:{api_port}:8080")

    lines.extend([
        "Tmpfs=/tmp:rw,noexec,nosuid,nodev,size=32m",
        f"Volume={config_file}:/etc/booeluo/config.yaml:ro,Z",
        f"Volume={runtime_dir}/secrets:/run/secrets:ro,Z",
        f"Volume={runtime_dir}/tls:/run/tls:ro,Z",
    ])
    if bundled_nats and role != "api":
        # deploy/nats/nats-server.conf maps each role's certificate subject to
        # its own ACL (verify_and_map), so roles cannot share one identity.
        # Each container receives only its own pair (deploy/nats-pki.sh).
        for ext in ("crt", "key"):
            lines.append(f"Volume={runtime_dir}/nats/{role}.{ext}:/run/nats-client/tls.{ext}:ro,Z")
        lines.append("Environment=BOOELUO_NATS_TLS_CERT_FILE=/run/nats-client/tls.crt")
        lines.append("Environment=BOOELUO_NATS_TLS_KEY_FILE=/run/nats-client/tls.key")
    if role == "worker-embedding":
        # The fixture root is mandatory but only serves registered test
        # fixtures: an empty read-only directory is the standalone default.
        lines.append("Tmpfs=/var/lib/booeluo/fixtures:ro,noexec,nosuid,nodev,size=1m,mode=0555")
    if is_api:
        lines.append(f"Volume={instance}-staging.volume:/var/lib/booeluo/staging:Z")
    elif role in ("worker-embedding", "worker-ingestion"):
        lines.append(f"Volume={instance}-staging.volume:/var/lib/booeluo/staging:ro,Z")
    if mounts_artifacts:
        mode = "Z" if role == "worker-attributes" else "ro,Z"
        lines.append(f"Volume={instance}-artifacts.volume:/var/lib/booeluo/artifacts:{mode}")

    lines.append("Environment=BOOELUO_CONFIG=/etc/booeluo/config.yaml")
    if is_api:
        lines.append("Environment=BOOELUO_API_LISTEN_ADDRESS=0.0.0.0:8080")
    if transport_mode == "explicit_proxy":
        lines.append("Environment=BOOELUO_FEDERATION_OIDC_TRANSPORT_MODE=explicit_proxy")
        lines.append("Environment=BOOELUO_FEDERATION_DELEGATION_TRANSPORT_MODE=explicit_proxy")
        lines.append("Environment=BOOELUO_FEDERATION_OPENBAO_TRANSPORT_MODE=explicit_proxy")
        lines.append("Environment=BOOELUO_FEDERATION_CORE_TRANSPORT_MODE=explicit_proxy")
        if proxy_url:
            lines.append(f"Environment=BOOELUO_FEDERATION_OIDC_PROXY_URL={proxy_url}")
            lines.append(f"Environment=BOOELUO_FEDERATION_DELEGATION_PROXY_URL={proxy_url}")
            lines.append(f"Environment=BOOELUO_FEDERATION_OPENBAO_PROXY_URL={proxy_url}")
            lines.append(f"Environment=BOOELUO_FEDERATION_CORE_PROXY_URL={proxy_url}")

    lines.extend([
        # Exec form: the role images are built from scratch and have no shell.
        'HealthCmd=["/app","-healthcheck"]',
        "HealthInterval=10s",
        "HealthTimeout=8s",
        "HealthRetries=3",
        "HealthStartPeriod=60s",
        f"PodmanArgs=--memory={mem} --pids-limit={pids} --cpus={cpus}",
        "Label=io.booeluo.managed=true",
        "Label=io.booeluo.service=booeluo-backend",
        f"Label=io.booeluo.instance={instance}",
        f"Label=io.booeluo.role={role}",
        "",
        "[Service]",
        "Restart=on-failure",
        "RestartSec=5",
        "TimeoutStopSec=45",
        "",
        "[Install]",
        "WantedBy=default.target",
        "",
    ])
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(description="Render Rootless Podman Quadlets for booeluo-backend")
    p.add_argument("--output", required=True, help="Empty staging output directory")
    p.add_argument("--instance", default="booeluo-backend")
    p.add_argument("--image-repo", default="localhost/booeluo-backend")
    p.add_argument("--image-tag", default="local")
    p.add_argument("--postgres-image", default=DEFAULT_POSTGRES_IMAGE)
    p.add_argument("--nats-image", default=DEFAULT_NATS_IMAGE)
    p.add_argument("--config-file", required=True)
    p.add_argument("--runtime-dir", required=True)
    p.add_argument("--api-port", type=int, default=18080)
    p.add_argument("--publish-loopback", action=argparse.BooleanOptionalAction, default=True)
    p.add_argument("--bundled-infra", action=argparse.BooleanOptionalAction, default=None,
                   help="Deprecated alias setting both --bundled-postgres and --bundled-nats")
    p.add_argument("--bundled-postgres", action=argparse.BooleanOptionalAction, default=None)
    p.add_argument("--bundled-nats", action=argparse.BooleanOptionalAction, default=None)
    p.add_argument("--platform-network", default="")
    p.add_argument("--transport-mode", choices=("native_tls", "explicit_proxy"), default="native_tls")
    p.add_argument("--proxy-url", default="")
    args = p.parse_args(argv)

    if not INSTANCE_RE.match(args.instance):
        print(f"error: invalid instance name {args.instance!r}", file=sys.stderr)
        return 2
    if not (1024 <= args.api_port <= 65535):
        print(f"error: api-port {args.api_port} must be an unprivileged port (1024..65535)", file=sys.stderr)
        return 2
    if args.platform_network and not NETWORK_RE.match(args.platform_network):
        print(f"error: invalid platform-network {args.platform_network!r}", file=sys.stderr)
        return 2
    if args.transport_mode == "explicit_proxy" and not args.proxy_url:
        print("error: --proxy-url is required when --transport-mode=explicit_proxy", file=sys.stderr)
        return 2
    if args.transport_mode == "native_tls" and args.proxy_url:
        print("error: --proxy-url is forbidden when --transport-mode=native_tls", file=sys.stderr)
        return 2

    try:
        config_file = validate_path("config-file", args.config_file)
        runtime_dir = validate_path("runtime-dir", args.runtime_dir)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        print(f"error: output directory {out} must be empty", file=sys.stderr)
        return 2

    written: list[str] = []

    def emit(name: str, content: str) -> None:
        (out / name).write_text(content, encoding="utf-8")
        written.append(name)

    emit(f"{args.instance}-internal.network", render_network(args.instance))
    emit(f"{args.instance}-staging.volume", render_volume(args.instance, "staging"))
    emit(f"{args.instance}-artifacts.volume", render_volume(args.instance, "artifacts"))

    fallback_infra = True if args.bundled_infra is None else args.bundled_infra
    bundled_postgres = fallback_infra if args.bundled_postgres is None else args.bundled_postgres
    bundled_nats = fallback_infra if args.bundled_nats is None else args.bundled_nats

    if bundled_postgres:
        if not IMAGE_RE.match(args.postgres_image):
            print("error: invalid bundled postgres image reference", file=sys.stderr)
            return 2
        emit(f"{args.instance}-postgres.volume", render_volume(args.instance, "postgres"))
        emit(f"{args.instance}-postgres.container", render_postgres(args.instance, args.postgres_image, runtime_dir))

    if bundled_nats:
        if not IMAGE_RE.match(args.nats_image):
            print("error: invalid bundled nats image reference", file=sys.stderr)
            return 2
        emit(f"{args.instance}-nats.volume", render_volume(args.instance, "nats"))
        emit(f"{args.instance}-nats.container", render_nats(args.instance, args.nats_image, runtime_dir))

    for role, mem, pids, cpus, is_api, mounts_artifacts, needs_peer_net in ROLE_SPECS:
        image = f"{args.image_repo}/processing-{role}:{args.image_tag}"
        if not IMAGE_RE.match(image):
            print(f"error: invalid role image reference {image!r}", file=sys.stderr)
            return 2
        emit(
            f"{args.instance}-{role}.container",
            render_role(
                instance=args.instance,
                role=role,
                image=image,
                mem=mem,
                pids=pids,
                cpus=cpus,
                is_api=is_api,
                mounts_artifacts=mounts_artifacts,
                needs_peer_net=needs_peer_net,
                config_file=config_file,
                runtime_dir=runtime_dir,
                api_port=args.api_port,
                publish_loopback=args.publish_loopback,
                platform_network=args.platform_network,
                bundled_postgres=bundled_postgres,
                bundled_nats=bundled_nats,
                transport_mode=args.transport_mode,
                proxy_url=args.proxy_url,
            ),
        )

    # Ownership marker verified by install-quadlets / uninstall-quadlets.
    emit(".booeluo-backend-managed", f"instance={args.instance}\nservice=booeluo-backend\n")
    print(f"rendered {len(written)} files for instance {args.instance} into {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
