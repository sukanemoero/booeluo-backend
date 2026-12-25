#!/usr/bin/env python3
"""Unit tests for scripts/render-quadlets.py and Rootless Podman Quadlet security baseline."""
from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RENDERER = ROOT / "scripts/render-quadlets.py"
EXPECTED_PG_IMAGE = (
    "docker.io/pgvector/pgvector:0.8.7-pg18-bookworm"
    "@sha256:38681dc6eaf55308e2a4c6de392d131652dcfac70e1263e35cd9b5ea3fe39782"
)
EXPECTED_NATS_IMAGE = (
    "docker.io/library/nats:2.15.3-alpine3.22"
    "@sha256:558394a23dd3c36f2d3a64b51865fd09908010e80a542cea5e75c2af543ed62a"
)
ALL_ROLES = (
    "api",
    "coordinator",
    "outbox",
    "worker-embedding",
    "worker-vision",
    "worker-attributes",
    "worker-ingestion",
    "worker-metadata",
)


def run_renderer(out_dir: Path, *extra_args: str) -> subprocess.CompletedProcess[str]:
    cmd = [
        sys.executable,
        "-B",
        str(RENDERER),
        "--output",
        str(out_dir),
        "--config-file",
        "/tmp/booeluo-test/config.yaml",
        "--runtime-dir",
        "/tmp/booeluo-test/runtime",
        *extra_args,
    ]
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=30)


class RenderQuadletsTests(unittest.TestCase):
    def test_default_render_security_baseline_and_workers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "units"
            res = run_renderer(out)
            self.assertEqual(res.returncode, 0, res.stderr)

            # Private internal network.
            net = (out / "booeluo-backend-internal.network").read_text(encoding="utf-8")
            self.assertIn("Internal=true\n", net)

            # All 8 Go roles including ingestion and metadata workers.
            for role in ALL_ROLES:
                unit = (out / f"booeluo-backend-{role}.container").read_text(encoding="utf-8")
                self.assertIn("User=65532:65532\n", unit)
                self.assertIn("ReadOnly=true\n", unit)
                self.assertIn("DropCapability=ALL\n", unit)
                self.assertIn("NoNewPrivileges=true\n", unit)
                self.assertIn("Network=booeluo-backend-internal.network\n", unit)
                self.assertNotIn("Privileged=true", unit)
                self.assertNotIn("Network=host", unit)
                self.assertNotIn("podman.sock", unit)
                self.assertNotIn("docker.sock", unit)

            # API loopback-only port; zero published ports on PG and NATS.
            api = (out / "booeluo-backend-api.container").read_text(encoding="utf-8")
            self.assertIn("PublishPort=127.0.0.1:18080:8080\n", api)

            pg = (out / "booeluo-backend-postgres.container").read_text(encoding="utf-8")
            self.assertIn(f"Image={EXPECTED_PG_IMAGE}\n", pg)
            self.assertIn("User=999:999\n", pg)
            self.assertIn("ReadOnly=true\n", pg)
            self.assertIn("DropCapability=ALL\n", pg)
            self.assertNotIn("AddCapability=", pg)
            self.assertIn("NoNewPrivileges=true\n", pg)
            self.assertIn("Volume=booeluo-backend-postgres.volume:/var/lib/postgresql:Z,U\n", pg)
            # TLS only: no "host" (plaintext) rule, key readable through group 0.
            self.assertIn("Volume=/tmp/booeluo-test/runtime/postgres:/run/secrets/postgres:ro,Z\n", pg)
            self.assertIn("--group-add=0 ", pg)
            self.assertIn("-c ssl=on ", pg)
            self.assertIn("-c hba_file=/tmp/pg_hba.conf ", pg)
            self.assertIn('"hostssl all all all scram-sha-256"', pg)
            self.assertNotRegex(pg, r"\bhost(nossl)? all")
            self.assertNotIn("postgres-ca", pg)
            self.assertNotIn("PublishPort=", pg)
            self.assertNotIn("podman.sock", pg)
            self.assertNotIn("docker.sock", pg)

            nats = (out / "booeluo-backend-nats.container").read_text(encoding="utf-8")
            self.assertIn(f"Image={EXPECTED_NATS_IMAGE}\n", nats)
            self.assertIn("User=65532:65532\n", nats)
            self.assertIn("ReadOnly=true\n", nats)
            self.assertIn("DropCapability=ALL\n", nats)
            self.assertIn("NoNewPrivileges=true\n", nats)
            self.assertIn("Volume=booeluo-backend-nats.volume:/data:Z,U\n", nats)
            self.assertIn("Volume=/tmp/booeluo-test/runtime/nats:/run/secrets/nats:ro,Z\n", nats)
            self.assertIn("NATS_JETSTREAM_KEY", nats)
            self.assertIn("/run/secrets/nats/jetstream.key", nats)
            self.assertIn("/run/secrets/nats/nats-server.conf", nats)
            self.assertNotIn("PublishPort=", nats)
            self.assertNotIn("podman.sock", nats)
            self.assertNotIn("docker.sock", nats)

    def test_independent_bundled_postgres_and_nats(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_pg_only = Path(tmp) / "pg-only"
            res = run_renderer(out_pg_only, "--bundled-postgres", "--no-bundled-nats")
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertTrue((out_pg_only / "booeluo-backend-postgres.container").exists())
            self.assertFalse((out_pg_only / "booeluo-backend-nats.container").exists())
            self.assertNotIn(
                "booeluo-backend-nats.service",
                (out_pg_only / "booeluo-backend-outbox.container").read_text(encoding="utf-8"),
            )

            out_nats_only = Path(tmp) / "nats-only"
            res = run_renderer(out_nats_only, "--no-bundled-postgres", "--bundled-nats")
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertFalse((out_nats_only / "booeluo-backend-postgres.container").exists())
            self.assertTrue((out_nats_only / "booeluo-backend-nats.container").exists())
            self.assertNotIn(
                "booeluo-backend-postgres.service",
                (out_nats_only / "booeluo-backend-api.container").read_text(encoding="utf-8"),
            )

            out_none = Path(tmp) / "none"
            res = run_renderer(out_none, "--no-bundled-postgres", "--no-bundled-nats")
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertFalse((out_none / "booeluo-backend-postgres.container").exists())
            self.assertFalse((out_none / "booeluo-backend-nats.container").exists())

    def test_bundled_nats_gives_each_role_only_its_own_identity(self) -> None:
        """nats-server.conf maps every certificate subject to its own ACL."""
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "units"
            self.assertEqual(run_renderer(out).returncode, 0)
            conf = (ROOT / "deploy/nats/nats-server.conf").read_text(encoding="utf-8")
            for role in ALL_ROLES:
                unit = (out / f"booeluo-backend-{role}.container").read_text(encoding="utf-8")
                pairs = [line for line in unit.splitlines() if "/runtime/nats/" in line]
                if role == "api":
                    self.assertEqual(pairs, [])
                    continue
                self.assertEqual(pairs, [
                    f"Volume=/tmp/booeluo-test/runtime/nats/{role}.{ext}:/run/nats-client/tls.{ext}:ro,Z"
                    for ext in ("crt", "key")
                ])
                self.assertIn("Environment=BOOELUO_NATS_TLS_CERT_FILE=/run/nats-client/tls.crt\n", unit)
                self.assertIn("Environment=BOOELUO_NATS_TLS_KEY_FILE=/run/nats-client/tls.key\n", unit)
                self.assertIn(f"CN=nats_{role.replace('-', '_')},O=booeluo-local", conf)

            # An external NATS keeps the identity of the operator's YAML.
            ext_out = Path(tmp) / "external"
            self.assertEqual(run_renderer(ext_out, "--no-bundled-nats").returncode, 0)
            unit = (ext_out / "booeluo-backend-outbox.container").read_text(encoding="utf-8")
            self.assertNotIn("nats-client", unit)

    def test_role_health_command_needs_no_shell(self) -> None:
        """A plain string becomes CMD-SHELL, which the scratch images cannot run."""
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "units"
            self.assertEqual(run_renderer(out).returncode, 0)
            for role in ALL_ROLES:
                unit = (out / f"booeluo-backend-{role}.container").read_text(encoding="utf-8")
                self.assertIn('HealthCmd=["/app","-healthcheck"]\n', unit)

    def test_worker_input_mounts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "units"
            self.assertEqual(run_renderer(out).returncode, 0)

            def unit(role: str) -> str:
                return (out / f"booeluo-backend-{role}.container").read_text(encoding="utf-8")

            staging = "Volume=booeluo-backend-staging.volume:/var/lib/booeluo/staging"
            self.assertIn(f"{staging}:Z\n", unit("api"))
            for role in ("worker-embedding", "worker-ingestion"):
                self.assertIn(f"{staging}:ro,Z\n", unit(role))
            for role in ("worker-vision", "worker-metadata", "worker-attributes", "outbox", "coordinator"):
                self.assertNotIn(staging, unit(role))
            self.assertIn("Tmpfs=/var/lib/booeluo/fixtures:ro,", unit("worker-embedding"))

    def test_integrated_example_is_fail_closed_and_matches_mounts(self) -> None:
        example = (ROOT / "deploy/config/booeluo.integrated.example.yaml").read_text(encoding="utf-8")
        for line in (
            "    require_client_cert: true",
            "    client_ca_file: /run/tls/ca.crt",
            "    healthcheck_cert_file: /run/tls/workload.crt",
            "  listen_address: 127.0.0.1:9100",
            "  fixture_root: /var/lib/booeluo/fixtures",
            "    staging_root: /var/lib/booeluo/staging",
            "  artifact_root: /var/lib/booeluo/artifacts",
        ):
            self.assertIn(line + "\n", example)

    def test_explicit_proxy_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "bad"
            res = run_renderer(bad, "--transport-mode", "explicit_proxy")
            self.assertEqual(res.returncode, 2)

            bad2 = Path(tmp) / "bad2"
            res2 = run_renderer(bad2, "--transport-mode", "native_tls", "--proxy-url", "http://127.0.0.1:15001")
            self.assertEqual(res2.returncode, 2)

            ok = Path(tmp) / "ok"
            res3 = run_renderer(ok, "--transport-mode", "explicit_proxy", "--proxy-url", "http://127.0.0.1:15001")
            self.assertEqual(res3.returncode, 0, res3.stderr)
            api = (ok / "booeluo-backend-api.container").read_text(encoding="utf-8")
            self.assertIn("Environment=BOOELUO_FEDERATION_CORE_TRANSPORT_MODE=explicit_proxy\n", api)
            self.assertIn("Environment=BOOELUO_FEDERATION_CORE_PROXY_URL=http://127.0.0.1:15001\n", api)

    def test_rejects_privileged_port_and_non_empty_output(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "nonempty"
            out.mkdir()
            (out / "existing").write_text("x", encoding="utf-8")
            self.assertEqual(run_renderer(out).returncode, 2)
            self.assertEqual(run_renderer(Path(tmp) / "privport", "--api-port", "443").returncode, 2)

    def test_backend_env_example_uses_independent_bundled_vars(self) -> None:
        env_example = (ROOT / "deploy/quadlet/backend.env.example").read_text(encoding="utf-8")
        self.assertIn("BACKEND_BUNDLED_POSTGRES=true", env_example)
        self.assertIn("BACKEND_BUNDLED_NATS=true", env_example)
        self.assertNotIn("BACKEND_BUNDLED_INFRA=", env_example)


if __name__ == "__main__":
    unittest.main()
