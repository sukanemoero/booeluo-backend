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
