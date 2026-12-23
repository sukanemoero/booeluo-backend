#!/usr/bin/env python3
"""Daemon-free tests of the native Podman inspection/startup contract."""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("compose_native", ROOT / "deploy/compose-native.py")
native = importlib.util.module_from_spec(spec)
spec.loader.exec_module(native)


def model():
    return native.normalize_model({
        "name": "ignored",
        "services": {
            "postgres": {"image": "postgres", "ports": ["127.0.0.1:5432:5432"]},
            "migrate": {"image": "migrate", "depends_on": {
                "postgres": {"condition": "service_healthy"},
                "external": {"condition": "service_healthy", "required": False}}},
            "api": {"image": "api", "environment": ["TEST=value", "UNSET"],
                    "build": {"args": ["SERVICE=api"]},
                    "volumes": ["./config.yaml:/etc/booeluo/config.yaml:ro,z",
                                "staging:/var/lib/booeluo/staging"],
                    "secrets": ["api_token", {"source": "password", "target": "db"}],
                    "depends_on": {"migrate": {"condition": "service_completed_successfully"}}}},
        "volumes": {"staging": None},
        "secrets": {"api_token": {"file": "./secret"}},
    }, "booeluo-test", "/checkout/deploy")


def record(service, status, health="", exit_code=0, project="booeluo-test", native_label=True):
    labels = {"com.docker.compose.project": project, "com.docker.compose.service": service}
    if native_label:
        labels["io.podman.compose.project"] = project
    return {"Id": "a" * 64, "Name": project + "-" + service + "-1",
            "Config": {"Labels": labels}, "State": {"Status": status,
            "Running": status == "running", "ExitCode": exit_code,
            "Health": {"Status": health}}}


class NativeContract(unittest.TestCase):
    def adapter(self):
        a = native.Native.__new__(native.Native)
        a.engine = "podman"
        a.project = "booeluo-test"
        a._model = model()
        a.command = "up"
        a.args = []
        return a

    def test_version_with_make_global_options(self):
        prefix = ["podman", "--env-file", "/dev/null",
                  "-f", "deploy/compose.yaml", "-f", "deploy/compose.booru.yaml"]
        for flags in ([], ["--short"]):
            with patch.object(native, "execute") as execute, \
                 patch.object(native, "Native") as adapter:
                native.main(prefix + ["version"] + flags)
                execute.assert_called_once_with(["podman", "compose", "version"] + flags)
                adapter.assert_not_called()
        with patch.object(native, "execute") as execute:
            native.main(["podman", "version"])
            execute.assert_called_once_with(["podman", "compose", "version"])

    def test_deployment_gate_with_native_provider(self):
        # Exercise the actual shell wrapper, Python CLI and preflight
        # together. In particular, the gate appends version to the complete
        # Compose prefix; the provider-only diagnostic does not exercise it.
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            engine = work / "podman"
            engine.write_text("""#!/bin/sh
case "$1" in
  version|info|ps) exit 0 ;;
  compose)
    shift
    case " $* " in
      *" version "*) echo 'podman-compose version 1.6.0' ;;
      *" config "*) printf 'name: booeluo-test\\nservices:\\n  api:\\n    image: test\\n' ;;
      *) exit 99 ;;
    esac
    ;;
  *) exit 99 ;;
esac
""")
            engine.chmod(0o755)
            provider = work / "podman-compose"
            provider.write_text("#!/bin/sh\nexit 99\n")
            provider.chmod(0o755)
            compose = work / "compose.yaml"
            compose.write_text("name: booeluo-test\nservices:\n  api:\n    image: test\n")
            env = {"PATH": str(work) + os.pathsep + os.environ["PATH"],
                   "HOME": str(work), "COMPOSE_PROVIDER": "podman-compose"}
            result = subprocess.run(
                ["bash", str(ROOT / "deploy/deployment-check.sh"),
                 "native-regression", str(engine), "go", "none", "wait", "--",
                 "bash", str(ROOT / "deploy/compose-compat.sh"), str(engine), "compose",
                 "--env-file", "/dev/null", "-f", str(compose)],
                env=env, cwd=ROOT, text=True, capture_output=True, timeout=30)
            output = result.stdout + result.stderr
            self.assertEqual(result.returncode, 0, output)
            for step in ("CMP-001", "CMP-002", "CMP-003", "CMP-004"):
                self.assertIn("[PASS] " + step, output)

    def test_builtin_managed_overlay_null_to_scalar(self):
        base = ROOT / "deploy/compose.yaml"
        overlay = ROOT / "deploy/compose.ai-managed.yaml"
        before = base.read_bytes()
        source = native.yaml.safe_load(before)
        self.assertIsNone(source["services"]["api"]["environment"]["BOOELUO_API_UPLOADS_DEFAULT_PLAN"])
        with native.compatible_files([str(base), str(overlay)]) as files:
            copy = Path(files[0])
            self.assertNotEqual(copy, base)
            self.assertEqual(copy.parent, base.parent)
            self.assertEqual(copy.stat().st_mode & 0o777, 0o600)
            rendered_base = native.yaml.safe_load(copy.read_text())
            expected = native.yaml.safe_load(before)
            del expected["services"]["api"]["environment"]["BOOELUO_API_UPLOADS_DEFAULT_PLAN"]
            self.assertEqual(rendered_base, expected)
            self.assertEqual(files[1], str(overlay))
            self.assertEqual(base.read_bytes(), before)
        self.assertFalse(copy.exists())
        with native.compatible_files([str(base)]) as files:
            self.assertEqual(files, [str(base)])

    def test_builtin_legacy_overlay_null_to_scalar(self):
        base = ROOT / "deploy/compose.yaml"
        overlay = ROOT / "deploy/postgres/compose.legacy-superuser.yaml"
        with native.compatible_files([str(base), str(overlay)]) as files:
            source = native.yaml.safe_load(Path(files[0]).read_text())
            self.assertNotIn("BOOELUO_POSTGRES_USER", source["services"]["api"]["environment"])
            self.assertIn("BOOELUO_POSTGRES_USER", source["services"]["worker-ingestion"]["environment"])

    def test_override_example_overlay_null_to_scalar(self):
        base = ROOT / "deploy/compose.yaml"
        overlay = ROOT / "deploy/compose.override.example.yaml"
        before = base.read_bytes()
        source = native.yaml.safe_load(before)
        self.assertIsNone(source["services"]["migrate"]["environment"]["BOOELUO_POSTGRES_CNPG_SECRET_DIR"])
        with native.compatible_files([str(base), str(overlay)]) as files:
            copy = Path(files[0])
            self.assertNotEqual(copy, base)
            rendered_base = native.yaml.safe_load(copy.read_text())
            for svc in ("migrate", "api", "coordinator", "outbox", "worker-embedding",
                        "worker-ingestion", "worker-metadata", "worker-attributes", "worker-vision"):
                self.assertNotIn("BOOELUO_POSTGRES_CNPG_SECRET_DIR",
                                 rendered_base["services"][svc]["environment"])
            self.assertEqual(base.read_bytes(), before)
        self.assertFalse(copy.exists())

    def test_isolated_acceptance_overlay_with_reset_tags(self):
        base = ROOT / "deploy/compose.yaml"
        acc = ROOT / "tests/acceptance/compose.acceptance.yaml"
        iso = ROOT / "tests/acceptance/compose.isolated.yaml"
        with native.compatible_files([str(base), str(acc), str(iso)]) as files:
            rendered_base = native.yaml.safe_load(Path(files[0]).read_text())
            self.assertNotIn("BOOELUO_POSTGRES_HOST", rendered_base["services"]["api"]["environment"])
            self.assertNotIn("BOOELUO_NATS_URL", rendered_base["services"]["outbox"]["environment"])
            self.assertEqual(files[2], str(iso))

    def test_rendered_bare_environment_uses_effective_dotenv_and_shell(self):
        m = native.normalize_model({"services": {"api": {
            "environment": {"BOOELUO_POSTGRES_HOST": None, "OVERRIDE": "explicit",
                            "MISSING": None, "EMPTY": None}}}},
            "test", "/tmp", {"BOOELUO_POSTGRES_HOST": "db.example.invalid",
                            "OVERRIDE": "ignored", "EMPTY": ""})
        self.assertEqual(m["services"]["api"]["environment"], {
            "BOOELUO_POSTGRES_HOST": "db.example.invalid", "OVERRIDE": "explicit",
            "MISSING": None, "EMPTY": ""})
        with self.assertRaises(native.Refusal):
            native.environment({"VALUE": None}, {"VALUE": None})

    def test_status_running_filter(self):
        adapter = self.adapter()
        adapter.command = "ps"
        adapter.args = ["--status", "running", "-q", "postgres"]
        with patch.object(adapter, "selected", return_value=[record("postgres", "running")]) as select, \
             patch("builtins.print") as output:
            adapter.ps()
            select.assert_called_once_with(["postgres"], True, include_oneoffs=False)
            output.assert_called_once_with("a" * 64)

    def test_model_normalization(self):
        m = model()
        self.assertEqual(m["name"], "booeluo-test")
        self.assertEqual(m["services"]["postgres"]["ports"][0],
                         {"host_ip": "127.0.0.1", "published": "5432", "target": 5432, "protocol": "tcp"})
        a = m["services"]["api"]
        self.assertEqual(a["environment"], {"TEST": "value", "UNSET": None})
        self.assertEqual(a["build"]["args"], {"SERVICE": "api"})
        self.assertEqual(a["secrets"][0]["source"], "api_token")
        self.assertEqual(a["volumes"][0]["source"], "/checkout/deploy/config.yaml")
        self.assertTrue(a["volumes"][0]["read_only"])
        self.assertEqual(m["volumes"]["staging"]["name"], "booeluo-test_staging")
        self.assertEqual(m["secrets"]["api_token"]["file"], "/checkout/deploy/secret")

    def test_dependencies_and_optional_profile(self):
        m = model()
        self.assertEqual(native.startup_order(m, ["api"]), ["postgres", "migrate", "api"])
        self.assertEqual(native.startup_order(m, ["api"], True), ["api"])
        m["services"]["migrate"]["depends_on"]["external"]["required"] = True
        with self.assertRaisesRegex(native.Refusal, "missing required"):
            native.startup_order(m, ["api"])

    def test_one_shot_completion_and_error(self):
        a = self.adapter()
        with patch.object(a, "selected", return_value=[record("migrate", "exited")]):
            a.wait("migrate", 0)
        with patch.object(a, "selected", return_value=[record("migrate", "exited", exit_code=3)]):
            with self.assertRaisesRegex(native.Refusal, "exited"):
                a.wait("migrate", 0)
        with patch.object(a, "selected", return_value=[record("api", "exited")]):
            with self.assertRaisesRegex(native.Refusal, "exited"):
                a.wait("api", 0)

    def test_health_timeout_and_foreign_provider(self):
        a = self.adapter()
        with patch.object(a, "selected", return_value=[record("postgres", "running", "starting")]):
            with self.assertRaisesRegex(native.Refusal, "timeout"):
                a.wait("postgres", 0, "service_healthy")
        with patch.object(a, "selected", return_value=[record("postgres", "running", "unhealthy")]):
            with self.assertRaisesRegex(native.Refusal, "unhealthy"):
                a.wait("postgres", 1e12, "service_healthy")
        restarting = record("postgres", "restarting")
        restarting["RestartCount"] = 5
        with patch.object(a, "selected", return_value=[restarting]):
            with self.assertRaisesRegex(native.Refusal, "restart loop"):
                a.wait("postgres", 1e12, "service_healthy")
        with self.assertRaisesRegex(native.Refusal, "another Compose provider"):
            a.native_only([record("api", "running", native_label=False)])

    def test_targeted_up_waits_before_dependents(self):
        a = self.adapter()
        with patch.object(a, "inspect", return_value=[]), patch.object(a, "call") as call, \
             patch.object(a, "wait") as wait:
            a.up(["-d", "--wait", "--wait-timeout", "10", "--no-recreate", "api"])
            self.assertEqual([c.args[0] for c in call.call_args_list], [
                ["up", "-d", "--no-deps", "--no-recreate", "postgres"],
                ["up", "-d", "--no-deps", "--no-recreate", "migrate"],
                ["up", "-d", "--no-deps", "--no-recreate", "api"]])
            self.assertEqual(wait.call_args_list[-1].args[0], "api")
        with patch.object(a, "inspect", return_value=[]), patch.object(a, "call") as call, \
             patch.object(a, "wait", side_effect=native.Refusal("failed migration")):
            with self.assertRaises(native.Refusal):
                a.up(["-d", "--wait", "api"])
            self.assertEqual(call.call_count, 1)

    def test_invalid_model_or_port_refuses(self):
        for p in ("abc:5432", "5432-5433", "65536"):
            if p == "abc:5432":
                # Preserve the malformed published value for the bootstrap guard.
                self.assertEqual(native.port(p)["published"], "abc")
            else:
                with self.assertRaises(native.Refusal):
                    native.port(p)
        with self.assertRaises(native.Refusal):
            native.normalize_model({"services": {"api": None}}, "test", "/tmp")

    def test_project_override_and_env_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base / "compose.yaml").write_text("name: base\nservices: {}\n")
            (base / ".env").write_text("COMPOSE_PROJECT_NAME=dotenv\n")
            with patch.dict(os.environ, {"COMPOSE_PROJECT_NAME": "env"}, clear=True):
                a = native.Native("podman", ["-f", str(base / "compose.yaml"),
                                             "-p", "explicit", "config", "--quiet"])
                self.assertEqual(a.project, "explicit")
                self.assertIn("--in-pod=false", a.prefix)
            with patch.dict(os.environ, {}, clear=True):
                a = native.Native("podman", ["-f", str(base / "compose.yaml"), "config", "--quiet"])
                self.assertEqual(a.project, "dotenv")

    def test_repo_root_dotenv_ignores_deploy_dotenv(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            deploy = root / "deploy"
            deploy.mkdir()
            compose = deploy / "compose.yaml"
            compose.write_text("name: base\nservices: {}\n")
            (deploy / ".env").write_text("COMPOSE_PROJECT_NAME=ignored\n")
            args = ["-f", str(compose), "config", "--quiet"]
            with patch.dict(os.environ, {}, clear=True), patch.object(native, "__file__", str(deploy / "compose-native.py")):
                a = native.Native("podman", args)
                self.assertEqual(a.project, "base")
                self.assertIn("/dev/null", a.prefix)
                (root / ".env").write_text("COMPOSE_PROJECT_NAME=rootdot\n")
                a = native.Native("podman", args)
                self.assertEqual(a.project, "rootdot")
                self.assertIn(str(root / ".env"), a.prefix)
                a = native.Native("podman", ["--env-file", "/dev/null"] + args)
                self.assertEqual(a.project, "base")

    def test_normal_down_never_removes_volumes(self):
        a = self.adapter()
        a.command = "down"
        a.args = ["--timeout", "60"]
        with patch.object(a, "selected", return_value=[record("api", "running")]), \
             patch.object(a, "inspect", return_value=[]), \
             patch.object(a, "engine_call", return_value="") as engine:
            a.control()
            commands = [c.args[0] for c in engine.call_args_list]
            self.assertTrue(any(c[0] == "stop" for c in commands))
            self.assertTrue(any(c[0] == "rm" for c in commands))
            self.assertFalse(any("volume" in c or "-v" in c for c in commands))


if __name__ == "__main__":
    unittest.main()
