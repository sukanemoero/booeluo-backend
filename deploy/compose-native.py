#!/usr/bin/env python3
"""Narrow Compose compatibility adapter for the booeluo local deployment.

The selected native provider renders and applies the real Compose files.
Normalize the inspection contract and bridge incompatible scalar environment
overrides in private, unexpanded input copies when needed. Start dependencies explicitly so missing optional profiles and
successful one-shot migrations are not mistaken for unhealthy running services.
"""
import json
import os
import re
import subprocess
import tempfile
from contextlib import contextmanager
import sys
import time
from pathlib import Path

try:
    import yaml
    from dotenv import dotenv_values
except ImportError:
    sys.exit("compose compatibility: install Python 3, PyYAML and python-dotenv")


class Refusal(Exception):
    pass


PROJECT_RE = re.compile(r"[a-z0-9][a-z0-9_-]*\Z")
SERVICE_RE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*\Z")
ID_RE = re.compile(r"[0-9a-f]{12,64}\Z")
PROFILES = (
    "bundled", "bundled-postgres", "bundled-postgres-booru", "bundled-nats",
    "booru", "ingestion", "metadata", "semantic", "provision", "booru-provision",
)


def require(ok, message):
    if not ok:
        raise Refusal(message)


def execute(args, capture=False, private=False, timeout=None):
    result = subprocess.run(
        args, text=True, stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.DEVNULL if private else None, timeout=timeout, check=False,
    )
    if result.returncode:
        # Never include a command, model, environment or provider stderr in a
        # configuration failure. It may contain passwords or other credentials.
        raise Refusal("provider/engine command failed (exit %d)" % result.returncode)
    return result.stdout if capture else None


def mapping(value):
    if value is None:
        return {}
    require(isinstance(value, dict), "expected a Compose mapping")
    return value


def path_at(base, value):
    require(isinstance(value, str) and value and not any(c in value for c in "\r\n\0"),
            "invalid Compose path")
    return os.path.abspath(os.path.join(base, os.path.expanduser(value)))


def environment(value, passthrough=None):
    if isinstance(value, list):
        result = {}
        for entry in value:
            require(isinstance(entry, str), "invalid environment entry")
            key, sep, val = entry.partition("=")
            result[key] = val if sep else None
        value = result
    result = {}
    for key, val in mapping(value).items():
        # Native run uses its merged dotenv + shell environment for bare
        # names; config leaves them null. Guards must see the value actually
        # passed to the container, especially database and NATS endpoints.
        if val is None and passthrough is not None and key in passthrough:
            val = passthrough[key]
            require(val is not None, "bare dotenv assignment for a service environment variable is unsupported")
        require(isinstance(key, str) and (val is None or isinstance(val, (str, int, float, bool))),
                "invalid environment entry")
        result[key] = ("true" if val else "false") if isinstance(val, bool) else (
            None if val is None else str(val))
    return result


def mount(base, entry):
    if isinstance(entry, str):
        parts = entry.split(":")
        require(1 <= len(parts) <= 3, "unsupported short mount")
        if len(parts) == 1:
            result = {"type": "volume", "target": parts[0]}
        else:
            source, target = parts[:2]
            kind = "bind" if source.startswith(("/", ".", "~")) else "volume"
            result = {"type": kind, "source": source, "target": target}
            if len(parts) == 3:
                opts = parts[2].split(",")
                result["read_only"] = "ro" in opts
                if kind == "bind":
                    labels = [x for x in opts if x in ("z", "Z")]
                    if labels:
                        result["bind"] = {"selinux": labels[0]}
    else:
        result = dict(mapping(entry))
    require(isinstance(result.get("target"), str) and result["target"].startswith("/"),
            "invalid mount target")
    if result.get("type") == "bind":
        result["source"] = path_at(base, result.get("source"))
    return result


def port(entry):
    if isinstance(entry, dict):
        result = dict(entry)
    else:
        require(isinstance(entry, (str, int)) and not isinstance(entry, bool),
                "unsupported port binding")
        value, _, protocol = str(entry).partition("/")
        # rsplit also accepts bracketed IPv6 without splitting the host.
        fields = value.rsplit(":", 2)
        result = {"target": fields[-1], "protocol": protocol or "tcp"}
        if len(fields) >= 2:
            result["published"] = fields[-2]
        if len(fields) == 3:
            result["host_ip"] = fields[0].strip("[]")
    target = str(result.get("target", ""))
    require(target.isascii() and target.isdecimal() and 1 <= int(target) <= 65535,
            "port ranges and invalid targets are unsupported by the native adapter")
    result["target"] = int(target)
    if "published" in result:
        result["published"] = str(result["published"])
    return result


def normalize_model(raw, project, base, passthrough=None):
    model = dict(mapping(raw))
    model["name"] = project
    require(isinstance(model.get("services"), dict), "invalid provider services model")
    for service, val in model["services"].items():
        require(isinstance(service, str) and SERVICE_RE.fullmatch(service),
                "invalid service name")
        require(isinstance(val, dict), "invalid service definition")
        spec = val
        # Native config has already expanded anchors, overlays, interpolation
        # and profiles. Extends may be resolved later by the provider; do not
        # trust a partially rendered model for a protected operation.
        require("extends" not in spec, "native adapter does not support extends")
        spec["environment"] = environment(spec.get("environment"), passthrough)
        if isinstance(spec.get("build"), dict) and "args" in spec["build"]:
            spec["build"]["args"] = environment(spec["build"]["args"])
        if "secrets" in spec:
            require(isinstance(spec["secrets"], list), "invalid service secrets")
            spec["secrets"] = [{"source": x, "target": x} if isinstance(x, str)
                               else dict(mapping(x)) for x in spec["secrets"]]
        spec["volumes"] = [mount(base, x) for x in spec.get("volumes") or []]
        spec["ports"] = [port(x) for x in spec.get("ports") or []]
        deps = spec.get("depends_on") or {}
        if isinstance(deps, list):
            deps = {x: {"condition": "service_started"} for x in deps}
        spec["depends_on"] = {
            name: mapping(options) for name, options in mapping(deps).items()
        }
    for kind in ("volumes", "secrets", "networks"):
        model[kind] = {
            name: dict(mapping(val)) for name, val in mapping(model.get(kind)).items()
        }
    for name, val in model["volumes"].items():
        external = val.get("external")
        if isinstance(external, dict):
            val.setdefault("name", external.get("name", name))
        else:
            val.setdefault("name", name if external else project + "_" + name)
    for val in model["secrets"].values():
        if "file" in val:
            val["file"] = path_at(base, val["file"])
    return model


def split_global(args):
    """Parse the intentionally small global grammar used in deploy/*.mk."""
    files, flags = [], []
    project, env_file, project_dir = None, None, None
    index = 0
    while index < len(args) and args[index].startswith("-"):
        opt = args[index]
        key, eq, val = opt.partition("=")
        require(key in ("-f", "--file", "-p", "--project-name", "--env-file",
                        "--project-directory", "--profile"), "unsupported native global option")
        if not eq:
            index += 1
            require(index < len(args), "missing Compose option argument")
            val = args[index]
        if key in ("-f", "--file"):
            files.append(val)
        elif key in ("-p", "--project-name"):
            project = val
        elif key == "--env-file":
            env_file = val
        elif key == "--project-directory":
            project_dir = val
        elif key == "--profile":
            for prof in PROFILES if val == "*" else (val,):
                flags.extend(("--profile", prof))
        index += 1
    require(index < len(args), "missing Compose subcommand")
    return files, flags, project, env_file, project_dir, args[index], args[index + 1:]


def dependencies(model, service):
    services = model["services"]
    require(service in services, "service is not in the active Compose profiles: " + service)
    for dep, options in services[service]["depends_on"].items():
        if dep not in services:
            require(options.get("required") is False,
                    "missing required Compose dependency: " + dep)
            continue
        yield dep, options.get("condition", "service_started")


def startup_order(model, targets, no_deps=False):
    order, active, complete = [], set(), set()

    def visit(name):
        require(name in model["services"], "unknown or inactive service: " + name)
        require(name not in active, "Compose dependency cycle")
        if name in complete:
            return
        active.add(name)
        if not no_deps:
            for dep, _ in dependencies(model, name):
                visit(dep)
        active.remove(name)
        complete.add(name)
        order.append(name)

    for target in targets:
        visit(target)
    return order


# podman-compose 1.6.0's rec_merge_one rejects scalar type changes,
# including a valid Compose null (pass-through environment variable) to
# string override. Apply only this compatibility fix to the known repository
# overlays, before interpolation, and let the native provider render AND run
# the resulting input. Never change the user's source YAML.
@contextmanager
def compatible_files(files):
    base_file = Path(__file__).resolve().parent / "compose.yaml"
    builtin = {
        base_file.parent / "compose.ai-managed.yaml",
        base_file.parent / "postgres" / "compose.legacy-superuser.yaml",
    }
    if Path(files[0]).resolve() != base_file:
        yield files
        return
    if not any(Path(file).resolve() in builtin for file in files[1:]):
        yield files
        return

    with open(files[0], encoding="utf-8") as stream:
        base = mapping(yaml.safe_load(stream))
    services = mapping(base.get("services"))
    changed = False
    # For these shipped overlays an explicit scalar replacing a null has
    # exactly the intended precedence. Keep all other keys and interpolation
    # unchanged. Do not attempt to implement general Compose merge semantics.
    for file in files[1:]:
        if Path(file).resolve() not in builtin:
            continue
        with open(file, encoding="utf-8") as stream:
            overlay = mapping(yaml.safe_load(stream))
        for name, value in mapping(overlay.get("services")).items():
            if name not in services:
                continue
            later = mapping(mapping(value).get("environment"))
            earlier = mapping(mapping(services[name]).get("environment"))
            overlap = [key for key, val in later.items()
                       if key in earlier and earlier[key] is None
                       and isinstance(val, (str, int, float, bool))]
            if not overlap:
                continue
            # YAML anchors can share the same mapping between services.
            # Copy before editing so only the overridden service changes.
            service = dict(services[name])
            service["environment"] = {k: v for k, v in earlier.items() if k not in overlap}
            services[name] = service
            changed = True
    if not changed:
        yield files
        return

    # The first file's parent defines all Compose relative paths. A private
    # sibling preserves bind/build/secret path resolution and is removed on
    # both success and failure. It contains no interpolated model or values.
    temp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8",
                prefix=".compose-native-", suffix=".yaml",
                dir=Path(files[0]).parent, delete=False) as stream:
            temp = stream.name
            yaml.safe_dump(base, stream, sort_keys=False)
        yield [temp] + list(files[1:])
    finally:
        if temp is not None:
            Path(temp).unlink(missing_ok=True)


class Native:
    def __init__(self, engine, args):
        self.engine = engine
        files, profiles, project, env_file, project_dir, self.command, self.args = split_global(args)
        require(not os.environ.get("COMPOSE_PROJECT_DIR"),
                "COMPOSE_PROJECT_DIR environment override is unsupported; use explicit files")
        require(not os.environ.get("CONTAINER_HOST") and not os.environ.get("CONTAINER_CONNECTION"),
                "native adapter currently supports local Podman only")
        require(files and all(f != "-" for f in files),
                "native adapter requires explicit local Compose files")
        files = [os.path.abspath(f) for f in files]
        base = os.path.dirname(files[0])
        require(project_dir is None or os.path.abspath(project_dir) == base,
                "native project directory must match the first Compose file")
        self.base = base
        self.files = files
        # The repository's deploy/ directory is the relative path base, not
        # the dotenv authority. Explicit files (including /dev/null) win.
        # Keep the ordinary project-local behavior for independent Compose
        # fixtures outside this repository.
        deploy_dir = str(Path(__file__).resolve().parent)
        dotenv_dir = os.path.dirname(deploy_dir) if base == deploy_dir else base
        env_file = os.path.abspath(env_file) if env_file else os.path.join(dotenv_dir, ".env")
        env = dict(dotenv_values(env_file)) if os.path.isfile(env_file) else {}
        env.update(os.environ)
        self.environment = env
        # The repository's first file declares a literal project name. Force
        # the same validated name into EVERY provider call, so the private
        # model and label-based inspections cannot disagree on project scope.
        if project is None:
            project = env.get("COMPOSE_PROJECT_NAME")
        if not project:
            with open(files[0], encoding="utf-8") as stream:
                first = mapping(yaml.safe_load(stream))
            project = first.get("name") or os.path.basename(base).lower()
        require(isinstance(project, str) and PROJECT_RE.fullmatch(project),
                "native adapter requires a literal valid Compose project name")
        self.project = project
        self.prefix = [engine, "compose", "--in-pod=false", "-p", project]
        self.prefix += ["--env-file", env_file if os.path.exists(env_file) else "/dev/null"]
        for file in files:
            self.prefix += ["-f", file]
        self.prefix += profiles
        # Native podman-compose does not understand wildcard profiles in
        # COMPOSE_PROFILES; explicitly expand the project's known profiles.
        if "*" in os.environ.get("COMPOSE_PROFILES", "").split(","):
            self.prefix += [x for p in PROFILES for x in ("--profile", p)]
        self._model = None

    def call(self, args, **kwargs):
        return execute(self.prefix + list(args), **kwargs)

    @contextmanager
    def compatibility_inputs(self):
        original = self.prefix
        with compatible_files(self.files) as files:
            replacements = dict(zip(self.files, files))
            self.prefix = [replacements.get(arg, arg) for arg in original]
            try:
                yield
            finally:
                self.prefix = original

    def model(self):
        if self._model is None:
            value = self.call(["config"], capture=True, private=True)
            try:
                raw = yaml.safe_load(value)
            except yaml.YAMLError:
                raise Refusal("native provider returned invalid YAML") from None
            self._model = normalize_model(raw, self.project, self.base, self.environment)
        return self._model

    def engine_call(self, args, **kwargs):
        return execute([self.engine] + list(args), **kwargs)

    def inspect(self, running=False):
        ids = self.engine_call(["ps"] + ([] if running else ["-a"]) +
                               ["-q", "--filter", "label=com.docker.compose.project=" + self.project],
                               capture=True, private=True).split()
        require(all(ID_RE.fullmatch(x) for x in ids), "unexpected Podman container IDs")
        if not ids:
            return []
        records = json.loads(self.engine_call(["inspect", "--type", "container"] + ids,
                                               capture=True, private=True))
        require(isinstance(records, list) and len(records) == len(ids),
                "unexpected Podman inspect response")
        for item in records:
            labels = item.get("Config", {}).get("Labels") or {}
            require(labels.get("com.docker.compose.project") == self.project,
                    "container is outside the selected Compose project")
        return records

    @staticmethod
    def service(item):
        return (item.get("Config", {}).get("Labels") or {}).get("com.docker.compose.service", "")

    @staticmethod
    def oneoff(item):
        labels = item.get("Config", {}).get("Labels") or {}
        return str(labels.get("com.docker.compose.oneoff", "")).lower() == "true" or bool(
            re.search(r"[-_]tmp[0-9]+$", item.get("Name", "")))

    def native_only(self, items):
        for item in items:
            require((item.get("Config", {}).get("Labels") or {}).get("io.podman.compose.project")
                    == self.project, "project contains containers from another Compose provider; "
                    "use the original provider")

    def selected(self, names, running=False, include_oneoffs=False):
        items = self.inspect(running)
        return [item for item in items if (not names or self.service(item) in names)
                and (include_oneoffs or not self.oneoff(item))]

    def ps(self):
        args = self.args[:]
        all_states = "-a" in args or "--all" in args
        quiet = "-q" in args or "--quiet" in args
        services = "--services" in args
        fmt = None
        status_filter = None
        names = []
        while args:
            arg = args.pop(0)
            if arg in ("-a", "--all", "-q", "--quiet", "--services"):
                continue
            if arg in ("--format", "-f"):
                require(args, "missing ps format")
                fmt = args.pop(0)
            elif arg == "--status":
                require(args and args[0] == "running", "native ps supports --status running")
                status_filter = args.pop(0)
            else:
                require(SERVICE_RE.fullmatch(arg), "unsupported ps argument")
                names.append(arg)
        require(fmt in (None, "json"), "native ps supports only JSON format")
        if not quiet and not services and fmt is None and not names and status_filter is None:
            self.engine_call(["ps"] + (["-a"] if all_states else []) +
                             ["--filter", "label=com.docker.compose.project=" + self.project])
            return
        items = self.selected(names, not all_states or status_filter == 'running', include_oneoffs=all_states)
        if status_filter == 'running':
            items = [x for x in items if x.get('State', {}).get('Status', '').lower() == 'running']
        if services:
            print("\n".join(sorted({self.service(x) for x in items if self.service(x)})))
        elif quiet:
            print("\n".join(x["Id"] for x in items))
        elif fmt == "json":
            rows = []
            for item in items:
                state = item.get("State") or {}
                health = state.get("Health") or state.get("Healthcheck") or {}
                rows.append({"Name": item["Name"].lstrip("/"), "Service": self.service(item),
                             "State": state.get("Status", ""), "Health": health.get("Status", ""),
                             "ExitCode": state.get("ExitCode", 0)})
            print(json.dumps(rows))
        else:
            raise Refusal("unsupported ps output combination")

    def wait(self, name, deadline, condition=None):
        spec = self.model()["services"][name]
        completed = condition == "service_completed_successfully" or (
            name in ("migrate", "db-provision", "moebooru-setup", "moebooru-provision"))
        healthy = condition == "service_healthy" or (
            not completed and bool(spec.get("healthcheck")) and
            not spec["healthcheck"].get("disable", False))
        while True:
            items = self.selected([name])
            self.native_only(items)
            require(len(items) <= 1, "native local adapter requires one replica: " + name)
            if items:
                state = items[0].get("State") or {}
                status = state.get("Status", "").lower()
                if status in ("exited", "stopped", "dead"):
                    if completed and state.get("ExitCode") == 0:
                        return
                    raise Refusal("service exited before successful readiness: " + name)
                if status == "running" and not completed:
                    health = state.get("Health") or state.get("Healthcheck") or {}
                    if not healthy or health.get("Status", "").lower() == "healthy":
                        return
            require(time.monotonic() < deadline, "readiness timeout: " + name)
            time.sleep(1)

    def up(self, args=None):
        args = list(self.args if args is None else args)
        flags, targets = [], []
        timeout = 300
        wait = False
        detach = False
        no_deps = False
        while args:
            arg = args.pop(0)
            if arg in ("-d", "--detach"):
                detach = True
            elif arg == "--wait":
                wait = True
            elif arg == "--wait-timeout":
                require(args and args[0].isdigit(), "invalid readiness timeout")
                timeout = int(args.pop(0))
            elif arg in ("--build", "--no-build", "--no-recreate", "--force-recreate",
                         "--no-deps", "--quiet-pull"):
                if arg == "--no-deps":
                    no_deps = True
                else:
                    flags.append(arg)
            else:
                require(SERVICE_RE.fullmatch(arg), "unsupported native up option")
                targets.append(arg)
        require(detach and wait and timeout > 0, "native up requires -d --wait and positive timeout")
        model = self.model()
        order = startup_order(model, targets or list(model["services"]), no_deps)
        self.native_only(self.inspect())
        # Native --wait waits for unrelated and one-shot containers as
        # running, and its dependency waits can be unbounded. Start each
        # selected service once with --no-deps, then prove its actual state.
        for name in order:
            for dep, condition in dependencies(model, name) if not no_deps else ():
                self.wait(dep, time.monotonic() + timeout, condition)
            # Bound the native start command separately from image builds.
            # The provider propagates start/build errors; the subsequent
            # engine inspection also catches a missing or exited service.
            self.call(["up", "-d", "--no-deps"] + flags + [name])
            self.wait(name, time.monotonic() + timeout)

    def control(self):
        action = self.command
        args = self.args[:]
        timeout = "60"
        names = []
        remove_volumes = False
        orphans = False
        while args:
            arg = args.pop(0)
            if arg in ("-t", "--timeout"):
                require(args and args[0].isdigit(), "invalid shutdown timeout")
                timeout = args.pop(0)
            elif arg in ("-s", "--stop", "-f", "--force"):
                require(action == "rm", "unsupported control option")
            elif arg in ("-v", "--volumes"):
                require(action == "down", "unsupported volume removal")
                remove_volumes = True
            elif arg == "--remove-orphans":
                require(action == "down", "unsupported orphan removal")
                orphans = True
            else:
                require(SERVICE_RE.fullmatch(arg), "unsupported native control option")
                names.append(arg)
        model = self.model()
        require(all(name in model["services"] for name in names), "unknown service")
        if action == "down":
            require(not names, "native down accepts only the whole selected model")
            # Explicit -v is reserved for isolated acceptance cleanup, not
            # the guarded operator targets. Let native Compose own cleanup.
            if remove_volumes:
                self.native_only(self.inspect())
                self.call(["down", "-v"] + (["--remove-orphans"] if orphans else []))
                return
            names = list(model["services"])
        items = self.selected(names, include_oneoffs=action in ("rm", "down"))
        self.native_only(items)
        ids = [x["Id"] for x in items]
        require(all(ID_RE.fullmatch(x) for x in ids), "invalid container ID")
        if action in ("stop", "rm", "down"):
            running = [x["Id"] for x in items if x.get("State", {}).get("Running")]
            if running:
                self.engine_call(["stop", "--time", timeout] + running)
        if action in ("rm", "down") and ids:
            self.engine_call(["rm"] + ids)
        if action in ("start", "restart") and ids:
            self.engine_call([action] + (["--time", timeout] if action == "restart" else []) + ids)
        if action == "down" and not self.inspect():
            # Remove only nonexternal, project-labeled networks when no
            # other project containers remain. Do not force-remove networks.
            nets = self.engine_call(["network", "ls", "--filter",
                                     "label=com.docker.compose.project=" + self.project,
                                     "--format", "{{.Name}}"], capture=True).split()
            for name in nets:
                require(SERVICE_RE.fullmatch(name), "invalid network name")
                self.engine_call(["network", "rm", name])

    def run(self):
        args = self.args[:]
        flags, service = [], None
        no_deps = False
        build = False
        while args:
            arg = args.pop(0)
            if arg == "--no-deps":
                no_deps = True
            elif arg == "--build":
                build = True
            elif arg in ("--rm", "-T"):
                flags.append(arg)
            elif arg in ("-e", "--env", "-u", "--user", "--entrypoint", "-w", "--workdir"):
                require(args, "missing run option argument")
                flags += [arg, args.pop(0)]
            else:
                require(SERVICE_RE.fullmatch(arg), "unsupported native run option")
                service = arg
                break
        require(service is not None and service in self.model()["services"], "unknown run service")
        self.native_only(self.inspect())
        if not no_deps:
            deps = [name for name, _ in dependencies(self.model(), service)]
            if deps:
                self.up(["-d", "--wait", "--no-recreate"] + deps)
        if build:
            self.call(["build", service])
        if "-T" not in flags:
            flags.append("-T")
        self.call(["run", "--no-deps"] + flags + [service] + args)

    def dispatch(self):
        cmd = self.command
        if cmd == "config":
            if self.args == ["--format", "json"]:
                print(json.dumps(self.model(), allow_nan=False))
            elif self.args in (["--quiet"], ["-q"]):
                self.model()
            elif self.args == ["--services"]:
                print("\n".join(self.model()["services"]))
            elif not self.args:
                self.call(["config"])
            else:
                raise Refusal("unsupported native config option")
        elif cmd == "ps":
            self.ps()
        elif cmd == "port":
            require(len(self.args) == 2 and SERVICE_RE.fullmatch(self.args[0])
                    and re.fullmatch(r"[0-9]{1,5}", self.args[1])
                    and 1 <= int(self.args[1]) <= 65535, "expected port SERVICE TCP_PORT")
            service, target = self.args
            items = self.selected([service], running=True)
            self.native_only(items)
            require(len(items) == 1, "port requires one running service container")
            container = items[0]["Id"]
            require(ID_RE.fullmatch(container), "invalid container ID")
            self.engine_call(["port", container, target + "/tcp"])
        elif cmd == "up":
            if self.args == ["--help"]:
                print("  -d, --detach\n  --wait\n  --wait-timeout")
            else:
                self.up()
        elif cmd in ("stop", "start", "restart", "rm", "down"):
            self.control()
        elif cmd == "run":
            self.run()
        elif cmd in ("build", "exec", "logs"):
            # Native executes these against its own service names and model.
            self.model()
            self.native_only(self.inspect())
            self.call([cmd] + self.args)
        else:
            raise Refusal("unsupported native Compose command: " + cmd)


def main(argv):
    require(len(argv) >= 2, "missing engine or Compose arguments")
    engine, args = argv[0], argv[1:]
    # Make always includes global --env-file/-f options, even for the
    # read-only version probe. Version needs no project or rendered model.
    *_, command, options = split_global(args)
    if command == "version":
        require(options in ([], ["--short"]), "unsupported native version option")
        execute([engine, "compose", "version"] + options)
        return
    adapter = Native(engine, args)
    with adapter.compatibility_inputs():
        adapter.dispatch()


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except Refusal as exc:
        print("compose compatibility: " + str(exc), file=sys.stderr)
        sys.exit(1)
    except (OSError, ValueError, TypeError, KeyError, subprocess.TimeoutExpired, yaml.YAMLError):
        # Exception text can contain model fields, paths and credentials.
        print("compose compatibility: invalid provider model or engine response", file=sys.stderr)
        sys.exit(1)
