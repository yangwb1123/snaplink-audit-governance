#!/usr/bin/env python3
"""Explicit opt-in current-source production Web evidence, not a deployment.

The existing IdP/account/grants are prerequisites, never provisioned here.
Only the browser receives one password. B alone creates browser-result.json.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import sys

from platform_private_env import PrivateEnvError, read_private_env, MAX_SECRET_BYTES
import platform_web_runtime as runtime

AUTHORIZED = "AUDIT_WEB_EVIDENCE_AUTHORIZED"
OUTPUT = "AUDIT_WEB_EVIDENCE_OUTPUT_DIR"
CALLBACK = "http://localhost:5178"
CLIENT = "audit-governance-web"
RESOURCE = "audit-governance"
REPORT_KEYS = {"status", "total", "passed", "failed", "skipped"}
REPORT_STATUSES = {"passed", "failed", "timedout", "interrupted"}
PHASES = {"authorization", "inputs", "dependencies", "source", "identity", "build", "api", "browser", "verify", "cleanup", "complete"}
EVIDENCE_PROFILE = "evidence"
CATALOG_PROFILE = "catalog"
DEFAULT_PROFILE = EVIDENCE_PROFILE
# The only closed profiles. Counts/config filenames are code constants, never
# arguments, environment overrides or values accepted from a child report.
PROFILE_TOTALS = {EVIDENCE_PROFILE: 11, CATALOG_PROFILE: 2}
PROFILE_CONFIGS = {
    EVIDENCE_PROFILE: "playwright.config.ts",
    CATALOG_PROFILE: "catalog.playwright.config.ts",
}
REASONS = {
    "not_authorized", "invalid_arguments", "invalid_output", "output_exists", "invalid_idp", "invalid_port",
    "api_override_forbidden", "missing_credentials", "invalid_credentials", "invalid_env_file", "dependency_missing",
    "unsupported_runtime", "source_unavailable", "source_drift", "identity_failed", "native_build_failed", "web_build_failed",
    "port_in_use", "api_not_ready", "api_exited", "browser_exit", "invalid_report", "browser_not_passed",
    "invalid_manifest", "artifact_drift", "unsafe_path", "unsafe_output", "unsafe_file", "file_drift", "file_too_large",
    "tree_too_large", "invalid_artifact", "write_failed", "metadata_too_large", "invalid_identity", "invalid_json",
    "http_failed", "response_too_large", "timeout", "interrupted", "stop_failed", "internal_error", "passed",
}


class QuietParser(argparse.ArgumentParser):
    def error(self, _message):
        raise runtime.Failure("invalid_arguments", True)


@dataclass(frozen=True)
class Config:
    repo: Path
    output: Path
    idp: str
    port: int
    profile: str = DEFAULT_PROFILE


@dataclass(frozen=True)
class Tools:
    go: str
    node: str
    git: str
    playwright: Path
    vite: Path
    config: Path


def profile_total(profile):
    total = PROFILE_TOTALS.get(profile) if isinstance(profile, str) else None
    if total is None:
        raise runtime.Failure("invalid_arguments", True)
    return total


def configuration(argv, env, repo):
    parser = QuietParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--output-dir")
    parser.add_argument("--profile")
    args = parser.parse_args(argv)
    profile = args.profile if args.profile is not None else DEFAULT_PROFILE
    profile_total(profile)  # Reject unknown profiles before any path/file/HTTP work.
    value = args.output_dir if args.output_dir is not None else env.get(OUTPUT)
    if args.output_dir is not None and OUTPUT in env and args.output_dir != env[OUTPUT]:
        raise runtime.Failure("invalid_output", True)
    output = runtime.absolute_path(value)
    idp = runtime.localhost_origin(env.get("SNAPLINK_IDP_URL", "http://localhost:28080"))
    if "AUDIT_API_URL" in env or "AUDIT_NATIVE_API_URL" in env:
        raise runtime.Failure("api_override_forbidden", True)
    raw_port = env.get("AUDIT_NATIVE_API_PORT", "28189")
    if not isinstance(raw_port, str) or not re.fullmatch(r"[1-9][0-9]{3,4}", raw_port):
        raise runtime.Failure("invalid_port", True)
    port = int(raw_port)
    from urllib.parse import urlsplit
    parsed = urlsplit(idp)
    if not 1024 <= port <= 65535 or port in (5178, parsed.port or (443 if parsed.scheme == "https" else 80)):
        raise runtime.Failure("invalid_port", True)
    runtime.check_output(output, repo)
    return Config(repo, output, idp, port, profile)


def password_from(env):
    if "PLATFORM_ENV_FILE" in env:
        try:
            # The unchanged shared helper reads exactly ONE canonical key.
            return read_private_env(env["PLATFORM_ENV_FILE"], {"SNAPLINK_ADMIN_PASSWORD"})["SNAPLINK_ADMIN_PASSWORD"]
        except PrivateEnvError:
            raise runtime.Failure("invalid_env_file", True) from None
    value = env.get("AUDIT_WEB_PASSWORD")
    if value is None or value == "":
        raise runtime.Failure("missing_credentials", True)
    try:
        if (not isinstance(value, str) or len(value.encode("utf-8")) > MAX_SECRET_BYTES
                or any(ord(c) < 32 or ord(c) == 127 for c in value)):
            raise ValueError
    except (ValueError, UnicodeError):
        raise runtime.Failure("invalid_credentials", True) from None
    return value


def dependencies(config, env):
    required = ("O_NOFOLLOW", "O_NONBLOCK", "O_DIRECTORY", "WNOWAIT", "P_PID", "waitid")
    if (sys.platform != "linux" or any(not hasattr(os, name) for name in required)
            or not hasattr(signal, "setitimer") or signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL
            or not Path("/proc/net/tcp").is_file()):
        raise runtime.Failure("unsupported_runtime", True)
    path = env.get("PATH", os.defpath)
    found = [shutil.which(name, path=path) for name in ("go", "node", "git")]
    chrome = shutil.which("google-chrome", path=path) or shutil.which("google-chrome-stable", path=path)
    if not chrome and not Path("/opt/google/chrome/chrome").is_file():
        raise runtime.Failure("dependency_missing", True)
    web = config.repo / "web"
    cli = web / "node_modules/@playwright/test/cli.js"
    vite = web / "node_modules/vite/dist/node/index.js"
    profile_total(config.profile)
    browser_config = web / "test/browser/evidence" / PROFILE_CONFIGS[config.profile]
    required_files = [cli, vite, browser_config]
    if any(value is None for value in found) or any(not item.is_file() for item in required_files):
        raise runtime.Failure("dependency_missing", True)
    return Tools(*found, cli, vite, browser_config)


def base_environment(parent):
    # Not a denylist. In particular no proxy, GIT_*, NODE_OPTIONS, VITE_*, DSN,
    # cloud credentials, whole env-file path, ambient browser reporter or token.
    child = {"PATH": parent.get("PATH", os.defpath), "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "TZ": "UTC"}
    for name in ("HOME", "TMPDIR"):
        if name in parent:
            child[name] = parent[name]
    return child


def go_environment(base, _out):
    # Keep the existing cache and temporary filesystem, checksum verification,
    # and engineering toolchain profile. Offline proxy + readonly modules forbid
    # automatic dependency installation without disabling integrity checks.
    return dict(base, GOENV="off", GOTOOLCHAIN="auto", GOPROXY="off", GOWORK="off",
                GOFLAGS="-p=1 -mod=readonly", GOMAXPROCS="2", CGO_ENABLED="0")


def native_environment(base, config, out, jwks):
    return dict(base, AUDIT_LISTEN="127.0.0.1:" + str(config.port), AUDIT_STATE_PATH=str(out.path / "data/state.json"),
                AUDIT_ARCHIVE_DIR=str(out.path / "data/archive"), AUDIT_BOOTSTRAP_TENANT="platform-local",
                AUDIT_SIGNING_SECRET=secrets.token_urlsafe(48), AUDIT_ENCRYPTION_KEY=secrets.token_urlsafe(48),
                AUDIT_JWKS_URL=jwks, AUDIT_JWT_ISSUER=config.idp, AUDIT_JWT_AUDIENCE=RESOURCE,
                AUDIT_ALLOW_INSECURE_JWKS_LOOPBACK=str(config.idp.startswith("http:")).lower(),
                AUDIT_ALLOW_DEV_AUTH="false", AUDIT_ALLOW_DEV_SECRETS="false", AUDIT_ALLOW_LOCAL_HS256="false")


def browser_environment(base, config, out, password):
    native = "http://localhost:" + str(config.port)
    child = dict(base, AUDIT_CURRENT_WEB_DIST=str(out.path / "web-production"),
                 AUDIT_EVIDENCE_OUTPUT_DIR=str(out.path), AUDIT_EVIDENCE_RESULT_FILE=str(out.path / "browser-result.json"),
                 AUDIT_WEB_URL=CALLBACK, AUDIT_NATIVE_API_URL=native, AUDIT_API_URL=native,
                 SNAPLINK_IDP_URL=config.idp, SNAPLINK_HOSTED_LOGIN_URL=config.idp + "/auth/login",
                 AUDIT_WEB_PASSWORD=password, PLAYWRIGHT_NO_COPY_PROMPT="1", PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD="1")
    return child


def git_environment(base):
    return dict(base, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_OPTIONAL_LOCKS="0")


def check_dependencies(tools, config, go_env, base, deadline):
    # Offline only. A missing module/toolchain/runtime never triggers installation.
    if runtime.command([tools.go, "list", "-mod=readonly", "-deps", "./cmd/audit-api"], config.repo, go_env, deadline, 60)[0] != 0:
        raise runtime.Failure("dependency_missing", True)
    script = ("import {createRequire} from 'node:module';const r=createRequire(import.meta.url);"
              "if(Number(process.versions.node.split('.')[0])<20||r('@playwright/test/package.json').version!=='1.60.0')process.exit(2);"
              "await import(" + json.dumps(tools.vite.as_uri()) + ");")
    if runtime.command([tools.node, "--input-type=module", "--eval", script], config.repo / "web", base, deadline, 30)[0] != 0:
        raise runtime.Failure("dependency_missing", True)


def build_current(tools, config, out, go_env, base, deadline, recheck):
    binary = out.path / "bin/current-audit-api"
    if runtime.command([tools.go, "build", "-mod=readonly", "-o", str(binary), "./cmd/audit-api"],
                       config.repo, go_env, deadline, 900)[0] != 0:
        raise runtime.Failure("native_build_failed")
    recheck()
    # Explicit new outDir, envDir=false; no shell, package manager, dev server,
    # inherited VITE secrets or .env files. Existing source config/plugins stay.
    options = {"root": str(config.repo / "web"), "configFile": str(config.repo / "web/vite.config.ts"),
               "envDir": False, "cacheDir": str(out.path / "vite-cache"),
               "build": {"outDir": str(out.path / "web-production"), "emptyOutDir": False}}
    try:
        os.lstat(out.path / "web-production")
    except FileNotFoundError:
        pass
    else:
        raise runtime.Failure("output_exists")
    script = "import {build} from " + json.dumps(tools.vite.as_uri()) + ";await build(" + json.dumps(options) + ");"
    if runtime.command([tools.node, "--input-type=module", "--eval", script], config.repo / "web", base, deadline, 300)[0] != 0:
        raise runtime.Failure("web_build_failed")
    recheck()
    return binary


def read_report(out, deadline, profile=DEFAULT_PROFILE):
    total = profile_total(profile)  # Reject an unknown profile before reading.
    try:
        _, raw, info = out.read("browser-result.json", deadline, limit=4096, collect=True)
        if info.st_mode & 0o077:
            raise runtime.Failure("invalid_report")
        value = runtime.strict_json(raw)
        if (type(value) is not dict or set(value) != REPORT_KEYS
                or not isinstance(value["status"], str) or value["status"] not in REPORT_STATUSES
                or any(type(value[name]) is not int or not 0 <= value[name] <= runtime.SAFE_INTEGER
                       for name in ("total", "passed", "failed", "skipped"))
                or value["total"] != total or sum(value[name] for name in ("passed", "failed", "skipped")) != total):
            raise runtime.Failure("invalid_report")
        return value
    except (OSError, ValueError, runtime.Failure) as error:
        if isinstance(error, runtime.Failure) and error.reason == "timeout":
            raise
        raise runtime.Failure("invalid_report") from None


class Runner:
    def __init__(self, config, tools, parent, password, deadline, budget):
        self.config, self.tools, self.parent, self.password = config, tools, parent, password
        self.deadline, self.budget = deadline, budget
        self.profile = config.profile
        self.total = self.expected_total(config)
        self.phase = "dependencies"
        self.counts = None

    def expected_total(self, config):
        return profile_total(config.profile)

    def prepare_profile(self, out, frozen, base, deadline, recheck):
        """Explicit extension hook; legacy entries do no extra I/O."""

    def profile_browser_environment(self, base, out):
        return browser_environment(base, self.config, out, self.password)

    def profile_report(self, out, deadline):
        return read_report(out, deadline) if self.profile == EVIDENCE_PROFILE else read_report(out, deadline, self.profile)

    def run(self):
        config, tools, deadline = self.config, self.tools, self.deadline
        base = base_environment(self.parent)
        git_env = git_environment(base)
        runtime.assert_port_free(config.port)  # Never reuse or stop an occupied port.
        with runtime.create_output(config.output, config.repo) as out:
            for name in ("bin", "data"):
                out.mkdir(name)
            go_env = go_environment(base, out)
            api = None
            pending = None
            try:
                self.phase = "source"
                frozen = runtime.source_state(config.repo, tools.git, git_env, deadline)
                out.write_json("source-before.json", frozen)

                def recheck():
                    if runtime.source_state(config.repo, tools.git, git_env, deadline) != frozen:
                        raise runtime.Failure("source_drift")

                self.phase = "dependencies"
                check_dependencies(tools, config, go_env, base, deadline)
                self.phase = "identity"
                client = runtime.LocalHTTP()
                jwks = runtime.discover(config.idp, client, deadline)
                self.phase = "build"
                binary = build_current(tools, config, out, go_env, base, deadline, recheck)
                with out.child("web-production") as dist:
                    files = runtime.tree_files(dist, deadline)
                out.write_json("web-production-manifest.json", {"schema_version": 1, "source_sha256": frozen["source_sha256"], "files": files})
                runtime.validate_manifest(out, frozen["source_sha256"], deadline)
                # Bind binary bytes too, without ever persisting the random keys.
                binary_item, _, _ = out.read("bin/current-audit-api", deadline)
                out.write_json("native-build.json", {"schema_version": 1, "source_sha256": frozen["source_sha256"], "binary": binary_item, "dev_auth": False})
                self.prepare_profile(out, frozen, base, deadline, recheck)
                self.phase = "api"
                runtime.assert_port_free(config.port)
                with deadline.launching():
                    api = runtime.OwnedProcess([str(binary)], config.repo, native_environment(base, config, out, jwks))
                runtime.wait_ready(api, config.port, client, deadline)
                if not api.owns_listener(config.port):
                    raise runtime.Failure("api_exited")
                self.phase = "browser"
                # B exclusively creates this fixed result using O_EXCL/0600.
                try:
                    os.stat("browser-result.json", dir_fd=out.fd, follow_symlinks=False)
                except FileNotFoundError:
                    pass
                else:
                    raise runtime.Failure("invalid_report")
                browser_env = self.profile_browser_environment(base, out)
                try:
                    code, _ = runtime.command([tools.node, str(tools.playwright), "test", "--config", str(tools.config)],
                                              config.repo / "web", browser_env, deadline, 240)
                finally:
                    browser_env.pop("AUDIT_WEB_PASSWORD", None)
                # Keep the historical two-argument call shape for the default
                # profile; only the catalog profile names its fixed total.
                value = self.profile_report(out, deadline)
                self.counts = {name: value[name] for name in ("total", "passed", "failed", "skipped")}
                if code != 0:
                    raise runtime.Failure("browser_exit")
                if (value["status"] != "passed" or value["total"] != self.total
                        or value["passed"] != self.total or value["failed"] or value["skipped"]):
                    raise runtime.Failure("browser_not_passed")
                self.phase = "verify"
                if not api.owns_listener(config.port):
                    raise runtime.Failure("api_exited")
                recheck()
                runtime.validate_manifest(out, frozen["source_sha256"], deadline)
            except KeyboardInterrupt:
                pending = runtime.Failure("interrupted")
            except Exception as error:
                pending = error
            finally:
                previous_phase = self.phase
                self.phase = "cleanup"
                try:
                    self.budget.cleanup()
                except Exception as error:
                    pending = error
                if api is not None:
                    try:
                        if api.stop(deadline) != 0:
                            raise runtime.Failure("stop_failed")
                    except BaseException:
                        pending = runtime.Failure("stop_failed")
                if self.budget.interrupted and pending is None:
                    pending = runtime.Failure("interrupted")
                try:
                    if pending is None:
                        self.phase = "verify"
                        recheck()  # Includes source changes during API shutdown.
                        runtime.validate_manifest(out, frozen["source_sha256"], deadline)
                        out.write_json("source-after.json", frozen)
                    elif not isinstance(pending, runtime.Failure) or pending.reason not in ("stop_failed", "interrupted"):
                        self.phase = previous_phase
                finally:
                    self.password = ""
            if pending is not None:
                raise pending
        self.phase = "complete"


def summary(phase, reason, status, counts=None, profile=DEFAULT_PROFILE):
    # Reduce even unexpected third-party exception/configuration values to a
    # closed vocabulary. No paths, response text, exception strings or hashes.
    total = PROFILE_TOTALS.get(profile) if isinstance(profile, str) else None
    if (total is None or type(counts) is not dict or set(counts) != {"total", "passed", "failed", "skipped"}
            or any(type(number) is not int or not 0 <= number <= runtime.SAFE_INTEGER for number in counts.values())
            or counts["total"] != total or counts["passed"] + counts["failed"] + counts["skipped"] != total):
        counts = None
    return {"phase": phase if isinstance(phase, str) and phase in PHASES else "verify",
            "reason": reason if isinstance(reason, str) and reason in REASONS else "internal_error",
            "status": status if isinstance(status, str) and status in {"Passed", "Failed", "Missing"} else "Failed",
            "counts": counts}


def public_summary(phase, reason, status, counts, profile):
    # Preserve the evidence profile's historical four-argument call shape while
    # making the catalog profile's fixed total explicit.
    if profile == EVIDENCE_PROFILE:
        return summary(phase, reason, status, counts)
    return summary(phase, reason, status, counts, profile)


def main(argv=None, environ=None, repo=None):
    env = os.environ if environ is None else environ
    if env.get(AUTHORIZED) != "true":
        print(json.dumps(summary("authorization", "not_authorized", "Missing"), separators=(",", ":")))
        return 2
    runner = None
    profile = DEFAULT_PROFILE
    phase = "inputs"
    try:
        deadline = runtime.Deadline()
        root = Path(repo) if repo is not None else Path(__file__).absolute().parents[2]
        with runtime.SignalBudget(deadline) as budget:
            config = configuration(sys.argv[1:] if argv is None else argv, env, root)
            profile = config.profile
            password = password_from(env)
            phase = "dependencies"
            tools = dependencies(config, env)
            runner = Runner(config, tools, env, password, deadline, budget)
            runner.run()
        if budget.interrupted:
            raise runtime.Failure("interrupted")
        value, code = public_summary("complete", "passed", "Passed", runner.counts, runner.profile), 0
    except KeyboardInterrupt:
        value, code = public_summary(runner.phase if runner else phase, "interrupted", "Failed",
                                     runner.counts if runner else None,
                                     runner.profile if runner else profile), 1
    except Exception as error:
        known = isinstance(error, runtime.Failure)
        missing = known and error.missing
        value = public_summary(runner.phase if runner else phase, error.reason if known else "internal_error",
                               "Missing" if missing else "Failed", runner.counts if runner else None,
                               runner.profile if runner else profile)
        code = 2 if missing else 1
    print(json.dumps(value, separators=(",", ":")))
    return code


if __name__ == "__main__":
    sys.exit(main())
