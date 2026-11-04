#!/usr/bin/env python3
"""Fixed two-case governed-scope browser evidence entry.

This is a separate public entry, not a third legacy launcher profile and not a
facts alias. It reuses the existing build, source binding, identity, owned API
and cleanup pipeline through explicit Runner hooks. The browser responses are
controlled fixtures; no real export, Hold or business mutation is performed.
"""
from dataclasses import replace
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import sys

import platform_web_evidence as evidence
import platform_web_runtime as runtime

PROFILE = "scope"
TOTAL = 2
CONFIG = "governanceScope.playwright.config.ts"
DEFAULT_NATIVE_PORT = "28192"


def configuration(argv, env, repo):
    parser = evidence.QuietParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--output-dir")
    options = parser.parse_args(argv)
    if options.output_dir is not None and evidence.OUTPUT in env and options.output_dir != env[evidence.OUTPUT]:
        raise runtime.Failure("invalid_output", True)
    # Do not mutate os.environ or the caller's mapping. Only this new entry
    # defaults to 28192; an explicit port keeps the legacy validation rules.
    local = dict(env)
    local.setdefault("AUDIT_NATIVE_API_PORT", DEFAULT_NATIVE_PORT)
    args = ["--output-dir", options.output_dir] if options.output_dir is not None else []
    basic = evidence.configuration(args, local, repo)
    return replace(basic, profile=PROFILE)


def dependencies(config, env):
    # Minimal fixed locator. Do not call the legacy registry with a temporary
    # profile alias; the old PROFILE_TOTALS/PROFILE_CONFIGS stay unchanged.
    if getattr(config, "profile", None) != PROFILE:
        raise runtime.Failure("invalid_arguments", True)
    required = ("O_NOFOLLOW", "O_NONBLOCK", "O_DIRECTORY", "WNOWAIT", "P_PID", "waitid")
    io_flags = ("O_NOFOLLOW", "O_NONBLOCK", "O_DIRECTORY")
    if (sys.platform != "linux" or any(not hasattr(os, name) for name in required)
            or any(type(getattr(os, name, None)) is not int or getattr(os, name) == 0 for name in io_flags)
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
    browser_config = web / "test/browser/evidence" / CONFIG
    if any(value is None for value in found) or any(not item.is_file() for item in (cli, vite, browser_config)):
        raise runtime.Failure("dependency_missing", True)
    return evidence.Tools(*found, cli, vite, browser_config)


def read_report(out, deadline):
    try:
        _, raw, info = out.read("browser-result.json", deadline, limit=4096, collect=True)
        if stat.S_IMODE(info.st_mode) != 0o600:
            raise runtime.Failure("invalid_report")
        value = runtime.strict_json(raw)
        if (type(value) is not dict or set(value) != evidence.REPORT_KEYS
                or type(value.get("status")) is not str
                or value["status"] not in evidence.REPORT_STATUSES
                or any(type(value.get(key)) is not int or not 0 <= value[key] <= runtime.SAFE_INTEGER
                       for key in ("total", "passed", "failed", "skipped"))
                or value["total"] != TOTAL
                or value["passed"] + value["failed"] + value["skipped"] != TOTAL):
            raise runtime.Failure("invalid_report")
        return value
    except (OSError, ValueError, runtime.Failure) as error:
        if isinstance(error, runtime.Failure) and error.reason == "timeout":
            raise
        raise runtime.Failure("invalid_report") from None


class ScopeRunner(evidence.Runner):
    def expected_total(self, config):
        if config.profile != PROFILE:
            raise runtime.Failure("invalid_arguments", True)
        return TOTAL

    def profile_browser_environment(self, base, out):
        if self.config.profile != PROFILE:
            raise runtime.Failure("invalid_arguments", True)
        child = evidence.browser_environment(base, self.config, out, self.password)
        # This profile has no metadata input. Do not inherit any parent path.
        child.pop("AUDIT_FACT_EXPECTATION_FILE", None)
        child.pop("PLATFORM_ENV_FILE", None)
        return child

    def profile_report(self, out, deadline):
        if self.config.profile != PROFILE:
            raise runtime.Failure("invalid_arguments", True)
        return read_report(out, deadline)


def summary(phase, reason, status, counts=None):
    # Reuse only the closed phase/reason/status vocabulary. The scope count is
    # independently fixed at two and never accepts a legacy profile total.
    value = evidence.summary(phase, reason, status)
    if (type(counts) is dict and set(counts) == {"total", "passed", "failed", "skipped"}
            and all(type(number) is int and 0 <= number <= TOTAL for number in counts.values())
            and counts["total"] == TOTAL and counts["passed"] + counts["failed"] + counts["skipped"] == TOTAL):
        value["counts"] = dict(counts)
    return value


def main(argv=None, environ=None, repo=None):
    env = os.environ if environ is None else environ
    if env.get(evidence.AUTHORIZED) != "true":
        print(json.dumps(summary("authorization", "not_authorized", "Missing"), separators=(",", ":")))
        return 2
    runner = None
    phase = "inputs"
    try:
        deadline = runtime.Deadline()
        root = Path(repo) if repo is not None else Path(__file__).absolute().parents[2]
        with runtime.SignalBudget(deadline) as budget:
            config = configuration(sys.argv[1:] if argv is None else argv, env, root)
            password = evidence.password_from(env)
            phase = "dependencies"
            tools = dependencies(config, env)
            runner = ScopeRunner(config, tools, env, password, deadline, budget)
            runner.run()
        if budget.interrupted:
            raise runtime.Failure("interrupted")
        value, code = summary("complete", "passed", "Passed", runner.counts), 0
    except KeyboardInterrupt:
        value, code = summary(runner.phase if runner else phase, "interrupted", "Failed",
                              runner.counts if runner else None), 1
    except Exception as error:
        known = isinstance(error, runtime.Failure)
        missing = known and error.missing
        value = summary(runner.phase if runner else phase, error.reason if known else "internal_error",
                        "Missing" if missing else "Failed", runner.counts if runner else None)
        code = 2 if missing else 1
    print(json.dumps(value, separators=(",", ":")))
    return code


if __name__ == "__main__":
    sys.exit(main())
