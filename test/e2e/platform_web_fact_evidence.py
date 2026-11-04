#!/usr/bin/env python3
"""Fixed two-case fact evidence entry; legacy evidence/catalog CLI stays closed.

Shares the production build, source binding, identity, owned API and cleanup
pipeline through explicit Runner hooks. No registry patching or profile alias.
Only synthetic source-fixture metadata is generated for these browser cases.
"""
from dataclasses import replace
import json
import os
from pathlib import Path
import stat
import sys

import platform_web_evidence as evidence
import platform_web_runtime as runtime

PROFILE = "facts"
TOTAL = 2
CONFIG = "factExpectation.playwright.config.ts"
FACT_FIXTURE = "test/fixtures/fact-expectation-v1.input.json"
FACT_TOOL = "test/e2e/platform_fact_expectation.py"
FACT_INPUT = "fact-expectation-input.json"
FACT_OUTPUT = "fact-expectation.json"
FACT_EXPECTATION_FORMAT = "snaplink.audit.fact-expectation.v1"
FACT_PYTHON = "/usr/bin/python3"


def configuration(argv, env, repo):
    parser = evidence.QuietParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--output-dir")
    options = parser.parse_args(argv)
    # This new entry has a distinct default; old defaults and explicit bad
    # values remain untouched. No parent environment is modified.
    local = dict(env)
    local.setdefault("AUDIT_NATIVE_API_PORT", "28191")
    args = ["--output-dir", options.output_dir] if options.output_dir is not None else []
    basic = evidence.configuration(args, local, repo)
    return replace(basic, profile=PROFILE)


def dependencies(config, env):
    # Probe shared installed tools with the unchanged legacy dependency API;
    # the facts runner itself always retains its real facts tag and fixed cfg.
    tools = evidence.dependencies(replace(config, profile=evidence.DEFAULT_PROFILE), env)
    target = config.repo / "web/test/browser/evidence" / CONFIG
    if any(not path.is_file() for path in (target, config.repo / FACT_TOOL, Path(FACT_PYTHON))):
        raise runtime.Failure("dependency_missing", True)
    return replace(tools, config=target)


def fact_environment(base):
    return {"PATH": base.get("PATH", os.defpath), "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "TZ": "UTC"}


def read_fact_fixture(config, frozen, deadline):
    expected = frozen.get("files", {}).get(FACT_FIXTURE) if isinstance(frozen, dict) else None
    if type(expected) is not dict:
        raise runtime.Failure("source_unavailable")
    with runtime.Directory(config.repo) as root:
        item, raw, _ = root.read(FACT_FIXTURE, deadline, limit=65536, collect=True)
    if item["sha256"] != expected.get("sha256") or item["bytes"] != expected.get("bytes"):
        raise runtime.Failure("source_drift")
    return raw


def generate_fact_expectation(config, out, frozen, base, deadline, recheck):
    raw = read_fact_fixture(config, frozen, deadline)
    fixture = runtime.strict_json(raw)
    if type(fixture) is not dict or "format" in fixture and fixture["format"] != FACT_EXPECTATION_FORMAT:
        raise runtime.Failure("invalid_manifest")
    out.write_json(FACT_INPUT, fixture)
    _, _, info = out.read(FACT_INPUT, deadline, limit=65536, collect=True)
    if stat.S_IMODE(info.st_mode) != 0o600:
        raise runtime.Failure("unsafe_output")
    try:
        os.stat(FACT_OUTPUT, dir_fd=out.fd, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        raise runtime.Failure("output_exists")
    code, _ = runtime.command(
        [FACT_PYTHON, "-B", str(config.repo / FACT_TOOL), "--input", str(out.path / FACT_INPUT),
         "--output", str(out.path / FACT_OUTPUT)], config.repo, fact_environment(base), deadline, 30)
    if code != 0:
        raise runtime.Failure("invalid_manifest")
    _, raw_output, info = out.read(FACT_OUTPUT, deadline, limit=65536, collect=True)
    if stat.S_IMODE(info.st_mode) != 0o600:
        raise runtime.Failure("unsafe_output")
    expected = dict(fixture)
    expected.setdefault("format", FACT_EXPECTATION_FORMAT)
    if runtime.strict_json(raw_output) != expected:
        raise runtime.Failure("invalid_manifest")
    recheck()
    return raw_output


def browser_environment(base, config, out, password):
    if config.profile != PROFILE:
        raise runtime.Failure("invalid_arguments", True)
    child = evidence.browser_environment(base, config, out, password)
    child["AUDIT_FACT_EXPECTATION_FILE"] = str(out.path / FACT_OUTPUT)
    return child


def read_report(out, deadline):
    _, raw, _ = out.read("browser-result.json", deadline, limit=4096, collect=True)
    value = runtime.strict_json(raw)
    if (type(value) is not dict or set(value) != {"status", "total", "passed", "failed", "skipped"}
            or type(value.get("status")) is not str
            or value["status"] not in {"passed", "failed", "timedout", "interrupted"}
            or any(type(value.get(key)) is not int or not 0 <= value[key] <= TOTAL
                   for key in ("total", "passed", "failed", "skipped"))
            or value["total"] != TOTAL
            or value["passed"] + value["failed"] + value["skipped"] != TOTAL):
        raise runtime.Failure("invalid_report")
    return value


class FactsRunner(evidence.Runner):
    def expected_total(self, config):
        if config.profile != PROFILE:
            raise runtime.Failure("invalid_arguments", True)
        return TOTAL

    def prepare_profile(self, out, frozen, base, deadline, recheck):
        self.phase = "build"
        generate_fact_expectation(self.config, out, frozen, base, deadline, recheck)

    def profile_browser_environment(self, base, out):
        return browser_environment(base, self.config, out, self.password)

    def profile_report(self, out, deadline):
        return read_report(out, deadline)


def summary(phase, reason, status, counts=None):
    # Reuse only the closed phase/reason/status vocabulary, not a legacy count
    # or profile alias. The facts count is independently, permanently two.
    value = evidence.summary(phase, reason, status)
    if (type(counts) is dict and set(counts) == {"total", "passed", "failed", "skipped"}
            and all(type(number) is int and 0 <= number <= TOTAL for number in counts.values())
            and counts["total"] == TOTAL and counts["passed"] + counts["failed"] + counts["skipped"] == TOTAL):
        value["counts"] = counts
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
            runner = FactsRunner(config, tools, env, password, deadline, budget)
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
