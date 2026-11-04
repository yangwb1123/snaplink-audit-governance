#!/usr/bin/env python3
"""Separate fixed facts entry: synthetic data, mock processes, no platform I/O."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import tempfile
import types
import unittest
from unittest import mock

import platform_fact_expectation as fact_tool
import platform_web_evidence as legacy
import platform_web_fact_evidence as facts
import platform_web_runtime as runtime

CANARY = "facts-profile-secret-token-path-response-canary"
FIXTURE_PATH = Path(__file__).absolute().parents[1] / "fixtures/fact-expectation-v1.input.json"
FIXTURE = json.loads(FIXTURE_PATH.read_bytes())
PASSED = {"status": "passed", "total": 2, "passed": 2, "failed": 0, "skipped": 0}
COUNTS = {key: PASSED[key] for key in ("total", "passed", "failed", "skipped")}


class Budget:
    interrupted = False
    def __init__(self, deadline): self.deadline = deadline
    def __enter__(self): return self
    def __exit__(self, *_args): pass
    def cleanup(self): pass


class FactsProfile(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        fixture = self.repo / facts.FACT_FIXTURE
        fixture.parent.mkdir(parents=True)
        fixture.write_bytes(FIXTURE_PATH.read_bytes())
        fixture.chmod(0o644)
        self.frozen = {"head": "1" * 40, "index_sha256": "b" * 64, "source_sha256": "a" * 64,
                       "files": {facts.FACT_FIXTURE: {"sha256": hashlib.sha256(fixture.read_bytes()).hexdigest(),
                                                     "bytes": fixture.stat().st_size, "mode": 0o644}}}
        self.out = self.root / "evidence"
        self.env = {legacy.AUTHORIZED: "true", legacy.OUTPUT: str(self.out), "AUDIT_WEB_PASSWORD": CANARY,
                    "SNAPLINK_IDP_URL": "http://localhost:34567", "AUDIT_NATIVE_API_PORT": "34568", "PATH": "/usr/bin"}
        self.tools = legacy.Tools("/mock/go", "/mock/node", "/mock/git", self.repo / "web/node_modules/@playwright/test/cli.js",
                                  self.repo / "web/node_modules/vite/dist/node/index.js",
                                  self.repo / "web/test/browser/evidence" / facts.CONFIG)
        self.calls, self.tool_code, self.browser_code, self.report = [], 0, 0, PASSED
        self.api = mock.Mock()
        self.api.owns_listener.return_value = True
        self.api.stop.return_value = 0
        self.launch = mock.Mock(return_value=self.api)
        self.source = mock.Mock(return_value=self.frozen)
        for module, name, replacement in [
            (facts, "dependencies", mock.Mock(return_value=self.tools)),
            (legacy, "check_dependencies", mock.Mock()),
            (runtime, "SignalBudget", Budget), (runtime, "source_state", self.source),
            (runtime, "OwnedProcess", self.launch), (runtime, "wait_ready", mock.Mock()),
            (runtime, "assert_port_free", mock.Mock()),
            (runtime, "discover", mock.Mock(return_value="http://localhost:34567/jwks")),
            (runtime, "command", self.command),
        ]:
            patcher = mock.patch.object(module, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def command(self, argv, cwd, env, deadline, cap, **_kwargs):
        self.calls.append((list(argv), cwd, dict(env), deadline, cap))
        if argv[0] == facts.FACT_PYTHON:
            if self.tool_code: return self.tool_code, b""
            fact_tool.execute(Path(argv[argv.index("--input") + 1]), Path(argv[argv.index("--output") + 1]))
        elif "build" in argv:
            (self.out / "bin/current-audit-api").write_bytes(b"mock-current-binary")
        elif "--eval" in argv and "await build(" in argv[-1]:
            (self.out / "web-production/assets").mkdir(parents=True)
            (self.out / "web-production/index.html").write_bytes(b"production html")
            (self.out / "web-production/assets/app.js").write_bytes(b"current app")
        elif "test" in argv:
            if self.report is not None:
                raw = self.report if isinstance(self.report, bytes) else json.dumps(self.report).encode()
                fd = os.open(self.out / "browser-result.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try: os.write(fd, raw)
                finally: os.close(fd)
            return self.browser_code, b""
        return 0, b""

    def run_main(self, argv=(), env=None):
        output = io.StringIO()
        before = dict(os.environ)
        with contextlib.redirect_stdout(output):
            code = facts.main(list(argv), dict(self.env if env is None else env), self.repo)
        self.assertEqual(dict(os.environ), before)
        self.assertNotIn(CANARY, output.getvalue())
        value = json.loads(output.getvalue())
        self.assertEqual(set(value), {"phase", "reason", "status", "counts"})
        return code, value

    def config(self, output=None):
        return legacy.Config(self.repo, output or self.out, self.env["SNAPLINK_IDP_URL"], 34568, facts.PROFILE)

    def test_separate_entry_keeps_legacy_registry_and_acceptance_closed(self):
        self.assertEqual(legacy.PROFILE_TOTALS, {"evidence": 11, "catalog": 2})
        self.assertEqual(facts.TOTAL, 2)
        self.assertEqual(facts.CONFIG, "factExpectation.playwright.config.ts")
        with self.assertRaises(runtime.Failure): legacy.profile_total("facts")
        config = facts.configuration([], self.env, self.repo)
        self.assertEqual(config.profile, "facts")
        self.assertEqual(config.port, 34568)
        env = dict(self.env); env.pop("AUDIT_NATIVE_API_PORT")
        self.assertEqual(facts.configuration([], env, self.repo).port, 28191)
        for argv in (["--profile", "facts"], ["--count", "2"], ["--config", CANARY], ["--out", str(self.out)]):
            with self.subTest(argv=argv), mock.patch.object(legacy, "password_from") as password:
                code, value = self.run_main(argv)
                self.assertEqual((code, value["reason"]), (2, "invalid_arguments"))
                password.assert_not_called()

    def test_unauthorized_entry_never_reaches_configuration_password_or_http(self):
        with mock.patch.object(facts, "configuration") as config, mock.patch.object(legacy, "password_from") as password:
            code, value = self.run_main(env={"PLATFORM_ENV_FILE": CANARY})
        self.assertEqual((code, value["reason"]), (2, "not_authorized"))
        config.assert_not_called(); password.assert_not_called()
        self.assertEqual(self.calls, [])

    def test_fixed_report_and_summary_are_independent_from_legacy_counts(self):
        self.assertEqual(facts.summary("complete", "passed", "Passed", COUNTS)["counts"], COUNTS)
        self.assertIsNone(legacy.summary("complete", "passed", "Passed", COUNTS)["counts"])
        with runtime.Directory(self.root) as directory:
            (self.root / "browser-result.json").write_bytes(json.dumps(PASSED).encode())
            self.assertEqual(facts.read_report(directory, runtime.Deadline()), PASSED)
            for report in (dict(PASSED, total=11), dict(PASSED, passed=True), dict(PASSED, extra=CANARY)):
                (self.root / "browser-result.json").write_bytes(json.dumps(report).encode())
                with self.subTest(report=report), self.assertRaises(runtime.Failure):
                    facts.read_report(directory, runtime.Deadline())

    def test_only_new_entry_browser_environment_gets_computed_artifact(self):
        parent = dict(self.env, AUDIT_FACT_EXPECTATION_FILE=CANARY, HTTP_PROXY=CANARY, NODE_OPTIONS=CANARY)
        base = legacy.base_environment(parent)
        out = types.SimpleNamespace(path=self.out)
        child = facts.browser_environment(base, self.config(), out, CANARY)
        self.assertEqual(child["AUDIT_FACT_EXPECTATION_FILE"], str(self.out / facts.FACT_OUTPUT))
        self.assertEqual([key for key, value in child.items() if value == CANARY], ["AUDIT_WEB_PASSWORD"])
        for profile in ("evidence", "catalog"):
            config = legacy.Config(self.repo, self.out, self.env["SNAPLINK_IDP_URL"], 34568, profile)
            self.assertNotIn("AUDIT_FACT_EXPECTATION_FILE", legacy.browser_environment(base, config, out, CANARY))

    def test_full_run_generates_real_artifact_before_browser_in_minimal_tool_environment(self):
        code, value = self.run_main()
        self.assertEqual((code, value["status"], value["counts"]), (0, "Passed", COUNTS))
        self.assertTrue((self.out / "source-after.json").is_file())
        self.assertEqual(json.loads((self.out / facts.FACT_INPUT).read_bytes()), FIXTURE)
        self.assertEqual(json.loads((self.out / facts.FACT_OUTPUT).read_bytes()), dict(FIXTURE, format=facts.FACT_EXPECTATION_FORMAT))
        for name in (facts.FACT_INPUT, facts.FACT_OUTPUT):
            self.assertEqual(stat.S_IMODE((self.out / name).stat().st_mode), 0o600)
        argv, cwd, env, _, cap = next(call for call in self.calls if call[0][0] == facts.FACT_PYTHON)
        self.assertEqual(argv, [facts.FACT_PYTHON, "-B", str(self.repo / facts.FACT_TOOL), "--input", str(self.out / facts.FACT_INPUT),
                                "--output", str(self.out / facts.FACT_OUTPUT)])
        self.assertEqual((cwd, cap), (self.repo, 30))
        self.assertEqual(env, {"PATH": "/usr/bin", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "TZ": "UTC"})
        browser = next(call for call in self.calls if "test" in call[0])
        self.assertEqual(browser[0][-2:], ["--config", str(self.tools.config)])
        self.assertEqual(browser[2]["AUDIT_FACT_EXPECTATION_FILE"], str(self.out / facts.FACT_OUTPUT))
        self.api.stop.assert_called_once()

    def test_generation_failure_does_not_start_api_or_browser(self):
        self.tool_code = 1
        code, value = self.run_main()
        self.assertEqual((code, value["status"], value["reason"]), (1, "Failed", "invalid_manifest"))
        self.launch.assert_not_called()
        self.assertFalse(any("test" in call[0] for call in self.calls))
        self.assertFalse((self.out / "source-after.json").exists())

    def test_existing_output_fixture_drift_and_post_generation_source_recheck(self):
        for scenario in ("existing", "fixture-drift", "recheck-drift"):
            out = self.root / scenario
            out.mkdir(mode=0o700)
            config = self.config(out)
            frozen = self.frozen
            def recheck():
                if scenario == "recheck-drift": raise runtime.Failure("source_drift")
            if scenario == "fixture-drift": frozen = dict(frozen, files={facts.FACT_FIXTURE: {"sha256": "c" * 64, "bytes": 1}})
            with runtime.Directory(out) as directory:
                if scenario == "existing":
                    (out / facts.FACT_OUTPUT).write_bytes(b"known")
                    (out / facts.FACT_OUTPUT).chmod(0o600)
                with self.subTest(scenario=scenario), self.assertRaises(runtime.Failure) as caught:
                    facts.generate_fact_expectation(config, directory, frozen, {"PATH": "/usr/bin"}, runtime.Deadline(60), recheck)
                self.assertEqual(caught.exception.reason, "output_exists" if scenario == "existing" else "source_drift")

    def test_nonzero_browser_or_short_report_cannot_pass(self):
        self.browser_code = 1
        code, value = self.run_main()
        self.assertEqual((code, value["reason"]), (1, "browser_exit"))
        self.api.stop.assert_called_once()


if __name__ == "__main__":
    unittest.main()
