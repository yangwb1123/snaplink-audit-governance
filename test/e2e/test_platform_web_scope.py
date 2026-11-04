#!/usr/bin/env python3
"""Controlled scope-profile contract. No browser, identity, HTTP or Go runs."""
from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import signal
import tempfile
import types
import unittest
from unittest import mock

import platform_web_evidence as legacy
import platform_web_runtime as runtime
import platform_web_scope_evidence as scope

CANARY = "scope-profile-secret-token-path-response-canary"
FILE_SECRET = "scope-profile-file-only-secret"
PASSED = {"status": "passed", "total": 2, "passed": 2, "failed": 0, "skipped": 0}
COUNTS = {key: PASSED[key] for key in ("total", "passed", "failed", "skipped")}
SHA = "a" * 64


class Budget:
    interrupted = False

    def __init__(self, deadline):
        self.deadline = deadline
        self.cleanup_calls = 0

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        pass

    def cleanup(self):
        self.cleanup_calls += 1


class ScopeProfile(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.out = self.root / "evidence"
        self.env = {
            legacy.AUTHORIZED: "true",
            legacy.OUTPUT: str(self.out),
            "AUDIT_WEB_PASSWORD": CANARY,
            "SNAPLINK_IDP_URL": "http://localhost:34567",
            "AUDIT_NATIVE_API_PORT": "34568",
            "PATH": "/usr/bin",
        }
        self.tools = legacy.Tools(
            "/mock/go",
            "/mock/node",
            "/mock/git",
            self.repo / "web/node_modules/@playwright/test/cli.js",
            self.repo / "web/node_modules/vite/dist/node/index.js",
            self.repo / "web/test/browser/evidence" / scope.CONFIG,
        )
        self.frozen = {
            "head": "1" * 40,
            "index_sha256": "b" * 64,
            "source_sha256": SHA,
            "files": {"new-source": {"bytes": 1}},
        }
        self.calls = []
        self.report = PASSED
        self.browser_code = 0
        self.cleanup_error = None
        self.api = mock.Mock()
        self.api.owns_listener.return_value = True
        self.api.stop.return_value = 0
        self.source = mock.Mock(return_value=self.frozen)
        self.launch = mock.Mock(return_value=self.api)
        self.original_dependencies = scope.dependencies
        owner = self

        class ScopedBudget(Budget):
            def cleanup(self):
                super().cleanup()
                if owner.cleanup_error is not None:
                    raise owner.cleanup_error

        for module, name, replacement in (
            (scope, "dependencies", mock.Mock(return_value=self.tools)),
            (legacy, "check_dependencies", mock.Mock()),
        ):
            patcher = mock.patch.object(module, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        for name, replacement in (
            ("SignalBudget", ScopedBudget),
            ("source_state", self.source),
            ("OwnedProcess", self.launch),
            ("wait_ready", mock.Mock()),
            ("assert_port_free", mock.Mock()),
            ("discover", mock.Mock(return_value="http://localhost:34567/jwks")),
            ("command", self.command),
        ):
            patcher = mock.patch.object(runtime, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def command(self, argv, cwd, env, deadline, cap, **_kwargs):
        self.calls.append((list(argv), cwd, dict(env), deadline, cap))
        if "build" in argv:
            (self.out / "bin/current-audit-api").write_bytes(b"mock-current-binary")
        elif "--eval" in argv and "await build(" in argv[-1]:
            (self.out / "web-production/assets").mkdir(parents=True)
            (self.out / "web-production/index.html").write_bytes(b"production html")
            (self.out / "web-production/assets/app.js").write_bytes(b"current app")
        elif "test" in argv:
            if self.report is not None:
                raw = self.report if isinstance(self.report, bytes) else json.dumps(self.report).encode()
                fd = os.open(self.out / "browser-result.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.write(fd, raw)
                finally:
                    os.close(fd)
            return self.browser_code, b""
        return 0, b""

    def run_main(self, argv=(), env=None):
        stdout, stderr = io.StringIO(), io.StringIO()
        before = dict(os.environ)
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = scope.main(list(argv), dict(self.env if env is None else env), self.repo)
        self.assertEqual(dict(os.environ), before)
        self.assertEqual(stderr.getvalue(), "")
        self.assertNotIn(CANARY, stdout.getvalue())
        value = json.loads(stdout.getvalue())
        self.assertEqual(set(value), {"phase", "reason", "status", "counts"})
        return code, value

    def config(self, output=None):
        return legacy.Config(self.repo, output or self.out, self.env["SNAPLINK_IDP_URL"], 34568, scope.PROFILE)

    def fresh_out(self, name):
        self.out = self.root / name
        self.env[legacy.OUTPUT] = str(self.out)
        return self.out

    def write_report(self, raw):
        self.out.mkdir(mode=0o700, exist_ok=True)
        path = self.out / "browser-result.json"
        path.write_bytes(raw if isinstance(raw, bytes) else json.dumps(raw).encode())
        path.chmod(0o600)
        return path

    def test_closed_entry_preserves_the_legacy_registry_and_parser(self):
        self.assertEqual(legacy.PROFILE_TOTALS, {"evidence": 11, "catalog": 2})
        self.assertEqual(legacy.PROFILE_CONFIGS, {
            "evidence": "playwright.config.ts",
            "catalog": "catalog.playwright.config.ts",
        })
        self.assertEqual(legacy.DEFAULT_PROFILE, "evidence")
        self.assertEqual(scope.TOTAL, 2)
        self.assertEqual(scope.CONFIG, "governanceScope.playwright.config.ts")
        with self.assertRaises(runtime.Failure):
            legacy.profile_total("scope")
        config = scope.configuration([], self.env, self.repo)
        self.assertEqual((config.profile, config.port, config.idp), ("scope", 34568, "http://localhost:34567"))
        no_port = dict(self.env)
        no_port.pop("AUDIT_NATIVE_API_PORT")
        self.assertEqual(scope.configuration([], no_port, self.repo).port, 28192)
        argument_out = self.root / "argument-output"
        argument_env = dict(no_port)
        argument_env.pop(legacy.OUTPUT)
        self.assertEqual(scope.configuration(["--output-dir", str(argument_out)], argument_env, self.repo).output,
                         argument_out)
        for argv in (
            ["--profile", "scope"],
            ["--count", "2"],
            ["--config", scope.CONFIG],
            ["--out", str(self.out)],
            ["--output-dir"],
            ["--output-d", str(self.out)],
            ["--help"],
        ):
            with self.subTest(argv=argv), \
                    mock.patch.object(legacy, "password_from") as password, \
                    mock.patch.object(scope, "dependencies") as dependencies:
                code, value = self.run_main(argv)
                self.assertEqual((code, value["status"], value["reason"]), (2, "Missing", "invalid_arguments"))
                password.assert_not_called()
                dependencies.assert_not_called()
        different = dict(self.env, **{legacy.OUTPUT: str(self.root / "different")})
        with mock.patch.object(legacy, "password_from") as password:
            code, value = self.run_main(["--output-dir", str(self.out)], different)
        self.assertEqual((code, value["reason"]), (2, "invalid_output"))
        password.assert_not_called()
        override = dict(self.env, AUDIT_API_URL="http://localhost:34568")
        with mock.patch.object(legacy, "password_from") as password:
            code, value = self.run_main([], override)
        self.assertEqual((code, value["reason"]), (2, "api_override_forbidden"))
        password.assert_not_called()

    def test_unauthorized_entry_never_reaches_configuration_password_dependencies_or_http(self):
        for authorization in (None, "false", "TRUE", "1", ""):
            env = {legacy.AUTHORIZED: authorization} if authorization is not None else {"PLATFORM_ENV_FILE": CANARY}
            with self.subTest(authorization=authorization), \
                    mock.patch.object(scope, "configuration") as configuration, \
                    mock.patch.object(legacy, "password_from") as password, \
                    mock.patch.object(scope, "dependencies") as dependencies, \
                    mock.patch.object(runtime, "LocalHTTP") as http, \
                    mock.patch.object(runtime, "OwnedProcess") as owned:
                code, value = self.run_main(env=env)
                self.assertEqual((code, value["status"], value["reason"]), (2, "Missing", "not_authorized"))
                self.assertIsNone(value["counts"])
                configuration.assert_not_called()
                password.assert_not_called()
                dependencies.assert_not_called()
                http.assert_not_called()
                owned.assert_not_called()
        self.assertEqual(self.calls, [])

    def test_password_file_is_authoritative_and_browser_gets_only_the_minimal_environment(self):
        private = self.root / "private.env"
        private.write_text(f"SNAPLINK_ADMIN_PASSWORD='{FILE_SECRET}'\n")
        private.chmod(0o600)
        self.assertEqual(legacy.password_from({"PLATFORM_ENV_FILE": str(private), "AUDIT_WEB_PASSWORD": CANARY}),
                         FILE_SECRET)
        self.assertEqual(legacy.password_from({"AUDIT_WEB_PASSWORD": CANARY}), CANARY)
        for missing in ("", str(private) + ".missing"):
            with self.subTest(path=missing), self.assertRaises(runtime.Failure):
                legacy.password_from({"PLATFORM_ENV_FILE": missing, "AUDIT_WEB_PASSWORD": CANARY})

        parent = dict(
            self.env,
            PLATFORM_ENV_FILE=str(private),
            AUDIT_FACT_EXPECTATION_FILE=CANARY,
            HTTP_PROXY=CANARY,
            HTTPS_PROXY=CANARY,
            NODE_OPTIONS=CANARY,
            VITE_SECRET=CANARY,
            AUDIT_POSTGRES_DSN=CANARY,
            SNAPLINK_HOSTED_LOGIN_URL=CANARY,
        )
        code, value = self.run_main(env=parent)
        self.assertEqual((code, value["status"], value["counts"]), (0, "Passed", COUNTS))
        browser = next(call for call in self.calls if "test" in call[0])
        self.assertEqual(browser[0], [self.tools.node, str(self.tools.playwright), "test", "--config",
                                      str(self.tools.config)])
        self.assertEqual(Path(browser[0][-1]).name, scope.CONFIG)
        self.assertEqual(browser[1], self.repo / "web")
        self.assertEqual([key for key, item in browser[2].items() if item == FILE_SECRET], ["AUDIT_WEB_PASSWORD"])
        self.assertNotIn(CANARY, browser[2].values())
        for name in ("AUDIT_FACT_EXPECTATION_FILE", "PLATFORM_ENV_FILE", "HTTP_PROXY", "HTTPS_PROXY",
                     "NODE_OPTIONS", "VITE_SECRET", "AUDIT_POSTGRES_DSN"):
            self.assertNotIn(name, browser[2])
        self.assertEqual(browser[2]["SNAPLINK_HOSTED_LOGIN_URL"], "http://localhost:34567/auth/login")
        self.assertEqual(browser[2]["AUDIT_NATIVE_API_URL"], "http://localhost:34568")
        self.assertEqual(browser[2]["AUDIT_API_URL"], "http://localhost:34568")
        for call in self.calls:
            self.assertFalse(any(CANARY in part or FILE_SECRET in part for part in call[0]))
        self.api.stop.assert_called_once()

    def test_browser_environment_has_no_metadata_input_and_rejects_alias_profiles(self):
        parent = dict(self.env, AUDIT_FACT_EXPECTATION_FILE=CANARY, PLATFORM_ENV_FILE=CANARY,
                      HTTP_PROXY=CANARY, NODE_OPTIONS=CANARY)
        base = legacy.base_environment(parent)
        runner = scope.ScopeRunner(self.config(), self.tools, parent, CANARY, runtime.Deadline(60), Budget(None))
        child = runner.profile_browser_environment(base, types.SimpleNamespace(path=self.out))
        self.assertEqual([key for key, value in child.items() if value == CANARY], ["AUDIT_WEB_PASSWORD"])
        self.assertNotIn("AUDIT_FACT_EXPECTATION_FILE", child)
        self.assertNotIn("PLATFORM_ENV_FILE", child)
        self.assertNotIn("HTTP_PROXY", child)
        self.assertNotIn("NODE_OPTIONS", child)
        for profile in ("evidence", "catalog", "facts", "", None, 2):
            with self.subTest(profile=profile):
                config = self.config()
                config = types.SimpleNamespace(**dict(config.__dict__, profile=profile))
                with self.assertRaises(runtime.Failure) as caught:
                    scope.ScopeRunner(config, self.tools, parent, CANARY, runtime.Deadline(60), Budget(None))
                self.assertEqual(caught.exception.reason, "invalid_arguments")
                self.assertTrue(caught.exception.missing)

    def test_fixed_report_shape_and_summary_reject_short_long_extra_duplicate_or_unsafe_files(self):
        self.out = self.root
        with runtime.Directory(self.root) as directory:
            path = self.write_report(PASSED)
            self.assertEqual(scope.read_report(directory, runtime.Deadline()), PASSED)
            invalid = [
                dict(PASSED, total=1),
                dict(PASSED, total=3),
                dict(PASSED, total=11, passed=11),
                dict(PASSED, passed=1),
                dict(PASSED, failed=True),
                dict(PASSED, status="unknown"),
                dict(PASSED, extra=CANARY),
                {key: value for key, value in PASSED.items() if key != "failed"},
                b'{"status":"passed","total":2,"passed":2,"failed":0,"skipped":0,"total":2}',
            ]
            for report in invalid:
                with self.subTest(report=report):
                    self.write_report(report)
                    with self.assertRaises(runtime.Failure) as caught:
                        scope.read_report(directory, runtime.Deadline())
                    self.assertEqual(caught.exception.reason, "invalid_report")
            path.write_bytes(json.dumps(PASSED).encode())
            path.chmod(0o644)
            with self.assertRaises(runtime.Failure):
                scope.read_report(directory, runtime.Deadline())
        self.assertEqual(scope.summary("complete", "passed", "Passed", COUNTS)["counts"], COUNTS)
        self.assertIsNone(legacy.summary("complete", "passed", "Passed", COUNTS)["counts"])
        self.assertIsNone(scope.summary("complete", "passed", "Passed", dict(COUNTS, total=11))["counts"])
        self.assertIsNone(scope.summary("complete", "passed", "Passed", dict(COUNTS, passed=True))["counts"])
        self.assertIsNone(scope.summary("complete", "passed", "Passed", dict(COUNTS, extra=CANARY))["counts"])

    def test_full_run_uses_the_fixed_scope_config_and_rechecks_source_and_cleanup(self):
        code, value = self.run_main()
        self.assertEqual((code, value["status"], value["counts"]), (0, "Passed", COUNTS))
        self.assertTrue((self.out / "source-after.json").is_file())
        self.api.stop.assert_called_once()
        self.assertEqual(self.api.stop.call_args.args[0], self.calls[-1][3])
        self.assertGreaterEqual(self.source.call_count, 5)
        self.assertEqual(len({id(call[3]) for call in self.calls}), 1)
        browser = next(call for call in self.calls if "test" in call[0])
        self.assertEqual(browser[0], [self.tools.node, str(self.tools.playwright), "test", "--config",
                                      str(self.tools.config)])
        self.assertEqual(browser[1], self.repo / "web")
        self.assertNotIn("AUDIT_FACT_EXPECTATION_FILE", browser[2])
        self.assertNotIn("PLATFORM_ENV_FILE", browser[2])

    def test_nonzero_child_with_a_residual_passed_report_and_bad_reports_never_pass(self):
        cases = [
            (PASSED, 7, "browser_exit"),
            (None, 0, "invalid_report"),
            (dict(PASSED, total=1), 0, "invalid_report"),
            (dict(PASSED, total=3), 0, "invalid_report"),
            (dict(PASSED, passed=1, skipped=1), 0, "browser_not_passed"),
            (dict(PASSED, passed=1, failed=1), 0, "browser_not_passed"),
            (dict(PASSED, status="failed"), 0, "browser_not_passed"),
            (dict(PASSED, status="timedout"), 0, "browser_not_passed"),
            (dict(PASSED, status="interrupted"), 0, "browser_not_passed"),
            (dict(PASSED, extra=CANARY), 0, "invalid_report"),
            (b'{"status":"passed","total":2,"passed":2,"failed":0,"skipped":0,"total":2}', 0, "invalid_report"),
        ]
        for index, (report, browser_code, reason) in enumerate(cases):
            with self.subTest(index=index, reason=reason):
                self.fresh_out("scope-fail-" + str(index))
                self.report = report
                self.browser_code = browser_code
                before = self.api.stop.call_count
                code, value = self.run_main()
                self.assertEqual((code, value["status"], value["reason"]), (1, "Failed", reason))
                self.assertEqual(self.api.stop.call_count, before + 1)
                self.assertFalse((self.out / "source-after.json").exists())

    def test_source_drift_cleanup_failure_and_occupied_port_are_not_passed(self):
        self.fresh_out("source-drift")
        self.source.side_effect = [self.frozen, dict(self.frozen, source_sha256="c" * 64)]
        code, value = self.run_main()
        self.assertEqual((code, value["status"], value["reason"]), (1, "Failed", "source_drift"))
        self.launch.assert_not_called()
        self.assertFalse(any("test" in call[0] for call in self.calls))
        self.assertFalse((self.out / "source-after.json").exists())

        self.source.side_effect = None
        self.source.return_value = self.frozen
        self.fresh_out("cleanup-failure")
        self.cleanup_error = runtime.Failure("stop_failed")
        code, value = self.run_main()
        self.assertEqual((code, value["status"], value["reason"]), (1, "Failed", "stop_failed"))
        self.api.stop.assert_called_once()
        self.assertFalse((self.out / "source-after.json").exists())

        self.cleanup_error = None
        launches = self.launch.call_count
        self.fresh_out("port-occupied")
        with mock.patch.object(runtime, "assert_port_free", side_effect=runtime.Failure("port_in_use")):
            code, value = self.run_main()
        self.assertEqual((code, value["status"], value["reason"]), (1, "Failed", "port_in_use"))
        self.assertEqual(self.launch.call_count, launches)
        self.assertFalse(self.out.exists())

    def test_dependencies_uses_only_the_fixed_scope_config_without_the_legacy_registry(self):
        with mock.patch.object(scope.shutil, "which", side_effect=lambda name, **_kwargs: f"/mock/{name}"), \
                mock.patch.object(scope.Path, "is_file", return_value=True), \
                mock.patch.object(scope.signal, "getsignal", return_value=signal.SIG_DFL), \
                mock.patch.object(legacy, "dependencies", side_effect=AssertionError("legacy registry alias")):
            tools = self.original_dependencies(self.config(), self.env)
        self.assertEqual(tools.config, self.repo / "web/test/browser/evidence" / scope.CONFIG)
        self.assertEqual(tools.config.name, "governanceScope.playwright.config.ts")
        self.assertEqual((tools.go, tools.node, tools.git), ("/mock/go", "/mock/node", "/mock/git"))
        with self.assertRaises(runtime.Failure) as caught:
            self.original_dependencies(types.SimpleNamespace(profile="evidence", repo=self.repo), self.env)
        self.assertEqual(caught.exception.reason, "invalid_arguments")
        self.assertTrue(caught.exception.missing)


class ControllerScopeFlags(unittest.TestCase):
    def test_required_io_flags_cannot_be_zero(self):
        config = legacy.Config(Path('/synthetic-repository'), Path('/synthetic-output'), 'http://localhost:34567', 34568, scope.PROFILE)
        with mock.patch.object(scope.shutil, 'which', return_value='/usr/bin/synthetic'), \
                mock.patch.object(scope.Path, 'is_file', return_value=True), \
                mock.patch.object(scope.signal, 'getsignal', return_value=signal.SIG_DFL):
            for flag in ('O_NOFOLLOW', 'O_NONBLOCK', 'O_DIRECTORY'):
                with self.subTest(flag=flag), mock.patch.object(scope.os, flag, 0):
                    with self.assertRaises(runtime.Failure) as caught:
                        scope.dependencies(config, {})
                    self.assertEqual(caught.exception.reason, 'unsupported_runtime')


if __name__ == "__main__":
    unittest.main()
