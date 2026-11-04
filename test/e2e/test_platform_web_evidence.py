#!/usr/bin/env python3
"""New public runner contract tests. Build/process/HTTP are controlled mocks.

No test launches Go, Node, a browser, a Native API or real identity requests.
"""
from __future__ import annotations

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

import platform_web_evidence as evidence
import platform_web_runtime as runtime

CANARY = "secret-password-token-path-response-stdout-stderr-canary"
PASSED = {"status": "passed", "total": 11, "passed": 11, "failed": 0, "skipped": 0}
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


class RunnerFixture(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.out = self.root / "evidence"
        self.env = {evidence.AUTHORIZED: "true", evidence.OUTPUT: str(self.out), "AUDIT_WEB_PASSWORD": CANARY,
                    "SNAPLINK_IDP_URL": "http://localhost:34567", "AUDIT_NATIVE_API_PORT": "34568", "PATH": "/usr/bin"}
        self.tools = evidence.Tools("/mock/go", "/mock/node", "/mock/git", self.repo / "web/node_modules/@playwright/test/cli.js",
                                    self.repo / "web/node_modules/vite/dist/node/index.js", self.repo / "web/test/browser/evidence/playwright.config.ts")
        self.frozen = {"head": "1" * 40, "index_sha256": "b" * 64, "source_sha256": SHA, "files": {"new-source": {"bytes": 1}}}
        self.calls = []
        self.report = PASSED
        self.browser_code = 0
        self.error_stage = None
        self.error = runtime.Failure("timeout")
        self.api = mock.Mock()
        self.api.owns_listener.return_value = True
        self.api.stop.return_value = 0
        self.after_stop = None

        def stop(_deadline):
            if self.after_stop:
                self.after_stop()
            return 0

        self.api.stop.side_effect = stop
        for name, replacement in (
            ("dependencies", mock.Mock(return_value=self.tools)),
        ):
            patcher = mock.patch.object(evidence, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.source = mock.Mock(return_value=self.frozen)
        self.launch = mock.Mock(return_value=self.api)
        self.ready = mock.Mock()
        self.port = mock.Mock()
        for name, replacement in (("SignalBudget", Budget), ("source_state", self.source),
                                  ("OwnedProcess", self.launch), ("wait_ready", self.ready),
                                  ("assert_port_free", self.port), ("discover", mock.Mock(return_value=self.env["SNAPLINK_IDP_URL"] + "/jwks")),
                                  ("command", self.command)):
            patcher = mock.patch.object(runtime, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def command(self, argv, cwd, env, deadline, cap, **kwargs):
        self.calls.append((list(argv), cwd, dict(env), deadline, cap))
        stage = "native" if "build" in argv else "web" if "--eval" in argv and "await build(" in argv[-1] else "browser" if "test" in argv else "dependency"
        if stage == self.error_stage:
            raise self.error
        if stage == "native":
            (self.out / "bin/current-audit-api").write_bytes(b"mock-current-binary")
        elif stage == "web":
            (self.out / "web-production/assets").mkdir(parents=True)
            (self.out / "web-production/index.html").write_bytes(b"production html")
            (self.out / "web-production/assets/app.js").write_bytes(b"current app")
        elif stage == "browser":
            if self.report is not None:
                raw = self.report if isinstance(self.report, bytes) else json.dumps(self.report).encode()
                fd = os.open(self.out / "browser-result.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.write(fd, raw)
                finally:
                    os.close(fd)
            return self.browser_code, b""
        return 0, b""

    def run_main(self, argv=()):
        stdout, stderr = io.StringIO(), io.StringIO()
        before = dict(os.environ)
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = evidence.main(list(argv), dict(self.env), self.repo)
        self.assertEqual(dict(os.environ), before)
        self.assertEqual(stderr.getvalue(), "")
        self.assertNotIn(CANARY, stdout.getvalue())
        value = json.loads(stdout.getvalue())
        self.assertEqual(set(value), {"phase", "reason", "status", "counts"})
        return code, value

    def test_success_current_source_build_and_exact_b_profile(self):
        code, value = self.run_main()
        self.assertEqual((code, value["status"], value["counts"]), (0, "Passed", {k: PASSED[k] for k in ("total", "passed", "failed", "skipped")}))
        self.assertTrue((self.out / "source-before.json").is_file())
        self.assertTrue((self.out / "source-after.json").is_file())
        self.assertEqual(stat.S_IMODE(self.out.stat().st_mode), 0o700)
        self.api.stop.assert_called_once()
        self.assertEqual(self.ready.call_count, 1)
        self.assertGreaterEqual(self.source.call_count, 5)
        self.assertEqual(len({id(call[3]) for call in self.calls}), 1)
        native = next(call for call in self.calls if "build" in call[0])
        self.assertEqual(native[0][-1], "./cmd/audit-api")
        web = next(call for call in self.calls if "--eval" in call[0] and "await build(" in call[0][-1])
        self.assertIn('"envDir": false', web[0][-1])
        self.assertIn(str(self.out / "web-production"), web[0][-1])
        self.assertIn('"emptyOutDir": false', web[0][-1])
        browser = next(call for call in self.calls if "test" in call[0])
        self.assertEqual(browser[0], ["/mock/node", str(self.tools.playwright), "test", "--config", str(self.tools.config)])
        self.assertNotIn("pnpm", " ".join(browser[0]))
        self.assertEqual(json.loads((self.out / "web-production-manifest.json").read_bytes())["schema_version"], 1)
        self.assertEqual(json.loads((self.out / "browser-result.json").read_bytes()), PASSED)

    def test_poisoned_parent_is_not_propagated_password_only_to_browser(self):
        self.env.update({name: CANARY for name in (
            "AUDIT_POSTGRES_DSN", "AUDIT_QUERY_CLICKHOUSE_DSN", "AUDIT_S3_SECRET_KEY", "AUDIT_VAULT_TOKEN", "AUDIT_LEDGERED_BROKERS",
            "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "NO_PROXY", "NODE_OPTIONS", "VITE_SECRET", "VITE_SNAPLINK_CLIENT_SECRET",
            "GIT_CONFIG", "GOFLAGS", "GOENV", "GOTOOLCHAIN", "SNAPLINK_HOSTED_LOGIN_URL", "PLAYWRIGHT_HTML_REPORT", "PLAYWRIGHT_JSON_OUTPUT_FILE",
        )})
        self.assertEqual(self.run_main()[0], 0)
        browser = next(call for call in self.calls if "test" in call[0])
        allowed = evidence.browser_environment(evidence.base_environment(self.env), evidence.Config(self.repo, self.out, self.env["SNAPLINK_IDP_URL"], 34568), types.SimpleNamespace(path=self.out), CANARY)
        self.assertEqual(browser[2], allowed)
        self.assertEqual([key for key, value in browser[2].items() if value == CANARY], ["AUDIT_WEB_PASSWORD"])
        for argv, _, child_env, _, _ in self.calls:
            self.assertNotIn(CANARY, " ".join(argv))
            if "test" not in argv:
                self.assertNotIn(CANARY, child_env.values())
        api_env = self.launch.call_args.args[2]
        self.assertNotIn(CANARY, api_env.values())
        self.assertEqual(api_env["AUDIT_ALLOW_DEV_AUTH"], "false")
        self.assertEqual(api_env["AUDIT_BOOTSTRAP_TENANT"], "platform-local")
        self.assertNotEqual(api_env["AUDIT_SIGNING_SECRET"], api_env["AUDIT_ENCRYPTION_KEY"])
        self.assertNotIn("AUDIT_WEB_PASSWORD", api_env)
        self.assertNotIn("PLATFORM_ENV_FILE", browser[2])
        self.assertEqual(browser[2]["AUDIT_API_URL"], "http://localhost:34568")
        self.assertEqual(browser[2]["SNAPLINK_HOSTED_LOGIN_URL"], "http://localhost:34567/auth/login")
        for path in self.out.rglob("*"):
            if path.is_file():
                self.assertNotIn(CANARY.encode(), path.read_bytes())
                self.assertNotIn(api_env["AUDIT_SIGNING_SECRET"].encode(), path.read_bytes())

    def test_report_all_counterexamples_fail_and_always_stop_api(self):
        cases = [None, b"not-json", b"{}", b"[]", b"null", b'{"status":"passed","status":"failed","total":11,"passed":11,"failed":0,"skipped":0}',
                 dict(PASSED, extra=CANARY), {k: v for k, v in PASSED.items() if k != "failed"}, dict(PASSED, status=CANARY),
                 dict(PASSED, status=None), dict(PASSED, status=1), dict(PASSED, total=10), dict(PASSED, total=12),
                 dict(PASSED, passed=10), dict(PASSED, passed=10, skipped=1), dict(PASSED, passed=10, failed=1),
                 dict(PASSED, status="failed"), dict(PASSED, status="timedout"), dict(PASSED, status="interrupted")]
        for key in ("total", "passed", "failed", "skipped"):
            for invalid in (True, False, -1, 1.5, "11", None, 2**53, float("nan"), float("inf")):
                cases.append(dict(PASSED, **{key: invalid}))
        # One isolated output and one launch per case: no retry of unknown runs.
        for number, result in enumerate(cases):
            with self.subTest(number=number):
                self.out = self.root / ("case-" + str(number))
                self.env[evidence.OUTPUT] = str(self.out)
                self.report = result
                before = self.api.stop.call_count
                code, value = self.run_main()
                self.assertEqual(code, 1)
                self.assertEqual(value["status"], "Failed")
                self.assertEqual(self.api.stop.call_count, before + 1)
                self.assertFalse((self.out / "source-after.json").exists())
                if result is None:
                    self.assertFalse((self.out / "browser-result.json").exists())

    def test_child_nonzero_cannot_be_overridden_by_green_report(self):
        self.browser_code = 7
        code, value = self.run_main()
        self.assertEqual((code, value["reason"]), (1, "browser_exit"))
        self.api.stop.assert_called_once()

    def test_report_io_error_and_wrong_mode_fail_not_rewritten(self):
        original = evidence.read_report

        def wrong_mode(out, deadline):
            (out.path / "browser-result.json").chmod(0o644)
            return original(out, deadline)

        with mock.patch.object(evidence, "read_report", side_effect=wrong_mode):
            self.assertEqual(self.run_main()[0], 1)
        self.assertEqual(stat.S_IMODE((self.out / "browser-result.json").stat().st_mode), 0o644)
        self.api.stop.assert_called_once()

    def test_unknown_listener_refused_before_files_http_or_child_and_not_killed(self):
        self.port.side_effect = runtime.Failure("port_in_use")
        code, value = self.run_main()
        self.assertEqual((code, value["reason"]), (1, "port_in_use"))
        self.assertFalse(self.out.exists())
        self.launch.assert_not_called()
        self.api.stop.assert_not_called()
        self.assertEqual(self.calls, [])
        runtime.discover.assert_not_called()

    def test_ready_failure_cancel_timeout_stop_and_no_browser(self):
        for number, error in enumerate((runtime.Failure("api_not_ready"), KeyboardInterrupt(), runtime.Failure("timeout"), OSError(CANARY))):
            self.out = self.root / ("ready-" + str(number))
            self.env[evidence.OUTPUT] = str(self.out)
            self.calls.clear()
            self.ready.side_effect = error
            before = self.api.stop.call_count
            with self.subTest(number=number):
                self.assertEqual(self.run_main()[0], 1)
                self.assertEqual(self.api.stop.call_count, before + 1)
                self.assertFalse(any("test" in call[0] for call in self.calls))
                self.assertTrue(self.out.exists())

    def test_browser_cancel_timeout_failure_stop_and_preserve_artifacts(self):
        self.error_stage = "browser"
        for number, error in enumerate((KeyboardInterrupt(), runtime.Failure("timeout"), OSError(CANARY))):
            self.out = self.root / ("browser-" + str(number))
            self.env[evidence.OUTPUT] = str(self.out)
            self.error = error
            before = self.api.stop.call_count
            with self.subTest(number=number):
                self.assertEqual(self.run_main()[0], 1)
                self.assertEqual(self.api.stop.call_count, before + 1)
                self.assertTrue((self.out / "web-production-manifest.json").exists())
                self.assertFalse((self.out / "browser-result.json").exists())

    def test_build_cancel_failure_never_starts_native_api(self):
        self.error_stage = "native"
        self.error = KeyboardInterrupt()
        code, value = self.run_main()
        self.assertEqual((code, value["reason"]), (1, "interrupted"))
        self.launch.assert_not_called()
        self.api.stop.assert_not_called()
        self.assertTrue(self.out.exists())

    def test_source_drift_at_build_or_during_cleanup_cannot_publish_success(self):
        changed = dict(self.frozen, source_sha256="c" * 64)
        self.source.side_effect = [self.frozen, changed]
        self.assertEqual(self.run_main()[0], 1)
        self.launch.assert_not_called()
        self.out = self.root / "cleanup-drift"
        self.env[evidence.OUTPUT] = str(self.out)
        self.source.side_effect = None
        self.source.return_value = self.frozen
        self.after_stop = lambda: setattr(self.source, "return_value", changed)
        code, value = self.run_main()
        self.assertEqual((code, value["reason"]), (1, "source_drift"))
        self.assertFalse((self.out / "source-after.json").exists())

    def test_stop_failure_and_nonzero_api_shutdown_never_succeed_or_retry(self):
        for number, outcome in enumerate((OSError(CANARY), 1, -9)):
            self.out = self.root / ("stop-" + str(number))
            self.env[evidence.OUTPUT] = str(self.out)
            self.api.stop.side_effect = outcome if isinstance(outcome, Exception) else None
            self.api.stop.return_value = outcome
            before = self.api.stop.call_count
            with self.subTest(number=number):
                code, value = self.run_main()
                self.assertEqual((code, value["phase"], value["reason"]), (1, "cleanup", "stop_failed"))
                self.assertEqual(self.api.stop.call_count, before + 1)
                self.assertTrue((self.out / "browser-result.json").exists())

    def test_cancellation_during_cleanup_is_not_green_and_is_not_retried(self):
        budget = Budget(runtime.Deadline())
        self.after_stop = lambda: setattr(budget, "interrupted", True)
        with mock.patch.object(runtime, "SignalBudget", return_value=budget):
            code, value = self.run_main()
        self.assertEqual((code, value["reason"]), (1, "interrupted"))
        self.assertEqual(budget.cleanup_calls, 1)
        self.api.stop.assert_called_once()
        self.assertFalse((self.out / "source-after.json").exists())

    def test_api_pid_listener_disappearing_blocks_browser(self):
        self.api.owns_listener.return_value = False
        code, value = self.run_main()
        self.assertEqual((code, value["reason"]), (1, "api_exited"))
        self.assertFalse(any("test" in call[0] for call in self.calls))
        self.api.stop.assert_called_once()

    def test_missing_offline_dependencies_exit_two_and_do_not_build_or_launch(self):
        with mock.patch.object(evidence, "check_dependencies", side_effect=runtime.Failure("dependency_missing", True)):
            code, value = self.run_main()
        self.assertEqual((code, value["status"], value["reason"]), (2, "Missing", "dependency_missing"))
        self.launch.assert_not_called()
        self.assertEqual(self.calls, [])


class Inputs(unittest.TestCase):
    def test_go_build_preserves_checksum_filesystem_and_engineering_profile(self):
        base = {"HOME": "/synthetic/home", "TMPDIR": "/synthetic/original-temp"}
        env = evidence.go_environment(base, types.SimpleNamespace(path=Path("/synthetic/new-output")))
        self.assertEqual(env["GOTOOLCHAIN"], "auto")
        self.assertNotEqual(env.get("GOSUMDB"), "off")
        self.assertNotIn("GOCACHE", env)
        self.assertNotIn("GOTMPDIR", env)
        self.assertEqual(env["TMPDIR"], base["TMPDIR"])
        self.assertEqual(env["GOMAXPROCS"], "2")
        self.assertIn("-p=1", env["GOFLAGS"].split())
        self.assertIn("-mod=readonly", env["GOFLAGS"].split())
        self.assertEqual(env["GOPROXY"], "off")
        self.assertEqual(base, {"HOME": "/synthetic/home", "TMPDIR": "/synthetic/original-temp"})

    def main_value(self, env, argv=(), repo=Path("/unused-repo")):
        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = evidence.main(list(argv), env, repo)
        self.assertEqual(stderr.getvalue(), "")
        self.assertNotIn(CANARY, stdout.getvalue())
        return code, json.loads(stdout.getvalue())

    def test_authorization_must_be_exact_true_before_zero_file_http_popen(self):
        for flag in (None, "", "TRUE", "True", "1", "true ", " true", "false"):
            env = {"PLATFORM_ENV_FILE": CANARY, evidence.OUTPUT: CANARY}
            if flag is not None:
                env[evidence.AUTHORIZED] = flag
            with self.subTest(flag=flag), mock.patch.object(evidence, "configuration") as config, mock.patch.object(evidence, "read_private_env") as private, \
                    mock.patch.object(runtime.os, "open") as opened, mock.patch.object(runtime.os, "mkdir") as mkdir, \
                    mock.patch.object(runtime, "LocalHTTP") as http, mock.patch.object(runtime.subprocess, "Popen") as popen:
                code, value = self.main_value(env, ("--password", CANARY))
                self.assertEqual((code, value["reason"]), (2, "not_authorized"))
                for operation in (config, private, opened, mkdir, http, popen):
                    operation.assert_not_called()

    def test_bad_inputs_validated_before_password_http_or_popen(self):
        valid = {evidence.AUTHORIZED: "true", evidence.OUTPUT: "/unused-out"}
        for overrides, argv in (({}, ("--password", CANARY)), ({"SNAPLINK_IDP_URL": "http://evil.invalid/"}, ()),
                                ({"AUDIT_API_URL": CANARY}, ()), ({"AUDIT_NATIVE_API_URL": CANARY}, ()),
                                ({"AUDIT_NATIVE_API_PORT": "0"}, ()), ({"AUDIT_NATIVE_API_PORT": "5178"}, ()),
                                ({"AUDIT_NATIVE_API_PORT": "34567 "}, ()), ({evidence.OUTPUT: ""}, ()),
                                ({evidence.OUTPUT: "/a/../b"}, ())):
            with self.subTest(overrides=overrides, argv=argv), mock.patch.object(evidence, "read_private_env") as private, \
                    mock.patch.object(runtime, "LocalHTTP") as http, mock.patch.object(runtime.subprocess, "Popen") as popen:
                code, value = self.main_value(dict(valid, **overrides), argv)
                self.assertEqual((code, value["status"]), (2, "Missing"))
                for operation in (private, http, popen):
                    operation.assert_not_called()

    def test_authoritative_private_file_only_one_canonical_key_no_fallback(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "private.env"
            path.write_text("SNAPLINK_ADMIN_PASSWORD='file-only-secret'\nUNSELECTED=$(do-not-execute)\n")
            path.chmod(0o600)
            env = {"PLATFORM_ENV_FILE": str(path), "AUDIT_WEB_PASSWORD": CANARY}
            before = dict(os.environ)
            self.assertEqual(evidence.password_from(env), "file-only-secret")
            self.assertEqual(dict(os.environ), before)
            path.write_text("UNSELECTED='unrelated'\n")
            for value in (str(path), str(path) + ".missing", ""):
                with self.subTest(path=value), self.assertRaises(runtime.Failure):
                    evidence.password_from(dict(env, PLATFORM_ENV_FILE=value))
            with mock.patch.object(evidence, "read_private_env", return_value={"SNAPLINK_ADMIN_PASSWORD": "selected"}) as reader:
                self.assertEqual(evidence.password_from(env), "selected")
                reader.assert_called_once_with(str(path), {"SNAPLINK_ADMIN_PASSWORD"})
            self.assertEqual(evidence.password_from({"AUDIT_WEB_PASSWORD": CANARY}), CANARY)
            for value in (None, "", "x\n", "x" * 4097):
                with self.subTest(value=str(value)[:10]), self.assertRaises(runtime.Failure):
                    evidence.password_from({"AUDIT_WEB_PASSWORD": value})

    def test_report_special_missing_bad_utf8_large_and_io_errors(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "browser-result.json"
            with runtime.Directory(temp) as directory:
                with self.assertRaises(runtime.Failure) as caught:
                    evidence.read_report(directory, runtime.Deadline())
                self.assertEqual(caught.exception.reason, "invalid_report")
                for raw in (bytes([255]), b"x" * 4097):
                    path.write_bytes(raw)
                    path.chmod(0o600)
                    with self.assertRaises(runtime.Failure):
                        evidence.read_report(directory, runtime.Deadline())
                    path.unlink()
                external = Path(temp) / "other"
                external.write_text(json.dumps(PASSED))
                external.chmod(0o600)
                for kind in ("symlink", "hardlink", "fifo", "directory"):
                    if kind == "symlink":
                        path.symlink_to(external)
                    elif kind == "hardlink":
                        os.link(external, path)
                    elif kind == "fifo":
                        os.mkfifo(path, 0o600)
                    else:
                        path.mkdir()
                    with self.subTest(kind=kind), self.assertRaises(runtime.Failure):
                        evidence.read_report(directory, runtime.Deadline())
                    path.rmdir() if kind == "directory" else path.unlink()
                with mock.patch.object(directory, "read", side_effect=PermissionError(CANARY)), self.assertRaises(runtime.Failure) as caught:
                    evidence.read_report(directory, runtime.Deadline())
                self.assertEqual(caught.exception.reason, "invalid_report")
                self.assertNotIn(CANARY, str(caught.exception))

    def test_static_dependency_missing_does_not_create_output_or_auto_install(self):
        config = evidence.Config(Path("/unused-repo"), Path("/unused-out"), "http://localhost:34567", 34568)
        with mock.patch.object(evidence.shutil, "which", return_value=None), mock.patch.object(runtime.subprocess, "Popen") as popen:
            with self.assertRaises(runtime.Failure) as caught:
                evidence.dependencies(config, {})
            self.assertTrue(caught.exception.missing)
            popen.assert_not_called()

    def test_summary_closed_vocabulary_never_reflects_exception_or_config(self):
        value = evidence.summary(CANARY, CANARY, "Failed")
        self.assertEqual(value, {"phase": "verify", "reason": "internal_error", "status": "Failed", "counts": None})
        self.assertEqual(evidence.summary(CANARY, CANARY, CANARY, {"passed": CANARY}), value)

    def test_make_target_is_explicit_system_python(self):
        makefile = Path(__file__).absolute().parents[2] / "Makefile"
        self.assertIn("web-evidence-e2e:\n\t/usr/bin/python3 -B test/e2e/platform_web_evidence.py", makefile.read_text())


if __name__ == "__main__":
    unittest.main()
