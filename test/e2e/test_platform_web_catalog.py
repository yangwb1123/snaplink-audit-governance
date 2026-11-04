#!/usr/bin/env python3
"""Controlled catalog profile contract. No browser, identity, HTTP or Go runs."""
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

import platform_web_evidence as evidence
import platform_web_runtime as runtime

CANARY = "secret-catalog-password-token-path-response-canary"
PASSED = {"status": "passed", "total": 11, "passed": 11, "failed": 0, "skipped": 0}
CATALOG_PASSED = {"status": "passed", "total": 2, "passed": 2, "failed": 0, "skipped": 0}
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


class CatalogRunnerFixture(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.out = self.root / "evidence"
        self.env = {
            evidence.AUTHORIZED: "true",
            evidence.OUTPUT: str(self.out),
            "AUDIT_WEB_PASSWORD": CANARY,
            "SNAPLINK_IDP_URL": "http://localhost:34567",
            "AUDIT_NATIVE_API_PORT": "34568",
            "PATH": "/usr/bin",
        }
        self.tools = evidence.Tools(
            "/mock/go",
            "/mock/node",
            "/mock/git",
            self.repo / "web/node_modules/@playwright/test/cli.js",
            self.repo / "web/node_modules/vite/dist/node/index.js",
            self.repo / "web/test/browser/evidence/catalog.playwright.config.ts",
        )
        self.frozen = {"head": "1" * 40, "index_sha256": "b" * 64, "source_sha256": SHA, "files": {"new-source": {"bytes": 1}}}
        self.calls = []
        self.report = CATALOG_PASSED
        self.browser_code = 0
        self.api = mock.Mock()
        self.api.owns_listener.return_value = True
        self.api.stop.return_value = 0
        self.source = mock.Mock(return_value=self.frozen)
        self.launch = mock.Mock(return_value=self.api)
        self.original_dependencies = evidence.dependencies
        for name, replacement in (
            ("dependencies", mock.Mock(return_value=self.tools)),
            ("check_dependencies", mock.Mock()),
        ):
            patcher = mock.patch.object(evidence, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        for name, replacement in (
            ("SignalBudget", Budget),
            ("source_state", self.source),
            ("OwnedProcess", self.launch),
            ("wait_ready", mock.Mock()),
            ("assert_port_free", mock.Mock()),
            ("discover", mock.Mock(return_value=self.env["SNAPLINK_IDP_URL"] + "/jwks")),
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


class CatalogProfile(CatalogRunnerFixture):
    def test_catalog_profile_requires_exactly_two_and_uses_only_catalog_config(self):
        code, value = self.run_main(("--profile", "catalog"))
        self.assertEqual(code, 0)
        self.assertEqual(value["status"], "Passed")
        self.assertEqual(value["counts"], {"total": 2, "passed": 2, "failed": 0, "skipped": 0})
        self.assertTrue((self.out / "source-after.json").is_file())
        self.api.stop.assert_called_once()
        self.assertEqual(self.api.stop.call_args.args[0], self.calls[-1][3])
        self.assertGreaterEqual(self.source.call_count, 5)
        self.assertEqual(len({id(call[3]) for call in self.calls}), 1)
        browser = next(call for call in self.calls if "test" in call[0])
        self.assertEqual(browser[0], ["/mock/node", str(self.tools.playwright), "test", "--config", str(self.tools.config)])
        self.assertEqual(Path(browser[0][-1]).name, "catalog.playwright.config.ts")
        self.assertNotIn("evidence", Path(browser[0][-1]).name)
        self.assertEqual(browser[1], self.repo / "web")
        self.assertEqual([key for key, item in browser[2].items() if item == CANARY], ["AUDIT_WEB_PASSWORD"])

    def test_catalog_report_short_long_skipped_failed_timeout_cancel_and_exit_mismatch_fail(self):
        cases = [
            (None, 0, "invalid_report"),
            (dict(CATALOG_PASSED, total=1), 0, "invalid_report"),
            (dict(CATALOG_PASSED, total=3), 0, "invalid_report"),
            (dict(CATALOG_PASSED, passed=1), 0, "invalid_report"),
            ({k: v for k, v in CATALOG_PASSED.items() if k != "failed"}, 0, "invalid_report"),
            (dict(CATALOG_PASSED, extra=CANARY), 0, "invalid_report"),
            (dict(CATALOG_PASSED, passed=1, skipped=1), 0, "browser_not_passed"),
            (dict(CATALOG_PASSED, passed=1, failed=1), 0, "browser_not_passed"),
            (dict(CATALOG_PASSED, status="failed"), 0, "browser_not_passed"),
            (dict(CATALOG_PASSED, status="timedout"), 0, "browser_not_passed"),
            (dict(CATALOG_PASSED, status="interrupted"), 0, "browser_not_passed"),
            (dict(CATALOG_PASSED, total=11, passed=11), 0, "invalid_report"),
            (CATALOG_PASSED, 7, "browser_exit"),
        ]
        for number, (report, browser_code, reason) in enumerate(cases):
            with self.subTest(number=number, reason=reason):
                self.out = self.root / ("catalog-fail-" + str(number))
                self.env[evidence.OUTPUT] = str(self.out)
                self.report = report
                self.browser_code = browser_code
                before = self.api.stop.call_count
                code, value = self.run_main(("--profile", "catalog"))
                self.assertEqual(code, 1)
                self.assertEqual(value["status"], "Failed")
                self.assertEqual(value["reason"], reason)
                self.assertEqual(self.api.stop.call_count, before + 1)
                self.assertFalse((self.out / "source-after.json").exists())

    def test_catalog_read_report_is_strict_and_unknown_profile_rejected_before_read(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "browser-result.json"
            with runtime.Directory(temp) as directory:
                path.write_bytes(json.dumps(CATALOG_PASSED).encode())
                path.chmod(0o600)
                self.assertEqual(evidence.read_report(directory, runtime.Deadline(), "catalog"), CATALOG_PASSED)
                with self.assertRaises(runtime.Failure) as caught:
                    evidence.read_report(directory, runtime.Deadline())
                self.assertEqual(caught.exception.reason, "invalid_report")
                path.write_bytes(json.dumps(PASSED).encode())
                path.chmod(0o600)
                self.assertEqual(evidence.read_report(directory, runtime.Deadline()), PASSED)
                with self.assertRaises(runtime.Failure):
                    evidence.read_report(directory, runtime.Deadline(), "catalog")
                with mock.patch.object(directory, "read") as read:
                    for profile in ("other", "EVIDENCE", "", None, 2):
                        with self.subTest(profile=profile), self.assertRaises(runtime.Failure) as caught:
                            evidence.read_report(directory, runtime.Deadline(), profile)
                        self.assertEqual(caught.exception.reason, "invalid_arguments")
                        self.assertTrue(caught.exception.missing)
                    read.assert_not_called()

    def test_summary_default_remains_eleven_and_only_accepts_the_two_fixed_profiles(self):
        expected = {"total": 2, "passed": 2, "failed": 0, "skipped": 0}
        self.assertIsNone(evidence.summary("complete", "passed", "Passed", expected)["counts"])
        self.assertEqual(evidence.summary("complete", "passed", "Passed", expected, "catalog")["counts"], expected)
        evidence_counts = {"total": 11, "passed": 11, "failed": 0, "skipped": 0}
        self.assertEqual(evidence.summary("complete", "passed", "Passed", evidence_counts)["counts"], evidence_counts)
        self.assertIsNone(evidence.summary("complete", "passed", "Passed", evidence_counts, "catalog")["counts"])
        for profile in ("other", "", None, 2):
            with self.subTest(profile=profile):
                self.assertIsNone(evidence.summary("complete", "passed", "Passed", evidence_counts, profile)["counts"])
        self.assertEqual(evidence.summary(CANARY, CANARY, CANARY, expected, "catalog"),
                         {"phase": "verify", "reason": "internal_error", "status": "Failed", "counts": expected})

    def test_configuration_defaults_to_evidence_and_rejects_unknown_profile_before_paths(self):
        env = dict(self.env)
        with mock.patch.object(evidence.runtime, "absolute_path", return_value=self.out) as absolute, \
                mock.patch.object(evidence.runtime, "check_output") as check:
            self.assertEqual(evidence.configuration([], env, self.repo).profile, "evidence")
            self.assertEqual(evidence.configuration(["--profile", "catalog"], env, self.repo).profile, "catalog")
            self.assertEqual(evidence.configuration(["--profile", "evidence"], env, self.repo).profile, "evidence")
            self.assertEqual(evidence.Config(self.repo, self.out, "http://localhost:34567", 34568).profile, "evidence")
            absolute.reset_mock()
            check.reset_mock()
            for argv in (["--profile", "other"], ["--profile", "CATALOG"], ["--profile", ""], ["--profile"]):
                with self.subTest(argv=argv), self.assertRaises(runtime.Failure) as caught:
                    evidence.configuration(argv, env, self.repo)
                self.assertEqual(caught.exception.reason, "invalid_arguments")
                self.assertTrue(caught.exception.missing)
            absolute.assert_not_called()
            check.assert_not_called()
            overridden = dict(env, AUDIT_EVIDENCE_PROFILE="catalog", PROFILE="catalog")
            self.assertEqual(evidence.configuration([], overridden, self.repo).profile, "evidence")

    def test_unknown_profile_and_secret_argv_are_rejected_before_password_dependencies_http_or_popen(self):
        for argv in (["--profile", "other", "--password", CANARY], ["--profile", "catalog", "--password", CANARY]):
            with self.subTest(argv=argv), \
                    mock.patch.object(evidence, "password_from") as password, \
                    mock.patch.object(evidence, "dependencies") as dependencies, \
                    mock.patch.object(evidence.runtime, "LocalHTTP") as http, \
                    mock.patch.object(evidence.runtime.subprocess, "Popen") as popen, \
                    mock.patch.object(evidence.runtime, "absolute_path") as absolute:
                stdout, stderr = io.StringIO(), io.StringIO()
                with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                    code = evidence.main(argv, dict(self.env), self.repo)
                self.assertEqual(code, 2)
                self.assertEqual(stderr.getvalue(), "")
                self.assertNotIn(CANARY, stdout.getvalue())
                value = json.loads(stdout.getvalue())
                self.assertEqual((value["status"], value["reason"]), ("Missing", "invalid_arguments"))
                for operation in (password, dependencies, http, popen, absolute):
                    operation.assert_not_called()

    def test_dependencies_selects_the_fixed_config_for_each_profile(self):
        with mock.patch.object(evidence.shutil, "which", return_value="/usr/bin/mock"), \
                mock.patch.object(evidence.Path, "is_file", return_value=True), \
                mock.patch.object(evidence.signal, "getsignal", return_value=signal.SIG_DFL):
            default = self.original_dependencies(
                evidence.Config(self.repo, self.out, "http://localhost:34567", 34568), {})
            catalog = self.original_dependencies(
                evidence.Config(self.repo, self.out, "http://localhost:34567", 34568, "catalog"), {})
        self.assertEqual(default.config.name, "playwright.config.ts")
        self.assertEqual(catalog.config.name, "catalog.playwright.config.ts")
        self.assertEqual(evidence.PROFILE_TOTALS, {"evidence": 11, "catalog": 2})
        self.assertEqual(evidence.PROFILE_CONFIGS["catalog"], "catalog.playwright.config.ts")

    def test_catalog_browser_receives_only_the_password_and_minimal_environment(self):
        parent = dict(self.env, HTTP_PROXY=CANARY, HTTPS_PROXY=CANARY, NODE_OPTIONS=CANARY,
                      VITE_SECRET=CANARY, AUDIT_POSTGRES_DSN=CANARY, PLATFORM_ENV_FILE=CANARY,
                      SNAPLINK_HOSTED_LOGIN_URL=CANARY)
        base = evidence.base_environment(parent)
        config = evidence.Config(self.repo, self.out, self.env["SNAPLINK_IDP_URL"], 34568, "catalog")
        child = evidence.browser_environment(base, config, types.SimpleNamespace(path=self.out), CANARY)
        self.assertEqual([key for key, value in child.items() if value == CANARY], ["AUDIT_WEB_PASSWORD"])
        self.assertEqual(child["PATH"], base["PATH"])
        self.assertEqual(child["AUDIT_EVIDENCE_OUTPUT_DIR"], str(self.out))
        self.assertEqual(child["AUDIT_EVIDENCE_RESULT_FILE"], str(self.out / "browser-result.json"))
        self.assertNotIn("PLATFORM_ENV_FILE", child)
        self.assertNotIn("HTTP_PROXY", child)

    def test_private_env_file_is_authoritative_without_password_fallback(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "private.env"
            path.write_text("SNAPLINK_ADMIN_PASSWORD='catalog-file-only-secret'\n")
            path.chmod(0o600)
            self.assertEqual(evidence.password_from({"PLATFORM_ENV_FILE": str(path), "AUDIT_WEB_PASSWORD": CANARY}),
                             "catalog-file-only-secret")
            self.assertEqual(evidence.password_from({"AUDIT_WEB_PASSWORD": CANARY}), CANARY)
            for missing in ("", str(path) + ".missing"):
                with self.subTest(path=missing), self.assertRaises(runtime.Failure):
                    evidence.password_from({"PLATFORM_ENV_FILE": missing, "AUDIT_WEB_PASSWORD": CANARY})


if __name__ == "__main__":
    unittest.main()
