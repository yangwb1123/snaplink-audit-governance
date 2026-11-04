#!/usr/bin/env python3
"""Offline fact-expectation tool tests: synthetic data, own tmp, no platform I/O."""
from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import socket
import stat
import tempfile
import unittest
from unittest import mock

import platform_fact_expectation as tool

FIXTURE = {
    "tenant_id": "platform-local",
    "event_id": "fixture-external-fact-1",
    "source_system": "fixture-external.source",
    "event_type": "fixture.external.security",
    "schema_id": "fixture.external.security",
    "schema_version": 1,
    "operation_id": "fixture-operation-1",
    "correlation_id": "fixture-correlation-1",
    "fact_kind": "file.created",
}
CANARY = "offline-secret-credential-token-path-response-canary"


class ToolCase(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.input_dir = self.private_dir("input")
        self.output_dir = self.private_dir("output")

    def private_dir(self, name):
        path = self.root / name
        path.mkdir(mode=0o700)
        path.chmod(0o700)
        return path

    def write_json(self, value, name="input.json", directory=None):
        path = (directory or self.input_dir) / name
        path.write_text(json.dumps(value, ensure_ascii=True, separators=(",", ":")), encoding="utf-8")
        path.chmod(0o600)
        return path

    def write_raw(self, raw, name="input.json", directory=None):
        path = (directory or self.input_dir) / name
        path.write_bytes(raw)
        path.chmod(0o600)
        return path

    def output(self, name="output.json"):
        return self.output_dir / name

    def run_main(self, argv, env=None):
        stdout, stderr = io.StringIO(), io.StringIO()
        before = dict(os.environ)
        with mock.patch.dict(os.environ, env or {}, clear=False):
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                code = tool.main(list(argv))
        self.assertEqual(dict(os.environ), before)
        self.assertEqual(stderr.getvalue(), "")
        value = json.loads(stdout.getvalue())
        self.assertEqual(set(value), {"status", "reason", "format"})
        self.assertEqual(value["format"], tool.FORMAT)
        return code, value, stdout.getvalue()

    def assert_failure(self, input_path, output_path=None, reason=None):
        output_path = output_path or self.output("failed.json")
        with self.assertRaises(tool.Failure) as caught:
            tool.execute(input_path, output_path)
        if reason:
            self.assertEqual(caught.exception.reason, reason)
        return caught.exception


class FormatAndValues(ToolCase):
    def test_valid_input_adds_format_preserves_values_and_writes_sorted_utf8_newline(self):
        path = self.write_json(FIXTURE)
        out = self.output()
        tool.execute(path, out)
        raw = out.read_bytes()
        self.assertTrue(raw.endswith(b"\n"))
        self.assertFalse(raw.endswith(b"\r\n"))
        value = json.loads(raw)
        self.assertEqual(value, dict(FIXTURE, format=tool.FORMAT))
        self.assertEqual(list(value), sorted(value))
        self.assertIn("fixture-external.source".encode(), raw)
        self.assertEqual(stat.S_IMODE(out.stat().st_mode), 0o600)

    def test_input_format_is_optional_but_when_present_must_be_exact(self):
        with_format = dict(FIXTURE, format=tool.FORMAT)
        path = self.write_json(with_format)
        tool.execute(path, self.output())
        self.assertEqual(json.loads(self.output().read_bytes()), with_format)
        bad = self.write_json(dict(FIXTURE, format=tool.FORMAT + "-other"), name="bad.json")
        self.assert_failure(bad, reason="invalid_input")

    def test_required_unknown_nested_array_null_bool_and_trailing_values_are_rejected(self):
        cases = []
        for missing in ("tenant_id", "event_id", "source_system", "event_type", "schema_id", "schema_version"):
            value = dict(FIXTURE)
            value.pop(missing)
            cases.append(value)
        cases.extend([
            dict(FIXTURE, unknown=CANARY),
            dict(FIXTURE, schema_id={"nested": "x"}),
            dict(FIXTURE, event_type=["x"]),
            dict(FIXTURE, operation_id=None),
            dict(FIXTURE, fact_kind=True),
            dict(FIXTURE, correlation_id=1),
        ])
        for number, value in enumerate(cases):
            with self.subTest(number=number):
                path = self.write_json(value, name=f"case-{number}.json")
                self.assert_failure(path, reason="invalid_input")
        base = self.write_json(FIXTURE, name="base.json").read_bytes()
        trailing = self.write_raw(base + b"x", name="trailing.json")
        self.assert_failure(trailing, reason="invalid_input")

    def test_duplicate_key_even_after_json_escape_is_rejected(self):
        raw = json.dumps(FIXTURE, separators=(",", ":")).encode()
        duplicated = raw.replace(b'"tenant_id":"platform-local"',
                                 b'"tenant_id":"platform-local","\\u0074enant_id":"other"', 1)
        self.assertIn(b'\\u0074enant_id', duplicated)
        path = self.write_raw(duplicated, name="duplicate.json")
        self.assert_failure(path, reason="invalid_input")

    def test_schema_version_must_be_a_positive_safe_integer_token(self):
        base = json.dumps(FIXTURE, separators=(",", ":")).encode()
        valid = self.write_raw(base.replace(b'"schema_version":1', b'"schema_version":9007199254740991', 1),
                               name="valid-version.json")
        tool.execute(valid, self.output("valid-version-out.json"))
        for number, token in enumerate((b"0", b"-0", b"-1", b"1.0", b"1e0", b'"1"', b"true",
                                        b"9007199254740992", b"01")):
            with self.subTest(token=token):
                raw = base.replace(b'"schema_version":1', b'"schema_version":' + token, 1)
                path = self.write_raw(raw, name=f"version-{number}.json")
                self.assert_failure(path, reason="invalid_input")

    def test_string_boundaries_controls_surrogates_and_length_are_rejected(self):
        cases = [
            dict(FIXTURE, tenant_id="\u00a0platform-local"),
            dict(FIXTURE, tenant_id="platform-local\u3000"),
            dict(FIXTURE, event_type="fixture\u0000security"),
            dict(FIXTURE, schema_id=""),
            dict(FIXTURE, operation_id="x" * 4097),
            dict(FIXTURE, fact_kind="\ud800"),
        ]
        for number, value in enumerate(cases):
            with self.subTest(number=number):
                path = self.write_json(value, name=f"string-{number}.json")
                self.assert_failure(path, reason="invalid_input")
        # FEFF is not White_Space in the shared Go-compatible rule.
        allowed = self.write_json(dict(FIXTURE, fact_kind="file\uFEFFcreated"), name="feff.json")
        tool.execute(allowed, self.output("feff-out.json"))
        self.assertEqual(json.loads(self.output("feff-out.json").read_bytes())["fact_kind"], "file\uFEFFcreated")

    def test_identifier_component_rules_reject_whitespace_slash_backslash_and_tenant_colon(self):
        cases = [
            dict(FIXTURE, event_id="event/one"),
            dict(FIXTURE, event_id="event\\one"),
            dict(FIXTURE, event_id="event one"),
            dict(FIXTURE, source_system="source\nsystem"),
            dict(FIXTURE, operation_id="operation/one"),
            dict(FIXTURE, tenant_id="tenant:one"),
            dict(FIXTURE, tenant_id="tenant/one"),
            dict(FIXTURE, tenant_id="tenant one"),
            dict(FIXTURE, correlation_id="correlation\\one"),
            dict(FIXTURE, schema_id="schema/one"),
        ]
        for number, value in enumerate(cases):
            with self.subTest(number=number):
                path = self.write_json(value, name=f"id-{number}.json")
                self.assert_failure(path, reason="invalid_input")
        # Event type is a generic string; schema/correlation use identifier charset.
        allowed = self.write_json(dict(FIXTURE, event_type="fixture.external:security",
                                       schema_id="fixture.external.security"), name="non-key.json")
        tool.execute(allowed, self.output("non-key-out.json"))


    def test_bom_invalid_utf8_and_document_shape_rules(self):
        raw = json.dumps(FIXTURE, separators=(",", ":")).encode()
        single = self.write_raw(tool.BOM + raw, name="bom.json")
        tool.execute(single, self.output("bom-out.json"))
        self.assertEqual(json.loads(self.output("bom-out.json").read_bytes())["tenant_id"], "platform-local")
        for number, bad in enumerate((tool.BOM + tool.BOM + raw, b" " + tool.BOM + raw,
                                      b'{"tenant_id":"\xff"}', b"[]", b"null", b"{}")):
            with self.subTest(number=number):
                path = self.write_raw(bad, name=f"shape-{number}.json")
                self.assert_failure(path, reason="invalid_input")


class SafeInput(ToolCase):
    def test_flags_and_platform_are_checked_before_any_open(self):
        path = self.write_json(FIXTURE)
        out = self.output()
        for patch in ("flag", "platform"):
            with self.subTest(patch=patch), \
                    mock.patch.object(tool.os, "open") as opened:
                if patch == "flag":
                    with mock.patch.object(tool.os, "O_NOFOLLOW", 0):
                        code, value, _ = self.run_main(["--input", str(path), "--output", str(out)])
                else:
                    with mock.patch.object(tool.sys, "platform", "darwin"):
                        code, value, _ = self.run_main(["--input", str(path), "--output", str(out)])
                self.assertEqual((code, value["status"], value["reason"]),
                                 (2, "Missing", "unsupported_runtime"))
                opened.assert_not_called()
                self.assertFalse(out.exists())

    def test_symlink_fifo_directory_hardlink_mode_and_uid_leaf_are_rejected(self):
        target = self.write_json(FIXTURE, name="target.json")
        for kind in ("symlink", "fifo", "directory", "hardlink", "mode", "uid"):
            with self.subTest(kind=kind):
                directory = self.private_dir("leaf-" + kind)
                path = directory / "input.json"
                if kind == "symlink":
                    path.symlink_to(target)
                elif kind == "fifo":
                    os.mkfifo(path, 0o600)
                elif kind == "directory":
                    path.mkdir(0o700)
                elif kind == "hardlink":
                    os.link(target, path)
                elif kind == "mode":
                    path.write_text(json.dumps(FIXTURE), encoding="utf-8")
                    path.chmod(0o644)
                else:
                    path.write_text(json.dumps(FIXTURE), encoding="utf-8")
                    path.chmod(0o600)
                    with mock.patch.object(tool.os, "geteuid", return_value=os.geteuid() + 1):
                        self.assert_failure(path, reason="unsafe_input")
                    continue
                self.assert_failure(path, reason="unsafe_input")

    def test_symlinked_ancestor_is_rejected_without_touching_its_target(self):
        real = self.private_dir("real-parent")
        target = self.write_json(FIXTURE, name="target.json", directory=real)
        link = self.root / "linked-parent"
        link.symlink_to(real, target_is_directory=True)
        path = link / "target.json"
        self.assert_failure(path, reason="unsafe_input")
        self.assertEqual(json.loads(target.read_text(encoding="utf-8")), FIXTURE)

    def test_input_permissions_and_contents_are_never_changed(self):
        path = self.write_json(FIXTURE)
        before = path.read_bytes()
        before_mode = stat.S_IMODE(path.stat().st_mode)
        before_names = sorted(os.listdir(self.input_dir))
        tool.execute(path, self.output())
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), before_mode)
        self.assertEqual(sorted(os.listdir(self.input_dir)), before_names)

    def test_bounded_read_accepts_65536_and_rejects_larger(self):
        raw = json.dumps(FIXTURE, separators=(",", ":")).encode()
        exact = self.write_raw(raw + b" " * (65536 - len(raw)), name="exact.json")
        tool.execute(exact, self.output("exact-out.json"))
        larger = self.write_raw(raw + b" " * (65537 - len(raw)), name="larger.json")
        self.assert_failure(larger, reason="file_too_large")

    def test_actual_read_is_bounded_even_if_more_bytes_arrive(self):
        path = self.write_json(FIXTURE)
        with mock.patch.object(tool.os, "read", return_value=b"x" * (tool.MAX_BYTES + 1)):
            self.assert_failure(path, reason="file_too_large")

    def test_growth_or_leaf_swap_during_read_is_detected(self):
        path = self.write_json(FIXTURE)
        original = tool.os.read
        append_fd = os.open(path, os.O_WRONLY | os.O_APPEND)
        self.addCleanup(os.close, append_fd)
        changed = {"done": False}

        def growing(fd, size):
            data = original(fd, size)
            if data and not changed["done"]:
                os.write(append_fd, b" ")
                changed["done"] = True
            return data

        with mock.patch.object(tool.os, "read", side_effect=growing):
            self.assert_failure(path, reason="file_drift")

        path2 = self.write_json(FIXTURE, name="swap.json")
        replacement = self.write_json(dict(FIXTURE, tenant_id="other-tenant"), name="replacement.json")
        swapped = {"done": False}

        def swap(fd, size):
            data = original(fd, size)
            if data and not swapped["done"]:
                path2.unlink()
                path2.symlink_to(replacement)
                swapped["done"] = True
            return data

        with mock.patch.object(tool.os, "read", side_effect=swap):
            self.assert_failure(path2, reason="file_drift")


class SafeOutput(ToolCase):
    def test_existing_regular_or_symlink_output_is_never_replaced(self):
        path = self.write_json(FIXTURE)
        existing = self.output("existing.json")
        existing.write_bytes(b"known-existing")
        existing.chmod(0o600)
        with self.assertRaises(tool.Failure) as caught:
            tool.execute(path, existing)
        self.assertEqual(caught.exception.reason, "output_exists")
        self.assertEqual(existing.read_bytes(), b"known-existing")
        self.assertEqual(stat.S_IMODE(existing.stat().st_mode), 0o600)
        target = self.root / "symlink-target"
        target.write_bytes(b"target")
        target.chmod(0o600)
        link = self.output("link.json")
        link.symlink_to(target)
        with self.assertRaises(tool.Failure) as caught:
            tool.execute(path, link)
        self.assertEqual(caught.exception.reason, "output_exists")
        self.assertEqual(target.read_bytes(), b"target")

    def test_output_requires_an_existing_private_directory_and_never_creates_one(self):
        path = self.write_json(FIXTURE)
        public = self.private_dir("public")
        public.chmod(0o755)
        with self.assertRaises(tool.Failure) as caught:
            tool.execute(path, public / "out.json")
        self.assertEqual(caught.exception.reason, "unsafe_output")
        self.assertFalse((public / "out.json").exists())
        missing = self.root / "missing-parent" / "out.json"
        with self.assertRaises(tool.Failure):
            tool.execute(path, missing)
        self.assertFalse(missing.parent.exists())

    def test_write_sync_and_close_failures_are_failed_not_passed(self):
        path = self.write_json(FIXTURE)
        for name, patch in (
            ("write", mock.patch.object(tool.os, "write", side_effect=OSError(CANARY))),
            ("sync", mock.patch.object(tool.os, "fsync", side_effect=OSError(CANARY))),
            ("close", mock.patch.object(tool.os, "close", side_effect=OSError(CANARY))),
        ):
            with self.subTest(name=name):
                out = self.output(f"{name}.json")
                with patch:
                    code, value, stdout = self.run_main(["--input", str(path), "--output", str(out)])
                self.assertEqual((code, value["status"]), (1, "Failed"))
                self.assertNotIn(CANARY, stdout)
                self.assertFalse(self.output("passed.json").exists())

    def test_parent_environment_is_unchanged_and_no_secret_reaches_stdout(self):
        path = self.write_json(FIXTURE)
        out = self.output()
        env = {
            "PLATFORM_ENV_FILE": CANARY,
            "AUDIT_FACT_PROBE_BEARER": CANARY,
            "AUDIT_WEB_PASSWORD": CANARY,
            "HTTP_PROXY": CANARY,
            "NODE_OPTIONS": CANARY,
        }
        code, value, stdout = self.run_main(["--input", str(path), "--output", str(out)], env)
        self.assertEqual((code, value["status"], value["reason"]), (0, "Passed", "written"))
        self.assertNotIn(CANARY, stdout)
        self.assertNotIn(str(path), stdout)
        self.assertNotIn(str(out), stdout)
        self.assertNotIn("tenant_id", stdout)
        self.assertIsNone(__import__("re").search(r"[0-9a-f]{64}", stdout))

    def test_unknown_arguments_are_missing_and_do_not_open_or_reflect(self):
        path = self.write_json(FIXTURE)
        out = self.output()
        for argv in ([], ["--input", str(path)], ["--output", str(out)],
                     ["--input", str(path), "--output", str(out), "--password", CANARY],
                     ["--input", str(path), "--input", str(path), "--output", str(out)]):
            with self.subTest(argv=argv), mock.patch.object(tool.os, "open") as opened:
                code, value, stdout = self.run_main(argv)
                self.assertEqual((code, value["status"], value["reason"]),
                                 (2, "Missing", "invalid_arguments"))
                self.assertNotIn(CANARY, stdout)
                opened.assert_not_called()
        self.assertFalse(out.exists())

    def test_valid_run_does_not_connect_to_a_random_loopback_listener(self):
        path = self.write_json(FIXTURE)
        out = self.output()
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.addCleanup(listener.close)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(0.05)
        code, value, _ = self.run_main(["--input", str(path), "--output", str(out)])
        self.assertEqual((code, value["status"]), (0, "Passed"))
        with self.assertRaises(socket.timeout):
            listener.accept()


class PublicFixture(ToolCase):
    def test_public_fixture_exact_object_generates_only_the_expected_envelope(self):
        path = Path(__file__).absolute().parents[1] / "fixtures" / "fact-expectation-v1.input.json"
        raw = path.read_bytes()
        self.assertEqual(json.loads(raw), FIXTURE)
        source = self.write_raw(raw, name="public-fixture.json")
        out = self.output("fact-expectation.json")
        tool.execute(source, out)
        value = json.loads(out.read_bytes())
        self.assertEqual(value, dict(FIXTURE, format=tool.FORMAT))
        self.assertEqual(stat.S_IMODE(out.stat().st_mode), 0o600)
        self.assertEqual(set(value), set(FIXTURE) | {"format"})
        for key, expected in FIXTURE.items():
            self.assertEqual(value[key], expected)


class ControllerFormatAndPublication(ToolCase):
    def test_manifest_tenant_is_not_subject_to_archive_write_cap(self):
        value = dict(FIXTURE, tenant_id="t" * 86)
        self.assertEqual(tool._parse(json.dumps(value).encode()), value)

    def test_schema_and_correlation_are_identifier_components(self):
        for key in ("schema_id", "correlation_id"):
            for value in ("part/part", "part\\part", "part part"):
                with self.subTest(key=key, value=value), self.assertRaises(tool.Failure):
                    tool._parse(json.dumps(dict(FIXTURE, **{key: value})).encode())

    def test_parser_owns_its_raw_byte_limit(self):
        raw = json.dumps(FIXTURE).encode()
        with self.assertRaises(tool.Failure):
            tool._parse(raw + b" " * (tool.MAX_BYTES + 1 - len(raw)))

    def test_replaced_output_leaf_is_not_reported_written(self):
        destination = self.output()
        replacement = self.write_raw(b"replacement", directory=self.output_dir, name="replacement")
        original = tool.os.fsync
        changed = False
        def sync_then_replace(fd):
            nonlocal changed
            original(fd)
            if not changed and stat.S_ISREG(os.fstat(fd).st_mode):
                changed = True
                os.replace(replacement, destination)
        with mock.patch.object(tool.os, "fsync", side_effect=sync_then_replace):
            with self.assertRaises(tool.Failure):
                tool._write_output(destination, b"owned output\n")
        self.assertEqual(destination.read_bytes(), b"replacement")


if __name__ == "__main__":
    unittest.main()
