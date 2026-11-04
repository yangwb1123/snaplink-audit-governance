#!/usr/bin/env python3
"""PLATFORM_ENV_FILE integration tests for the read-only fact probe."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, quote, urlsplit

import platform_fact_probe as probe

TOOL = Path(__file__).with_name("platform_fact_probe.py")
TOKEN_ENV = "AUDIT_FACT_PROBE_BEARER"
ENV_FILE_ENV = "PLATFORM_ENV_FILE"

TENANT = "tenant-probe"
EVENT_ID = "evt-probe-config"
SOURCE = "aero.vault.security"
SCHEMA = "aero.vault.security"
STREAM = "stream-probe"
SEQUENCE = 4
HASH = "c" * 64

FILE_TOKEN = "file-probe-token-never-print"
AMBIENT_TOKEN = "ambient-probe-token-never-print"
CANARY = "probe-config-canary-never-print"


class Fixture:
    def __init__(self) -> None:
        self.requests: list[dict] = []
        self.event = {
            "event_id": EVENT_ID,
            "tenant_id": TENANT,
            "source_system": SOURCE,
            "event_type": SOURCE,
            "schema_id": SCHEMA,
            "schema_version": 1,
            "stream_id": STREAM,
            "sequence": SEQUENCE,
            "hash": HASH,
        }
        self.receipt = {
            "event_id": EVENT_ID,
            "tenant_id": TENANT,
            "status": "ledgered",
            "ledgered_at": "2026-10-23T03:12:01Z",
            "stream_id": STREAM,
            "sequence": SEQUENCE,
            "hash": HASH,
        }

    def event_path(self) -> str:
        return "/api/v1/events/" + quote(EVENT_ID, safe="")

    def receipt_path(self) -> str:
        return self.event_path() + "/receipt"

    def serve(self, handler: BaseHTTPRequestHandler, method: str) -> None:
        split = urlsplit(handler.path)
        self.requests.append(
            {
                "method": method,
                "path": split.path,
                "query": parse_qs(split.query, keep_blank_values=True),
                "authorization": handler.headers.get("Authorization", ""),
            }
        )
        if method != "GET":
            self.reply(handler, 405, {})
        elif split.path == self.event_path():
            self.reply(handler, 200, self.event)
        elif split.path == self.receipt_path():
            self.reply(handler, 200, self.receipt)
        else:
            self.reply(handler, 404, {})

    def reply(self, handler: BaseHTTPRequestHandler, status: int, payload: dict) -> None:
        raw = json.dumps(payload, separators=(",", ":")).encode()
        try:
            handler.send_response(status)
            handler.send_header("Cache-Control", "no-store")
            handler.send_header("Content-Type", "application/json")
            handler.send_header("Content-Length", str(len(raw)))
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(raw)
            handler.close_connection = True
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self) -> None:  # noqa: N802
        self.server.fixture.serve(self, "GET")

    def do_POST(self) -> None:  # noqa: N802
        self.server.fixture.serve(self, "POST")

    def log_message(self, _format: str, *args) -> None:
        pass


class ProbeConfigTest(unittest.TestCase):
    def setUp(self) -> None:
        self.fixture = Fixture()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.server.fixture = self.fixture
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.server.server_port}"
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.counter = 0

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def write(self, content: bytes | str, name: str | None = None, mode: int = 0o600) -> Path:
        if name is None:
            self.counter += 1
            name = f"probe-{self.counter}.env"
        path = self.root / name
        if isinstance(content, str):
            content = content.encode("utf-8")
        path.write_bytes(content)
        os.chmod(path, mode)
        return path

    def args(self, **overrides) -> list[str]:
        values = {
            "audit_url": self.base_url,
            "tenant": TENANT,
            "event_id": EVENT_ID,
            "source_system": SOURCE,
            "event_type": SOURCE,
            "schema_id": SCHEMA,
            "schema_version": "1",
        }
        values.update(overrides)
        result: list[str] = []
        for key, flag in (
            ("audit_url", "--audit-url"),
            ("tenant", "--tenant"),
            ("event_id", "--event-id"),
            ("source_system", "--source-system"),
            ("event_type", "--event-type"),
            ("schema_id", "--schema-id"),
            ("schema_version", "--schema-version"),
        ):
            if values[key] is not None:
                result.extend((flag, values[key]))
        return result

    def env(self, *, file_path: str | None, token: str | None = None) -> dict[str, str]:
        env = {
            key: value
            for key, value in os.environ.items()
            if key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
            and key not in {TOKEN_ENV, ENV_FILE_ENV, "PYTHONPATH"}
        }
        if file_path is not None:
            env[ENV_FILE_ENV] = file_path
        if token is not None:
            env[TOKEN_ENV] = token
        return env

    def run_probe(
        self, args: list[str] | None = None, *, file_path: str | None = None,
        token: str | None = None,
    ) -> tuple[subprocess.CompletedProcess, dict]:
        proc = subprocess.run(
            [sys.executable, "-B", str(TOOL), *(self.args() if args is None else args)],
            cwd=str(TOOL.parents[2]),
            env=self.env(file_path=file_path, token=token),
            text=True,
            capture_output=True,
            timeout=20,
            check=False,
        )
        self.assertNotIn("Traceback", proc.stderr)
        self.assertNotIn(CANARY, proc.stdout + proc.stderr)
        self.assertNotIn(FILE_TOKEN, proc.stdout + proc.stderr)
        self.assertNotIn(AMBIENT_TOKEN, proc.stdout + proc.stderr)
        try:
            result = json.loads(proc.stdout)
        except json.JSONDecodeError:
            self.fail("probe stdout was not one JSON object")
        return proc, result

    def assert_not_executed(self, proc, result, reason: str) -> None:
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(result.get("status"), "not_executed")
        self.assertEqual(result.get("reason"), reason)
        self.assertEqual(self.fixture.requests, [])

    def test_private_file_is_authoritative_and_ambient_token_is_ignored(self) -> None:
        path = self.write(f"{TOKEN_ENV}='{FILE_TOKEN}'\nOTHER={CANARY}\n")
        proc, result = self.run_probe(
            file_path=str(path), token=AMBIENT_TOKEN
        )
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(result.get("status"), "ok")
        self.assertEqual(len(self.fixture.requests), 2)
        for request in self.fixture.requests:
            self.assertEqual(request["method"], "GET")
            self.assertEqual(request["query"], {"tenant_id": [TENANT]})
            self.assertEqual(request["authorization"], "Bearer " + FILE_TOKEN)

    def test_direct_environment_token_still_works_when_path_is_unset(self) -> None:
        proc, result = self.run_probe(file_path=None, token=FILE_TOKEN)
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(result.get("status"), "ok")
        self.assertEqual(len(self.fixture.requests), 2)
        self.assertTrue(
            all(
                request["authorization"] == "Bearer " + FILE_TOKEN
                for request in self.fixture.requests
            )
        )

    def test_file_errors_never_fall_back_to_ambient_and_never_connect(self) -> None:
        unsafe_mode = self.write(f"{TOKEN_ENV}={FILE_TOKEN}\n", mode=0o644)
        symlink_target = self.write(f"{TOKEN_ENV}={FILE_TOKEN}\n")
        symlink = self.root / "symlink.env"
        symlink.symlink_to(symlink_target)
        directory = self.root / "directory.env"
        directory.mkdir()
        fifo = self.root / "fifo.env"
        os.mkfifo(fifo, 0o600)
        hardlink = self.root / "hardlink.env"
        os.link(symlink_target, hardlink)
        cases = (
            (self.write("OTHER=value\n"), "missing_credentials", "missing key"),
            (self.write(f"{TOKEN_ENV}='{FILE_TOKEN}'\n{TOKEN_ENV}='{FILE_TOKEN}'\n"), "invalid_env_file", "duplicate"),
            (self.write(f"{TOKEN_ENV}=$HOME\n"), "invalid_env_file", "expansion"),
            (self.write(f"{TOKEN_ENV}=a\x01b\n"), "invalid_env_file", "control"),
            (self.write(b"AUDIT_FACT_PROBE_BEARER=ok\n\xff\n"), "invalid_env_file", "invalid utf8"),
            (self.write(f"{TOKEN_ENV}=\n"), "invalid_env_file", "empty"),
            (self.write(f"{TOKEN_ENV}=" + "x" * 4097 + "\n"), "invalid_env_file", "secret size"),
            (self.write(b"#" * (1024 * 1024 + 1)), "env_file_too_large", "file size"),
            (unsafe_mode, "unsafe_env_file", "group/other permissions"),
            (symlink, "unsafe_env_file", "symlink"),
            (directory, "unsafe_env_file", "directory"),
            (fifo, "unsafe_env_file", "fifo"),
            (hardlink, "unsafe_env_file", "hard link"),
        )
        for path, reason, label in cases:
            with self.subTest(label=label):
                self.fixture.requests = []
                proc, result = self.run_probe(
                    file_path=str(path), token=AMBIENT_TOKEN
                )
                self.assert_not_executed(proc, result, reason)
                self.assertNotIn(str(path), proc.stdout + proc.stderr)

        self.fixture.requests = []
        proc, result = self.run_probe(file_path="", token=AMBIENT_TOKEN)
        self.assert_not_executed(proc, result, "missing_env_file")

        missing = self.root / "absent.env"
        self.fixture.requests = []
        proc, result = self.run_probe(file_path=str(missing), token=AMBIENT_TOKEN)
        self.assert_not_executed(proc, result, "unreadable_env_file")

    def test_input_validation_happens_before_opening_the_private_file(self) -> None:
        missing = self.root / "absent.env"
        invalid_urls = (
            "http://user:" + CANARY + "@127.0.0.1:1",
            self.base_url + "/?tenant_id=other",
            self.base_url + "/#fragment",
            "ftp://127.0.0.1:1",
            "http://192.0.2.1:1",
        )
        for url in invalid_urls:
            with self.subTest(url=url.split("@")[-1]):
                self.fixture.requests = []
                proc, result = self.run_probe(
                    self.args(audit_url=url), file_path=str(missing), token=AMBIENT_TOKEN
                )
                self.assert_not_executed(proc, result, "invalid_audit_url")

        self.fixture.requests = []
        proc, result = self.run_probe(
            self.args(schema_version=None), file_path=str(missing), token=AMBIENT_TOKEN
        )
        self.assert_not_executed(proc, result, "missing_input")

    def test_only_the_probe_key_is_selected_from_the_file(self) -> None:
        path = self.write(
            "SNAPLINK_CLIENT_SECRET_PLATFORM_AUDIT_BOOTSTRAP=" + CANARY + "\n"
            f"export {TOKEN_ENV}=\"{FILE_TOKEN}\"\n"
        )
        proc, result = self.run_probe(file_path=str(path), token=AMBIENT_TOKEN)
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(result.get("status"), "ok")
        self.assertEqual(len(self.fixture.requests), 2)
        self.assertTrue(
            all(
                request["authorization"] == "Bearer " + FILE_TOKEN
                for request in self.fixture.requests
            )
        )

    def test_probe_does_not_mutate_environment(self) -> None:
        path = self.write(f"{TOKEN_ENV}={FILE_TOKEN}\n")
        env = self.env(file_path=str(path), token=AMBIENT_TOKEN)
        with mock.patch.dict(os.environ, env, clear=True):
            before = dict(os.environ)
            output = io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
                code = probe.main(self.args())
            self.assertEqual(code, 0)
            self.assertEqual(dict(os.environ), before)
        self.assertNotIn(FILE_TOKEN, output.getvalue())
        self.assertNotIn(AMBIENT_TOKEN, output.getvalue())


if __name__ == "__main__":
    unittest.main()
