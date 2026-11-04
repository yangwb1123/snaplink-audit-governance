#!/usr/bin/env python3
"""Fixture regressions for the opt-in platform protocol integration tool."""

from __future__ import annotations

import base64
import contextlib
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, quote, urlsplit

import platform_audit_integration as integration

TOOL = Path(__file__).with_name("platform_audit_integration.py")
AUTH = "AUDIT_PLATFORM_INTEGRATION_AUTHORIZED"
ENV_FILE = "PLATFORM_ENV_FILE"

TENANT = "platform-local"
BOOTSTRAP = "platform-audit-bootstrap"
CLIENTS = ("aero-id-audit", "aero-im-audit", "aero-vault-audit")
CLIENT_SECRETS = {
    "aero-id-audit": "aero.id.audit-fact",
    "aero-im-audit": "aero.im.security",
    "aero-vault-audit": "aero.vault.security",
}
SOURCE_IDS = {
    "aero-id-audit": "aero-id.source",
    "aero-im-audit": "aero-im.source",
    "aero-vault-audit": "aero-vault.source",
}
SCHEMAS = {value[1] for value in integration.CLIENTS.values()}
HASH = "d" * 64

FILE_SECRETS = {
    "PLATFORM_BOOTSTRAP_CLIENT_SECRET": "file-bootstrap-secret-never-print",
    "AERO_ID_AUDIT_SECRET": "file-id-secret-never-print",
    "AERO_IM_AUDIT_SECRET": "file-im-secret-never-print",
    "AERO_VAULT_AUDIT_SECRET": "file-vault-secret-never-print",
}
AMBIENT_SECRETS = {
    "PLATFORM_BOOTSTRAP_CLIENT_SECRET": "ambient-bootstrap-secret-never-print",
    "AERO_ID_AUDIT_SECRET": "ambient-id-secret-never-print",
    "AERO_IM_AUDIT_SECRET": "ambient-im-secret-never-print",
    "AERO_VAULT_AUDIT_SECRET": "ambient-vault-secret-never-print",
}
TOKENS = {
    BOOTSTRAP: "token-bootstrap-never-print",
    "aero-id-audit": "token-id-never-print",
    "aero-im-audit": "token-im-never-print",
    "aero-vault-audit": "token-vault-never-print",
}
RESPONSE_CANARY = "remote-response-body-canary-never-print"
REMOTE_CODE = "remote-error-code-never-print"
SECRETS = tuple(FILE_SECRETS.values()) + tuple(AMBIENT_SECRETS.values()) + tuple(TOKENS.values())
ALIAS_SECRET = {
    BOOTSTRAP: "PLATFORM_BOOTSTRAP_CLIENT_SECRET",
    "aero-id-audit": "AERO_ID_AUDIT_SECRET",
    "aero-im-audit": "AERO_IM_AUDIT_SECRET",
    "aero-vault-audit": "AERO_VAULT_AUDIT_SECRET",
}


def client_secret_map(values: dict[str, str]) -> dict[str, str]:
    return {client: values[alias] for client, alias in ALIAS_SECRET.items()}


def json_bytes(value) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode()


class Fixture:
    def __init__(self) -> None:
        self.tenant = TENANT
        self.secrets = client_secret_map(AMBIENT_SECRETS)
        self.tokens = dict(TOKENS)
        self.token_overrides: dict[str, dict] = {}
        self.fail: dict[str, dict] = {}
        self.event_post_failures: dict[int, dict] = {}
        self.compat_no_store = True
        self.requests: list[dict] = []
        self.events: dict[str, dict] = {}
        self.post_count = 0

    def token_for(self, client_id: str) -> str:
        return self.tokens[client_id]

    def client_for_token(self, token: str) -> str:
        for client_id, value in self.tokens.items():
            if value == token:
                return client_id
        return ""

    def record(self, method: str, split, headers, body: bytes = b"", extra=None) -> dict:
        item = {
            "seq": len(self.requests) + 1,
            "method": method,
            "path": split.path,
            "query": parse_qs(split.query, keep_blank_values=True),
            "authorization": headers.get("Authorization", ""),
        }
        if extra:
            item.update(extra)
        if body:
            item["body_raw"] = body
        self.requests.append(item)
        return item

    def event_posts(self) -> list[dict]:
        return [
            item
            for item in self.requests
            if item["method"] == "POST" and item["path"] == "/api/v1/events"
        ]

    def token_requests(self) -> list[dict]:
        return [item for item in self.requests if item["path"] == "/token"]

    def serve(self, handler: BaseHTTPRequestHandler, method: str) -> None:
        split = urlsplit(handler.path)
        length = int(handler.headers.get("Content-Length") or 0)
        body = handler.rfile.read(length) if length else b""
        if method == "POST" and split.path == "/token":
            self.serve_token(handler, split, body)
            return
        self.serve_api(handler, method, split, body)

    def serve_token(self, handler: BaseHTTPRequestHandler, split, body: bytes) -> None:
        value = parse_qs(body.decode("utf-8", "replace"))
        client_id = ""
        secret = ""
        authorization = handler.headers.get("Authorization", "")
        if authorization.startswith("Basic "):
            try:
                decoded = base64.b64decode(authorization[6:]).decode("utf-8")
                client_id, secret = decoded.split(":", 1)
            except (ValueError, UnicodeError):
                client_id, secret = "", ""
        self.record(
            "POST",
            split,
            handler.headers,
            body,
            {
                "client_id": client_id,
                "secret": secret,
                "scope": (value.get("scope") or [""])[0],
            },
        )
        override = self.token_overrides.get(client_id)
        if override is not None:
            status = override.get("status", 200)
            raw = override.get("raw")
            if raw is None:
                raw = json_bytes(override.get("body", {}))
            self.reply(handler, status, raw, override.get("headers"))
            return
        if self.secrets.get(client_id) != secret:
            self.reply(handler, 401, json_bytes({"error": "invalid_client"}))
            return
        requested = (value.get("scope") or [""])[0]
        self.reply(
            handler,
            200,
            json_bytes(
                {
                    "access_token": self.token_for(client_id),
                    "token_type": "Bearer",
                    "scope": requested + " extra:test",
                }
            ),
        )

    def serve_api(self, handler: BaseHTTPRequestHandler, method: str, split, body: bytes) -> None:
        authorization = handler.headers.get("Authorization", "")
        token = authorization[7:] if authorization.startswith("Bearer ") else ""
        client_id = self.client_for_token(token)
        extra = {"client_id": client_id}
        if method == "POST" and split.path == "/api/v1/events":
            try:
                extra["body"] = json.loads(body.decode("utf-8"))
            except (UnicodeError, ValueError):
                extra["body"] = None
        self.record(method, split, handler.headers, body, extra)

        key = f"{method} {split.path}"
        failure = self.fail.get(key) or self.fail.get(split.path)
        if failure is not None:
            self.reply(
                handler,
                failure.get("status", 500),
                failure.get("raw", json_bytes(failure.get("body", {}))),
                failure.get("headers"),
            )
            return
        if not client_id:
            self.reply(handler, 401, json_bytes({"code": "unauthorized"}))
            return

        if method == "GET":
            self.get(handler, split)
        elif method == "POST" and split.path == "/api/v1/events":
            self.ingest(handler, body, client_id)
        else:
            self.reply(handler, 404, json_bytes({"code": "not_found"}))

    def get(self, handler: BaseHTTPRequestHandler, split) -> None:
        query = parse_qs(split.query, keep_blank_values=True)
        if split.path == "/api/v1/tenants":
            self.reply(handler, 200, json_bytes({"items": [{"id": self.tenant}]}))
            return
        if split.path == "/api/v1/sources":
            self.reply(
                handler,
                200,
                json_bytes(
                    {
                        "items": [
                            {
                                "id": SOURCE_IDS[client],
                                "allowed_client_ids": [client],
                            }
                            for client in CLIENTS
                        ]
                    }
                ),
            )
            return
        if split.path == "/api/v1/schemas":
            self.reply(
                handler,
                200,
                json_bytes({"items": [{"schema_id": schema} for schema in sorted(SCHEMAS)]}),
            )
            return
        if split.path == "/api/v1/events":
            self.reply(
                handler,
                200,
                json_bytes(
                    {"items": [{"event_id": event_id} for event_id in self.events]}
                ),
            )
            return
        if split.path == "/api/v1/compat/snaplink/audit/events":
            filtered = [
                {
                    "event_id": event_id,
                    "source_system": event["source_system"],
                }
                for event_id, event in self.events.items()
                if not query.get("client_id")
                or event["source_system"] == query["client_id"][0]
            ]
            headers = {"Cache-Control": "no-store"} if self.compat_no_store else {}
            self.reply(
                handler,
                200,
                json_bytes({"events": filtered, "count": len(filtered)}),
                headers,
            )
            return
        prefix = "/api/v1/events/"
        if split.path.startswith(prefix) and split.path.endswith("/receipt"):
            event_id = split.path[len(prefix) : -len("/receipt")]
            event = self.events.get(event_id)
            if event is None:
                self.reply(handler, 404, json_bytes({"code": "not_found"}))
                return
            self.reply(
                handler,
                200,
                json_bytes(
                    {
                        "event_id": event_id,
                        "tenant_id": self.tenant,
                        "status": "ledgered",
                        "ledgered_at": "2026-10-23T03:12:01Z",
                        "stream_id": HASH,
                        "sequence": event["sequence"],
                        "hash": HASH,
                    }
                ),
            )
            return
        self.reply(handler, 404, json_bytes({"code": "not_found"}))

    def ingest(self, handler: BaseHTTPRequestHandler, body: bytes, client_id: str) -> None:
        self.post_count += 1
        failure = self.event_post_failures.get(self.post_count)
        if failure is not None:
            self.reply(
                handler,
                failure.get("status", 500),
                failure.get("raw", json_bytes(failure.get("body", {}))),
                failure.get("headers"),
            )
            return
        try:
            event = json.loads(body.decode("utf-8"))
        except (UnicodeError, ValueError):
            self.reply(handler, 400, json_bytes({"code": "invalid_request"}))
            return
        event_id = event.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            self.reply(handler, 400, json_bytes({"code": "invalid_request"}))
            return
        if event_id in self.events:
            if self.events[event_id]["body"] == event:
                self.reply(
                    handler,
                    200,
                    json_bytes(
                        {"receipt": {"status": "ledgered", "duplicate": True}}
                    ),
                )
            else:
                self.reply(handler, 409, json_bytes({"code": "conflict"}))
            return
        if event.get("tenant_id") not in (None, self.tenant):
            self.reply(handler, 422, json_bytes({"code": "tenant_mismatch"}))
            return
        if event.get("source_system") != SOURCE_IDS.get(client_id):
            self.reply(handler, 403, json_bytes({"code": "forbidden"}))
            return
        payload = event.get("payload")
        if isinstance(payload, dict) and "not_allowed" in payload:
            self.reply(handler, 422, json_bytes({"code": "invalid_request"}))
            return
        self.events[event_id] = {
            "body": event,
            "source_system": event.get("source_system"),
            "sequence": len(self.events) + 1,
        }
        self.reply(
            handler,
            200,
            json_bytes(
                {
                    "receipt": {
                        "status": "ledgered",
                        "duplicate": False,
                        "hash": HASH,
                    }
                }
            ),
        )

    def reply(self, handler: BaseHTTPRequestHandler, status: int, raw: bytes, headers=None) -> None:
        try:
            handler.send_response(status)
            for name, value in (headers or {}).items():
                handler.send_header(name, value)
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


class PlatformIntegrationTest(unittest.TestCase):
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
        self.report = self.root / "report.json"
        self.counter = 0

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def write(self, content: bytes | str, name: str | None = None, mode: int = 0o600) -> Path:
        if name is None:
            self.counter += 1
            name = f"platform-{self.counter}.env"
        path = self.root / name
        if isinstance(content, str):
            content = content.encode("utf-8")
        path.write_bytes(content)
        os.chmod(path, mode)
        return path

    def canonical_file(self, secrets: dict[str, str], extra: str = "") -> Path:
        lines = [
            f"{canonical}={secrets[alias]}"
            for canonical, alias in integration.FILE_KEYS.items()
        ]
        return self.write("\n".join(lines) + "\n" + extra)

    def environment(
        self,
        *,
        use_file: bool = False,
        file_path: str | None = None,
        secrets: dict[str, str] | None = None,
        extra: dict | None = None,
    ) -> dict[str, str]:
        env = {
            key: value
            for key, value in os.environ.items()
            if key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
            and key
            not in {
                AUTH,
                ENV_FILE,
                "PYTHONPATH",
                "AUDIT_REPORT",
                "PLATFORM_BOOTSTRAP_CLIENT_ID",
                *integration.FILE_KEYS,
                *FILE_SECRETS,
            }
        }
        env.update(
            {
                AUTH: "true",
                "AUDIT_API_URL": self.base_url,
                "SNAPLINK_TOKEN_URL": self.base_url + "/token",
                "AUDIT_TENANT": TENANT,
            }
        )
        if use_file:
            env[ENV_FILE] = "" if file_path is None else file_path
        else:
            env.update(AMBIENT_SECRETS if secrets is None else secrets)
        if extra:
            env.update(extra)
        return env

    def run_tool(self, env: dict, args: list[str] | None = None):
        proc = subprocess.run(
            [sys.executable, "-B", str(TOOL), *(args or [])],
            cwd=str(TOOL.parents[2]),
            env=env,
            text=True,
            capture_output=True,
            timeout=45,
            check=False,
        )
        self.assertNotIn("Traceback", proc.stderr)
        self.assert_no_secret(proc.stdout + proc.stderr)
        lines = [line for line in proc.stdout.splitlines() if line.strip()]
        self.assertTrue(lines, "tool produced no stdout")
        try:
            result = json.loads(lines[-1])
        except json.JSONDecodeError:
            self.fail("tool final stdout line was not JSON")
        self.assertIsInstance(result, dict)
        return proc, result

    def assert_no_secret(self, text: str) -> None:
        for secret in SECRETS:
            self.assertNotIn(secret, text, "tool output or report leaked a test secret")

    def assert_report_clean(self, path: Path) -> dict:
        self.assertTrue(path.is_file())
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        text = path.read_text(encoding="utf-8")
        self.assert_no_secret(text)
        value = json.loads(text)
        self.assertNotIn("tenant", value)
        self.assertNotIn("sources", value)
        self.assertNotIn("detail", value)
        return value

    def test_authorization_gate_precedes_file_http_and_old_env_mode(self) -> None:
        path = self.canonical_file(FILE_SECRETS, extra=f"# {RESPONSE_CANARY}\n")
        variants = (None, "", "TRUE", "1", " true", "True")
        for value in variants:
            with self.subTest(mode="file", value=value):
                env = self.environment(use_file=True, file_path=str(path))
                if value is None:
                    env.pop(AUTH, None)
                else:
                    env[AUTH] = value
                proc, result = self.run_tool(env, ["--report", str(self.report)])
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(result.get("status"), "not_executed")
                self.assertEqual(result.get("reason"), "not_authorized")
                self.assertEqual(self.fixture.requests, [])
                self.assertFalse(self.report.exists())

            with self.subTest(mode="direct-env", value=value):
                env = self.environment(secrets=AMBIENT_SECRETS)
                if value is None:
                    env.pop(AUTH, None)
                else:
                    env[AUTH] = value
                proc, result = self.run_tool(env, ["--report", str(self.report)])
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(result.get("reason"), "not_authorized")
                self.assertEqual(self.fixture.requests, [])
                self.assertFalse(self.report.exists())

        # In-process proof that neither os.open nor an HTTP opener is reached.
        env = self.environment(use_file=True, file_path=str(path))
        env.pop(AUTH, None)
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(
                integration.os, "open", side_effect=AssertionError("private file opened")
            ), mock.patch.object(
                integration.urllib.request,
                "build_opener",
                side_effect=AssertionError("HTTP client constructed"),
            ):
                output = io.StringIO()
                with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
                    code = integration.main(["--report", str(self.report)])
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(output.getvalue()).get("reason"), "not_authorized")
        self.assertEqual(self.fixture.requests, [])

    def test_input_validation_precedes_private_file_access(self) -> None:
        missing = self.root / "absent.env"
        invalid_urls = (
            "http://user:" + RESPONSE_CANARY + "@127.0.0.1:1",
            self.base_url + "/?tenant=other",
            self.base_url + "/#fragment",
            "ftp://127.0.0.1:1",
            "http://192.0.2.1:1",
            "http://127.0.0.1:0",
        )
        for url in invalid_urls:
            with self.subTest(kind="api", url=url.split("@")[-1]):
                env = self.environment(
                    use_file=True,
                    file_path=str(missing),
                    extra={"AUDIT_API_URL": url},
                )
                proc, result = self.run_tool(env)
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(result.get("reason"), "invalid_audit_url")
                self.assertEqual(self.fixture.requests, [])

        for url in (
            "http://user:" + RESPONSE_CANARY + "@127.0.0.1:1/token",
            self.base_url + "/token?x=1",
            self.base_url + "/token#fragment",
            "http://192.0.2.1:1/token",
        ):
            with self.subTest(kind="token", url=url.split("@")[-1]):
                env = self.environment(
                    use_file=True,
                    file_path=str(missing),
                    extra={"SNAPLINK_TOKEN_URL": url},
                )
                proc, result = self.run_tool(env)
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(result.get("reason"), "invalid_token_url")
                self.assertEqual(self.fixture.requests, [])

        cases = (
            ({"AUDIT_TENANT": "bad/tenant"}, "invalid_tenant"),
            ({"AUDIT_TENANT": ""}, "missing_input"),
            ({"PLATFORM_BOOTSTRAP_CLIENT_ID": "bad id"}, "invalid_client_id"),
        )
        for extra, reason in cases:
            with self.subTest(extra=extra):
                env = self.environment(use_file=True, file_path=str(missing), extra=extra)
                proc, result = self.run_tool(env)
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(result.get("reason"), reason)
                self.assertEqual(self.fixture.requests, [])

    def test_canonical_file_success_report_scope_preflight_and_no_reflection(self) -> None:
        self.fixture.secrets = client_secret_map(FILE_SECRETS)
        path = self.canonical_file(FILE_SECRETS)
        env = self.environment(
            use_file=True, file_path=str(path), extra={"AUDIT_REPORT": str(self.report)}
        )
        proc, result = self.run_tool(env)
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(result.get("status"), "ok")
        self.assertEqual(result.get("checks"), 17)

        token_requests = self.fixture.token_requests()
        self.assertEqual(len(token_requests), 4)
        posts = self.fixture.event_posts()
        self.assertEqual(len(posts), 8)
        first_post = min(item["seq"] for item in posts)
        self.assertTrue(all(item["seq"] < first_post for item in token_requests))
        expected_scope = {
            BOOTSTRAP: integration.BOOTSTRAP_SCOPE,
            "aero-id-audit": integration.EVENT_SCOPE,
            "aero-im-audit": integration.EVENT_SCOPE,
            "aero-vault-audit": integration.EVENT_SCOPE,
        }
        for item in token_requests:
            self.assertEqual(item["scope"], expected_scope[item["client_id"]])
            self.assertEqual(item["secret"], FILE_SECRETS[
                {
                    BOOTSTRAP: "PLATFORM_BOOTSTRAP_CLIENT_SECRET",
                    "aero-id-audit": "AERO_ID_AUDIT_SECRET",
                    "aero-im-audit": "AERO_IM_AUDIT_SECRET",
                    "aero-vault-audit": "AERO_VAULT_AUDIT_SECRET",
                }[item["client_id"]]
            ])
        self.assertTrue(all(item["path"] == "/token" or item["path"].startswith("/api/v1/") for item in self.fixture.requests))

        report = self.assert_report_clean(self.report)
        self.assertEqual(report.get("status"), "ok")
        self.assertEqual(len(report.get("checks", [])), 17)
        self.assertTrue(all(item["ok"] for item in report["checks"]))
        combined = proc.stdout + proc.stderr + self.report.read_text(encoding="utf-8")
        for source_id in SOURCE_IDS.values():
            self.assertNotIn(source_id, combined)
        self.assertNotIn("Authorization", combined)
        self.assertNotIn(RESPONSE_CANARY, combined)

    def test_malformed_bearer_stops_before_any_audit_request(self) -> None:
        for token in ("synthetic malformed bearer", "synthetic  malformed bearer"):
            with self.subTest(case="internal ASCII space"):
                self.fixture.requests.clear()
                self.fixture.token_overrides["aero-vault-audit"] = {
                    "body": {
                        "access_token": token,
                        "token_type": "Bearer",
                        "scope": integration.EVENT_SCOPE,
                    }
                }
                proc, result = self.run_tool(self.environment())
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(result.get("reason"), "invalid_token_response")
                self.assertEqual(len(self.fixture.token_requests()), 4)
                self.assertEqual(self.fixture.event_posts(), [])
                self.assertTrue(all(item["path"] == "/token" for item in self.fixture.requests))
                self.assertNotIn(token, proc.stdout + proc.stderr)

    def test_direct_environment_mode_and_no_environment_mutation(self) -> None:
        self.fixture.secrets = client_secret_map(AMBIENT_SECRETS)
        env = self.environment(secrets=AMBIENT_SECRETS)
        self.assertNotIn(ENV_FILE, env)
        with mock.patch.dict(os.environ, env, clear=True):
            before = dict(os.environ)
            output = io.StringIO()
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
                code = integration.main([])
            self.assertEqual(code, 0)
            self.assertEqual(dict(os.environ), before)
            self.assertNotIn(ENV_FILE, os.environ)
        self.assertNotIn(ENV_FILE, output.getvalue())
        self.assertEqual(json.loads(output.getvalue().splitlines()[-1]).get("status"), "ok")
        self.assertEqual(len(self.fixture.token_requests()), 4)
        self.assertEqual(len(self.fixture.event_posts()), 8)

    def test_authoritative_file_never_falls_back_or_mixes_partial_secrets(self) -> None:
        partial = self.root / "partial.env"
        lines = [
            f"{canonical}={FILE_SECRETS[alias]}"
            for canonical, alias in list(integration.FILE_KEYS.items())[:3]
        ]
        partial.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.chmod(partial, 0o600)
        env = self.environment(use_file=True, file_path=str(partial), secrets=AMBIENT_SECRETS)
        proc, result = self.run_tool(env)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(result.get("reason"), "missing_credentials")
        self.assertEqual(self.fixture.requests, [])

        env = self.environment(use_file=True, file_path="", secrets=AMBIENT_SECRETS)
        proc, result = self.run_tool(env)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(result.get("reason"), "missing_env_file")
        self.assertEqual(self.fixture.requests, [])

        missing = self.root / "absent.env"
        env = self.environment(use_file=True, file_path=str(missing), secrets=AMBIENT_SECRETS)
        proc, result = self.run_tool(env)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(result.get("reason"), "unreadable_env_file")
        self.assertEqual(self.fixture.requests, [])

        env = self.environment(secrets=dict(AMBIENT_SECRETS))
        env.pop("AERO_IM_AUDIT_SECRET")
        proc, result = self.run_tool(env)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(result.get("reason"), "missing_credentials")
        self.assertEqual(self.fixture.requests, [])

    def test_private_file_boundaries_fail_fixed_and_never_connect(self) -> None:
        safe = self.canonical_file(FILE_SECRETS)
        unsafe = self.write(self.canonical_file(FILE_SECRETS).read_text(), mode=0o644)
        symlink = self.root / "symlink.env"
        symlink.symlink_to(safe)
        directory = self.root / "directory.env"
        directory.mkdir()
        fifo = self.root / "fifo.env"
        os.mkfifo(fifo, 0o600)
        hardlink = self.root / "hardlink.env"
        os.link(safe, hardlink)
        cases = (
            (unsafe, "unsafe_env_file", "permissions"),
            (symlink, "unsafe_env_file", "symlink"),
            (directory, "unsafe_env_file", "directory"),
            (fifo, "unsafe_env_file", "fifo"),
            (hardlink, "unsafe_env_file", "hardlink"),
            (self.write(b"#" * (1024 * 1024 + 1)), "env_file_too_large", "size"),
            (self.write("X=1\nX=2\n"), "missing_credentials", "missing selected keys"),
            (
                self.write(
                    "\n".join(
                        f"{canonical}={FILE_SECRETS[alias]}"
                        for canonical, alias in integration.FILE_KEYS.items()
                    )
                    + f"\n{list(integration.FILE_KEYS)[0]}=duplicate\n",
                    name="duplicate.env",
                ),
                "invalid_env_file",
                "duplicate",
            ),
            (
                self.write(
                    "\n".join(
                        f"{canonical}={FILE_SECRETS[alias]}"
                        for canonical, alias in list(integration.FILE_KEYS.items())[:3]
                    )
                    + f"\n{list(integration.FILE_KEYS)[3]}=$HOME\n",
                    name="expand.env",
                ),
                "invalid_env_file",
                "expansion",
            ),
            (
                self.write(
                    "\n".join(
                        f"{canonical}={FILE_SECRETS[alias]}"
                        for canonical, alias in list(integration.FILE_KEYS.items())[:3]
                    )
                    + f"\n{list(integration.FILE_KEYS)[3]}=\x01\n",
                    name="control.env",
                ),
                "invalid_env_file",
                "control",
            ),
            (
                self.write(
                    b"SNAPLINK_CLIENT_SECRET_PLATFORM_AUDIT_BOOTSTRAP=ok\n\xff\n",
                    name="utf8.env",
                ),
                "invalid_env_file",
                "invalid utf8",
            ),
        )
        for path, reason, label in cases:
            with self.subTest(label=label):
                self.fixture.requests = []
                env = self.environment(
                    use_file=True, file_path=str(path), secrets=AMBIENT_SECRETS
                )
                env[AUTH] = "true"
                proc, result = self.run_tool(env)
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(result.get("status"), "not_executed")
                self.assertEqual(result.get("reason"), reason)
                self.assertEqual(self.fixture.requests, [])
                self.assertNotIn(str(path), proc.stdout + proc.stderr)

    def test_all_tokens_and_scopes_are_preflighted_before_first_event_post(self) -> None:
        cases = (
            ("aero-id-audit", {"body": {"access_token": TOKENS["aero-id-audit"], "scope": integration.EVENT_SCOPE}}, "invalid_token_type", 2),
            ("aero-id-audit", {"body": {"access_token": TOKENS["aero-id-audit"], "token_type": "MAC", "scope": integration.EVENT_SCOPE}}, "invalid_token_type", 2),
            ("aero-id-audit", {"body": {"token_type": "Bearer", "scope": integration.EVENT_SCOPE}}, "invalid_token_response", 2),
            ("aero-id-audit", {"body": {"access_token": TOKENS["aero-id-audit"], "token_type": "Bearer"}}, "invalid_token_scope", 2),
            (BOOTSTRAP, {"body": {"access_token": TOKENS[BOOTSTRAP], "token_type": "Bearer", "scope": "audit:platform:cross_tenant"}}, "insufficient_token_scope", 2),
            ("aero-vault-audit", {"body": {"access_token": TOKENS["aero-vault-audit"], "token_type": "Bearer", "scope": "audit:event:read"}}, "insufficient_token_scope", 2),
            ("aero-id-audit", {"raw": b'{"access_token":'}, "invalid_json", 1),
            ("aero-id-audit", {"status": 500, "body": {"code": REMOTE_CODE, "message": RESPONSE_CANARY}}, "token_rejected", 2),
            ("aero-id-audit", {"status": 302, "headers": {"Location": "/" + RESPONSE_CANARY}}, "redirect_refused", 2),
            ("aero-id-audit", {"raw": b'{"pad":"' + RESPONSE_CANARY.encode() + b'"}', "oversized": True}, "token_response_too_large", 2),
        )
        self.fixture.secrets = client_secret_map(AMBIENT_SECRETS)
        for client_id, override, reason, code in cases:
            with self.subTest(client_id=client_id, reason=reason):
                self.fixture.requests = []
                self.fixture.token_overrides = {client_id: override}
                if override.pop("oversized", False):
                    override["raw"] = b"{" + b"x" * (1024 * 1024 + 1) + b"}"
                env = self.environment(secrets=AMBIENT_SECRETS)
                proc, result = self.run_tool(env, ["--report", str(self.report)])
                self.assertEqual(proc.returncode, code)
                self.assertEqual(result.get("reason"), reason)
                self.assertEqual(self.fixture.event_posts(), [])
                self.assert_no_secret(proc.stdout + proc.stderr)
                if self.report.exists():
                    self.assert_report_clean(self.report)
                self.fixture.token_overrides = {}
                if self.report.exists():
                    self.report.unlink()

        # The vault token is requested last: an insufficient vault scope proves
        # all four token/scope checks happened with zero event writes.
        self.fixture.requests = []
        self.fixture.token_overrides = {
            "aero-vault-audit": {
                "body": {
                    "access_token": TOKENS["aero-vault-audit"],
                    "token_type": "Bearer",
                    "scope": "audit:event:read",
                }
            }
        }
        proc, result = self.run_tool(self.environment(secrets=AMBIENT_SECRETS))
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(result.get("reason"), "insufficient_token_scope")
        self.assertEqual(len(self.fixture.token_requests()), 4)
        self.assertEqual(self.fixture.event_posts(), [])

    def test_http_and_malformed_failures_are_fixed_and_do_not_reflect(self) -> None:
        self.fixture.secrets = client_secret_map(AMBIENT_SECRETS)
        oversized = json_bytes({"code": REMOTE_CODE, "message": RESPONSE_CANARY})
        oversized = oversized + b" " * (1024 * 1024 + 1 - len(oversized))
        cases = (
            (
                "tenants-status",
                {"GET /api/v1/tenants": {"status": 500, "body": {"code": REMOTE_CODE, "message": RESPONSE_CANARY, "source_id": SOURCE_IDS["aero-id-audit"]}}},
                "unexpected_status",
                1,
            ),
            (
                "tenants-redirect",
                {"GET /api/v1/tenants": {"status": 302, "headers": {"Location": "/" + RESPONSE_CANARY}}},
                "redirect_refused",
                1,
            ),
            (
                "tenants-malformed",
                {"GET /api/v1/tenants": {"status": 200, "raw": b'{"code":"' + REMOTE_CODE.encode() + b'"'}},
                "invalid_json",
                1,
            ),
            (
                "tenants-oversized",
                {"GET /api/v1/tenants": {"status": 200, "raw": oversized}},
                "response_too_large",
                1,
            ),
            (
                "sources-shape",
                {"GET /api/v1/sources": {"status": 200, "body": {"items": RESPONSE_CANARY}}},
                "invalid_response",
                1,
            ),
            (
                "schemas-shape",
                {"GET /api/v1/schemas": {"status": 200, "body": {"items": [{"schema_id": 5}]}}},
                "invalid_response",
                1,
            ),
        )
        for label, failures, reason, code in cases:
            with self.subTest(label=label):
                self.fixture.requests = []
                self.fixture.events = {}
                self.fixture.fail = failures
                env = self.environment(
                    secrets=AMBIENT_SECRETS, extra={"AUDIT_REPORT": str(self.report)}
                )
                proc, result = self.run_tool(env)
                self.assertEqual(proc.returncode, code)
                self.assertEqual(result.get("status"), "failed")
                self.assertEqual(result.get("reason"), reason)
                combined = proc.stdout + proc.stderr
                for text in (RESPONSE_CANARY, REMOTE_CODE, SOURCE_IDS["aero-id-audit"]):
                    self.assertNotIn(text, combined)
                self.assertFalse(
                    any(item["path"].startswith("/" + RESPONSE_CANARY) for item in self.fixture.requests)
                )
                if self.report.exists():
                    report_text = self.report.read_text(encoding="utf-8")
                    for text in (RESPONSE_CANARY, REMOTE_CODE, SOURCE_IDS["aero-id-audit"]):
                        self.assertNotIn(text, report_text)
                    self.report.unlink()

        self.fixture.fail = {}
        self.fixture.events = {}
        self.fixture.compat_no_store = False
        env = self.environment(secrets=AMBIENT_SECRETS)
        proc, result = self.run_tool(env)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(result.get("status"), "failed")
        self.assertEqual(result.get("reason"), "unexpected_response")
        self.assertEqual(result.get("check"), "compat_read")
        self.assertEqual(len(self.fixture.event_posts()), 8)

    def test_failure_after_an_accepted_write_is_failed_not_not_executed(self) -> None:
        self.fixture.secrets = client_secret_map(AMBIENT_SECRETS)
        self.fixture.event_post_failures = {
            2: {"status": 500, "body": {"code": REMOTE_CODE, "message": RESPONSE_CANARY}}
        }
        env = self.environment(
            secrets=AMBIENT_SECRETS, extra={"AUDIT_REPORT": str(self.report)}
        )
        proc, result = self.run_tool(env)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(result.get("status"), "failed")
        self.assertNotEqual(result.get("status"), "not_executed")
        self.assertEqual(result.get("reason"), "unexpected_status")
        self.assertEqual(len(self.fixture.event_posts()), 2)
        self.assertNotIn(RESPONSE_CANARY, proc.stdout + proc.stderr)
        report = self.assert_report_clean(self.report)
        self.assertEqual(report.get("status"), "failed")
        self.assertNotIn("not_executed", json.dumps(report))

    def test_proxy_environment_is_not_inherited(self) -> None:
        self.fixture.secrets = client_secret_map(AMBIENT_SECRETS)
        env = self.environment(
            secrets=AMBIENT_SECRETS,
            extra={
                "HTTP_PROXY": "http://127.0.0.1:1",
                "HTTPS_PROXY": "http://127.0.0.1:1",
                "ALL_PROXY": "http://127.0.0.1:1",
                "NO_PROXY": "",
            },
        )
        proc, result = self.run_tool(env)
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(result.get("status"), "ok")
        self.assertEqual(len(self.fixture.token_requests()), 4)

    def test_report_is_exclusive_and_write_failure_cannot_claim_success(self) -> None:
        self.fixture.secrets = client_secret_map(AMBIENT_SECRETS)
        existing = self.write(RESPONSE_CANARY, name="existing-report.json")
        env = self.environment(secrets=AMBIENT_SECRETS)
        proc, result = self.run_tool(env, ["--report", str(existing)])
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(result.get("status"), "failed")
        self.assertEqual(result.get("reason"), "report_write_failed")
        self.assertNotIn("checks passed", proc.stdout)
        self.assertEqual(existing.read_text(encoding="utf-8"), RESPONSE_CANARY)

        target = self.root / "symlink-target.json"
        symlink = self.root / "symlink-report.json"
        symlink.symlink_to(target)
        self.fixture.requests = []
        self.fixture.events = {}
        proc, result = self.run_tool(env, ["--report", str(symlink)])
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(result.get("reason"), "report_write_failed")
        self.assertFalse(target.exists())

    def test_cli_argv_contains_no_secret_and_success_report_is_fixed(self) -> None:
        self.fixture.secrets = client_secret_map(FILE_SECRETS)
        path = self.canonical_file(FILE_SECRETS)
        env = self.environment(use_file=True, file_path=str(path))
        args = ["--report", str(self.report)]
        self.assert_no_secret(" ".join(args))
        proc, result = self.run_tool(env, args)
        self.assertEqual(proc.returncode, 0)
        report = self.assert_report_clean(self.report)
        self.assertEqual({item["check"] for item in report["checks"]}, {
            "platform tenant is registered",
            "three Aero sources are registered",
            "source ids follow the platform contract",
            "three Aero schemas are registered",
            "aero-id-audit ingests aero.id.audit-fact",
            "aero-im-audit ingests aero.im.security",
            "aero-vault-audit ingests aero.vault.security",
            "duplicate ingest stays idempotent",
            "same event id with different content conflicts",
            "tenant mismatch is rejected",
            "schema field rejection is enforced",
            "a client cannot use another source",
            "tenant query returns Aero facts",
            "Snaplink Console compat read returns the facts",
            "compat read is no-store",
            "compat client_id narrows to the source",
            "receipt metadata is readable",
        })
        for item in report["checks"]:
            self.assertEqual(set(item), {"check", "ok"})


if __name__ == "__main__":
    unittest.main()
