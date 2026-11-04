#!/usr/bin/env python3
"""Platform integration checks against a running local Aero platform.

This verifies the *contract* the Aero services rely on, from the outside:
Snaplink client_credentials -> audit-governance JWKS; the platform audit
bootstrap tenant/source/schema registrations; per-source ingest; idempotency,
tenant mismatch, schema-field and cross-source rejection; tenant query; and the
Snaplink Console compatibility read.

This tool writes synthetic audit facts, so it first requires the exact opt-in
AUDIT_PLATFORM_INTEGRATION_AUTHORIZED=true. Without it the process exits 2 with
not_authorized before parsing inputs, opening a private env file or constructing
an HTTP client. The switch is a test-operation acknowledgement, not a platform
permission grant.

Configuration precedence:
  * PLATFORM_ENV_FILE unset: the existing direct environment aliases below are
    used unchanged.
  * PLATFORM_ENV_FILE explicitly set: the path is authoritative. The file is
    read in place by platform_private_env.py and only these canonical keys are
    accepted, mapped to the original aliases:
      SNAPLINK_CLIENT_SECRET_PLATFORM_AUDIT_BOOTSTRAP -> PLATFORM_BOOTSTRAP_CLIENT_SECRET
      AERO_ID_AUDIT_CLIENT_SECRET_PLATFORM_LOCAL      -> AERO_ID_AUDIT_SECRET
      SNAPLINK_CLIENT_SECRET_AERO_IM_AUDIT            -> AERO_IM_AUDIT_SECRET
      SNAPLINK_CLIENT_SECRET_AERO_VAULT_AUDIT         -> AERO_VAULT_AUDIT_SECRET
    Empty/bad paths or missing keys fail closed; ambient aliases are never used
    as a fallback or mixed with a partial file. The file is never sourced,
    eval'd, copied or exported and os.environ is not modified.

API/token URLs and the tenant are validated before the private file is opened.
Only loopback HTTP(S) URLs without userinfo, query or fragment are accepted.
Proxy inheritance and redirects are disabled. All four tokens and their full
requested scopes are checked before the first synthetic event POST. HTTP and
malformed-response failures are reduced to a fixed reason/check and never echo
response bodies, source ids, remote codes, URLs or exceptions. Reports contain
only fixed check names/booleans and are created with 0600 + O_EXCL.

Exit codes: 0 checks passed, 1 failed check/read/write, 2 not authorized or
precondition/configuration/token failure. A pass is protocol-level evidence,
not a release approval; real Aero service relays are verified separately.
"""

from __future__ import annotations

import argparse
import base64
import http.client
import ipaddress
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from platform_private_env import PrivateEnvError, read_private_env

AUTHORIZATION_ENV = "AUDIT_PLATFORM_INTEGRATION_AUTHORIZED"
ENV_FILE_ENV = "PLATFORM_ENV_FILE"
MAX_BODY = 1024 * 1024
MAX_SECRET = 4096
TENANT_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
CLIENT_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")

FILE_KEYS = {
    "SNAPLINK_CLIENT_SECRET_PLATFORM_AUDIT_BOOTSTRAP": "PLATFORM_BOOTSTRAP_CLIENT_SECRET",
    "AERO_ID_AUDIT_CLIENT_SECRET_PLATFORM_LOCAL": "AERO_ID_AUDIT_SECRET",
    "SNAPLINK_CLIENT_SECRET_AERO_IM_AUDIT": "AERO_IM_AUDIT_SECRET",
    "SNAPLINK_CLIENT_SECRET_AERO_VAULT_AUDIT": "AERO_VAULT_AUDIT_SECRET",
}

CLIENTS = {
    "aero-id-audit": ("AERO_ID_AUDIT_SECRET", "aero.id.audit-fact", "personal", {}),
    "aero-im-audit": ("AERO_IM_AUDIT_SECRET", "aero.im.security", "confidential", {}),
    "aero-vault-audit": (
        "AERO_VAULT_AUDIT_SECRET",
        "aero.vault.security",
        "confidential",
        {
            "fact_kind": "object.download",
            "object_size_bytes": 123,
            "request_id": "req-integration",
            "storage_backend": "s3",
            "detail_sha256": "a" * 64,
        },
    ),
}
PREFIXES = {
    "aero-id-audit": lambda value: value.startswith("aero-id."),
    "aero-im-audit": lambda value: value == "aero-im.source",
    "aero-vault-audit": lambda value: value.startswith("aero-vault."),
}
BOOTSTRAP_SCOPE = "audit:platform:cross_tenant audit:policy:read audit:policy:write"
EVENT_SCOPE = "audit:event:write"


class NotExecuted(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class Failed(Exception):
    def __init__(self, reason: str, check: str = "") -> None:
        super().__init__(reason)
        self.reason = reason
        self.check = check


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # Never echo argparse text: it can contain a caller-supplied path.
        raise NotExecuted("invalid_input")


class _RefuseRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _require_text(value: str | None, reason: str) -> str:
    if value is None or value == "":
        raise NotExecuted("missing_input")
    if value != value.strip() or any(ord(char) < 0x20 or ord(char) == 0x7F for char in value):
        raise NotExecuted(reason)
    return value


def _loopback_host(host: str) -> bool:
    if host.lower() == "localhost":
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback


def _base_url(raw: str | None, reason: str) -> str:
    if not raw or any(ord(char) <= 0x20 or ord(char) == 0x7F for char in raw):
        raise NotExecuted(reason)
    if "?" in raw or "#" in raw or "\\" in raw:
        raise NotExecuted(reason)
    try:
        parts = urllib.parse.urlsplit(raw)
        port = parts.port
    except ValueError:
        raise NotExecuted(reason) from None
    if parts.scheme not in ("http", "https"):
        raise NotExecuted(reason)
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise NotExecuted(reason)
    if not parts.hostname or not _loopback_host(parts.hostname):
        raise NotExecuted(reason)
    if port is not None and not 0 < port <= 65535:
        raise NotExecuted(reason)
    path = parts.path.rstrip("/")
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, path, "", ""))


def _tenant(value: str | None) -> str:
    text = _require_text(value, "invalid_tenant")
    if TENANT_PATTERN.fullmatch(text) is None:
        raise NotExecuted("invalid_tenant")
    return text


def _client_id(value: str | None) -> str:
    text = _require_text(value, "invalid_client_id")
    if CLIENT_ID_PATTERN.fullmatch(text) is None:
        raise NotExecuted("invalid_client_id")
    return text


def _secret(value: str) -> str:
    if not value:
        raise NotExecuted("missing_credentials")
    if (
        not value.isascii()
        or value != value.strip()
        or len(value.encode("utf-8")) > MAX_SECRET
        or any(ord(char) < 0x20 or ord(char) == 0x7F for char in value)
    ):
        raise NotExecuted("invalid_credentials")
    return value


def _credentials() -> dict[str, str]:
    if ENV_FILE_ENV in os.environ:
        try:
            selected = read_private_env(
                os.environ.get(ENV_FILE_ENV, ""), frozenset(FILE_KEYS)
            )
        except PrivateEnvError as error:
            raise NotExecuted(error.reason) from None
        return {
            alias: _secret(selected[canonical])
            for canonical, alias in FILE_KEYS.items()
        }
    result = {
        alias: os.environ.get(alias, "").strip()
        for alias in FILE_KEYS.values()
    }
    if any(not value for value in result.values()):
        raise NotExecuted("missing_credentials")
    return {alias: _secret(value) for alias, value in result.items()}


def _json_object(raw: bytes, check: str) -> dict:
    if not raw:
        return {}
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise Failed("invalid_json", check) from None
    if not isinstance(value, dict):
        raise Failed("invalid_json", check)
    return value


def _header(headers, name: str) -> str:
    try:
        return headers.get(name, "")
    except (AttributeError, TypeError):
        return ""


class Client:
    def __init__(self) -> None:
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), _RefuseRedirect()
        )

    def call(
        self,
        method: str,
        url: str,
        token: str = "",
        body=None,
        *,
        check: str,
        timeout: float,
    ) -> tuple[int, object, dict]:
        data = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        request = urllib.request.Request(url, data=data, method=method)
        request.add_header("Accept", "application/json")
        if body is not None:
            request.add_header("Content-Type", "application/json")
        if token:
            request.add_header("Authorization", f"Bearer {token}")
        try:
            response = self.opener.open(request, timeout=timeout)
        except urllib.error.HTTPError as error:
            status = error.code
            if 300 <= status < 400:
                error.close()
                raise Failed("redirect_refused", check) from None
            try:
                raw = error.read(MAX_BODY + 1)
                headers = error.headers
            except (TimeoutError, OSError, http.client.HTTPException):
                error.close()
                raise Failed("response_read_failed", check) from None
            error.close()
            if len(raw) > MAX_BODY:
                raise Failed("response_too_large", check)
            return status, headers, _json_object(raw, check)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, http.client.HTTPException):
            raise Failed("http_unavailable", check) from None

        with response:
            status = response.status
            headers = response.headers
            if 300 <= status < 400:
                raise Failed("redirect_refused", check)
            try:
                raw = response.read(MAX_BODY + 1)
            except (TimeoutError, OSError, http.client.HTTPException):
                raise Failed("response_read_failed", check) from None
        if len(raw) > MAX_BODY:
            raise Failed("response_too_large", check)
        return status, headers, _json_object(raw, check)

    def token(
        self,
        token_url: str,
        client_id: str,
        secret: str,
        scopes: str,
        *,
        check: str,
    ) -> str:
        form = urllib.parse.urlencode(
            {
                "grant_type": "client_credentials",
                "scope": scopes,
                "resource": "audit-governance",
            }
        ).encode()
        request = urllib.request.Request(token_url, data=form, method="POST")
        request.add_header(
            "Authorization",
            "Basic " + base64.b64encode(f"{client_id}:{secret}".encode()).decode(),
        )
        request.add_header("Content-Type", "application/x-www-form-urlencoded")
        try:
            response = self.opener.open(request, timeout=10)
        except urllib.error.HTTPError as error:
            status = error.code
            error.close()
            if 300 <= status < 400:
                raise NotExecuted("redirect_refused") from None
            raise NotExecuted("token_rejected") from None
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, http.client.HTTPException):
            raise NotExecuted("token_unavailable") from None

        with response:
            status = response.status
            if 300 <= status < 400:
                raise NotExecuted("redirect_refused")
            try:
                raw = response.read(MAX_BODY + 1)
            except (TimeoutError, OSError, http.client.HTTPException):
                raise NotExecuted("token_unavailable") from None
        if len(raw) > MAX_BODY:
            raise NotExecuted("token_response_too_large")
        if status != 200:
            raise NotExecuted("token_rejected")
        payload = _json_object(raw, check)
        access = payload.get("access_token")
        if (
            not isinstance(access, str)
            or not access
            or not access.isascii()
            or any(char.isspace() for char in access)
            or any(ord(char) < 0x20 or ord(char) == 0x7F for char in access)
        ):
            raise NotExecuted("invalid_token_response")
        token_type = payload.get("token_type")
        if not isinstance(token_type, str) or token_type.lower() != "bearer":
            raise NotExecuted("invalid_token_type")
        granted = payload.get("scope")
        if not isinstance(granted, str) or not granted.strip():
            raise NotExecuted("invalid_token_scope")
        missing = set(scopes.split()) - set(granted.split())
        if missing:
            raise NotExecuted("insufficient_token_scope")
        return access


def _event(source: str, schema: str, classification: str, event_id: str, payload=None):
    return {
        "event_id": event_id,
        "source_system": source,
        "event_type": schema,
        "schema_id": schema,
        "schema_version": 1,
        "occurred_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "actor": {"id": "platform-integration"},
        "action": "verify",
        "outcome": "success",
        "data_classification": classification,
        "retention_class": "standard",
        "payload": payload or {},
        "idempotency_key": f"idem-{event_id}",
    }


def _err_code(body: dict) -> str:
    value = body.get("code")
    if isinstance(value, str):
        return value
    error = body.get("error")
    if isinstance(error, dict) and isinstance(error.get("code"), str):
        return error["code"]
    return ""


def _items(payload: dict, key: str, check: str) -> list[dict]:
    value = payload.get(key)
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise Failed("invalid_response", check)
    return value


def _expect_status(status: int, expected: int | tuple[int, ...], check: str) -> None:
    allowed = (expected,) if isinstance(expected, int) else expected
    if status not in allowed:
        raise Failed("unexpected_status", check)


def _pass(results: list[dict], name: str) -> None:
    results.append({"check": name, "ok": True})
    print("PASS " + name, flush=True)


def _expect(results: list[dict], name: str, condition: bool, check: str) -> None:
    if not condition:
        raise Failed("unexpected_response", check)
    _pass(results, name)


def _write_report(path: str, results: list[dict], status: str, reason: str = "", check: str = "") -> None:
    if not path:
        return
    payload = {
        "status": status,
        "checked_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "checks": [{"check": item["check"], "ok": bool(item["ok"])} for item in results],
    }
    if reason:
        payload["reason"] = reason
    if check:
        payload["check"] = check
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags, 0o600)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                fd = -1
                json.dump(payload, handle, indent=2, sort_keys=True)
                handle.write("\n")
        finally:
            if fd >= 0:
                os.close(fd)
    except (OSError, ValueError):
        raise Failed("report_write_failed", "report") from None


def _configure(argv: list[str] | None) -> dict:
    if os.environ.get(AUTHORIZATION_ENV) != "true":
        raise NotExecuted("not_authorized")

    parser = _Parser(description="Aero platform audit integration checks")
    parser.add_argument("--report", default=os.environ.get("AUDIT_REPORT", ""))
    args = parser.parse_args(argv)

    api = _base_url(os.environ.get("AUDIT_API_URL", "http://127.0.0.1:28089"), "invalid_audit_url")
    token_url = _base_url(
        os.environ.get("SNAPLINK_TOKEN_URL", "http://127.0.0.1:28080/token"),
        "invalid_token_url",
    )
    tenant = _tenant(os.environ.get("AUDIT_TENANT", "platform-local"))
    bootstrap_client = _client_id(
        os.environ.get("PLATFORM_BOOTSTRAP_CLIENT_ID", "platform-audit-bootstrap")
    )
    secrets = _credentials()
    return {
        "report": args.report,
        "api": api,
        "token_url": token_url,
        "tenant": tenant,
        "bootstrap_client": bootstrap_client,
        "secrets": secrets,
    }


def _run_checks(config: dict, results: list[dict]) -> None:
    api = config["api"]
    token_url = config["token_url"]
    tenant = config["tenant"]
    secrets = config["secrets"]
    client = Client()

    # Acquire and validate every token/scope before the first write.
    bootstrap = client.token(
        token_url,
        config["bootstrap_client"],
        secrets["PLATFORM_BOOTSTRAP_CLIENT_SECRET"],
        BOOTSTRAP_SCOPE,
        check="token.bootstrap",
    )
    access = {
        name: client.token(
            token_url,
            name,
            secrets[secret_env],
            EVENT_SCOPE,
            check="token.event",
        )
        for name, (secret_env, _schema, _classification, _payload) in CLIENTS.items()
    }

    status, _, tenants = client.call(
        "GET", f"{api}/api/v1/tenants", bootstrap, check="tenant_registry", timeout=15
    )
    _expect_status(status, 200, "tenant_registry")
    _expect(
        results,
        "platform tenant is registered",
        any(item.get("id") == tenant for item in _items(tenants, "items", "tenant_registry")),
        "tenant_registry",
    )

    status, _, sources = client.call(
        "GET",
        f"{api}/api/v1/sources?tenant_id={urllib.parse.quote(tenant, safe='')}",
        bootstrap,
        check="source_registry",
        timeout=15,
    )
    _expect_status(status, 200, "source_registry")
    source_by_client: dict[str, str] = {}
    for source in _items(sources, "items", "source_registry"):
        source_id = source.get("id")
        allowed = source.get("allowed_client_ids")
        if not isinstance(source_id, str) or not source_id:
            raise Failed("invalid_response", "source_registry")
        if not isinstance(allowed, list) or any(not isinstance(item, str) for item in allowed):
            raise Failed("invalid_response", "source_registry")
        for source_client in allowed:
            source_by_client[source_client] = source_id
    _expect(
        results,
        "three Aero sources are registered",
        all(name in source_by_client for name in CLIENTS),
        "source_registry",
    )
    _expect(
        results,
        "source ids follow the platform contract",
        all(PREFIXES[name](source_by_client.get(name, "")) for name in CLIENTS),
        "source_registry",
    )

    status, _, schemas = client.call(
        "GET",
        f"{api}/api/v1/schemas?tenant_id={urllib.parse.quote(tenant, safe='')}",
        bootstrap,
        check="schema_registry",
        timeout=15,
    )
    _expect_status(status, 200, "schema_registry")
    registered = set()
    for schema in _items(schemas, "items", "schema_registry"):
        schema_id = schema.get("schema_id")
        if not isinstance(schema_id, str):
            raise Failed("invalid_response", "schema_registry")
        registered.add(schema_id)
    _expect(
        results,
        "three Aero schemas are registered",
        {value[1] for value in CLIENTS.values()} <= registered,
        "schema_registry",
    )

    created: dict[str, tuple[str, dict, str]] = {}
    for name, (_secret_env, schema, classification, payload) in CLIENTS.items():
        event_id = f"it-{name}-{uuid.uuid4().hex[:12]}"
        body = _event(source_by_client[name], schema, classification, event_id, payload)
        status, _, receipt = client.call(
            "POST",
            f"{api}/api/v1/events?wait_for=ledgered",
            access[name],
            body,
            check="event_ingest",
            timeout=15,
        )
        _expect_status(status, (200, 201, 202), "event_ingest")
        receipt_body = receipt.get("receipt")
        if not isinstance(receipt_body, dict):
            raise Failed("invalid_response", "event_ingest")
        _expect(
            results,
            f"{name} ingests {schema}",
            receipt_body.get("status") in ("ledgered", "indexed", "archived"),
            "event_ingest",
        )
        created[name] = (event_id, body, access[name])

    event_id, body, vault_access = created["aero-vault-audit"]
    status, _, duplicate = client.call(
        "POST",
        f"{api}/api/v1/events?wait_for=ledgered",
        vault_access,
        body,
        check="duplicate_ingest",
        timeout=15,
    )
    _expect_status(status, (200, 201, 202), "duplicate_ingest")
    duplicate_receipt = duplicate.get("receipt")
    if not isinstance(duplicate_receipt, dict):
        raise Failed("invalid_response", "duplicate_ingest")
    _expect(
        results,
        "duplicate ingest stays idempotent",
        duplicate_receipt.get("duplicate") is True,
        "duplicate_ingest",
    )

    conflict = dict(body, payload=dict(body["payload"], object_size_bytes=999))
    status, _, conflict_body = client.call(
        "POST",
        f"{api}/api/v1/events?wait_for=ledgered",
        vault_access,
        conflict,
        check="same_event_conflict",
        timeout=15,
    )
    _expect(
        results,
        "same event id with different content conflicts",
        status == 409 and _err_code(conflict_body) == "conflict",
        "same_event_conflict",
    )

    mismatch = _event(
        source_by_client["aero-vault-audit"],
        "aero.vault.security",
        "confidential",
        f"it-mm-{uuid.uuid4().hex[:8]}",
        CLIENTS["aero-vault-audit"][3],
    )
    mismatch["tenant_id"] = "other-tenant"
    status, _, mismatch_body = client.call(
        "POST",
        f"{api}/api/v1/events?wait_for=ledgered",
        vault_access,
        mismatch,
        check="tenant_mismatch",
        timeout=15,
    )
    _expect(
        results,
        "tenant mismatch is rejected",
        status == 422 and _err_code(mismatch_body) == "tenant_mismatch",
        "tenant_mismatch",
    )

    bad = _event(
        source_by_client["aero-vault-audit"],
        "aero.vault.security",
        "confidential",
        f"it-bad-{uuid.uuid4().hex[:8]}",
        {"fact_kind": "x", "not_allowed": True},
    )
    status, _, bad_body = client.call(
        "POST",
        f"{api}/api/v1/events?wait_for=ledgered",
        vault_access,
        bad,
        check="schema_field_rejection",
        timeout=15,
    )
    _expect(
        results,
        "schema field rejection is enforced",
        status in (400, 422) and _err_code(bad_body) == "invalid_request",
        "schema_field_rejection",
    )

    cross = _event(
        source_by_client["aero-vault-audit"],
        "aero.vault.security",
        "confidential",
        f"it-cx-{uuid.uuid4().hex[:8]}",
        CLIENTS["aero-vault-audit"][3],
    )
    status, _, cross_body = client.call(
        "POST",
        f"{api}/api/v1/events?wait_for=ledgered",
        created["aero-im-audit"][2],
        cross,
        check="cross_source_rejection",
        timeout=15,
    )
    _expect(
        results,
        "a client cannot use another source",
        status == 403 and _err_code(cross_body) == "forbidden",
        "cross_source_rejection",
    )

    ids = [value[0] for value in created.values()]
    since = "2000-01-01T00:00:00Z"
    until = "2300-01-01T00:00:00Z"
    query = urllib.parse.urlencode(
        {
            "from": since,
            "to": until,
            "tenant_id": tenant,
            "page_size": 100,
        }
    )
    status, _, listing = client.call(
        "GET",
        f"{api}/api/v1/events?{query}",
        bootstrap,
        check="tenant_query",
        timeout=15,
    )
    _expect_status(status, 200, "tenant_query")
    listed = {
        item.get("event_id")
        for item in _items(listing, "items", "tenant_query")
        if isinstance(item.get("event_id"), str)
    }
    _expect(
        results,
        "tenant query returns Aero facts",
        set(ids) <= listed,
        "tenant_query",
    )

    compat_query = urllib.parse.urlencode(
        {
            "since": since,
            "until": until,
            "limit": 100,
            "tenant_id": tenant,
        }
    )
    status, headers, compat = client.call(
        "GET",
        f"{api}/api/v1/compat/snaplink/audit/events?{compat_query}",
        bootstrap,
        check="compat_read",
        timeout=15,
    )
    _expect_status(status, 200, "compat_read")
    compat_ids = {
        item.get("event_id")
        for item in _items(compat, "events", "compat_read")
        if isinstance(item.get("event_id"), str)
    }
    _expect(
        results,
        "Snaplink Console compat read returns the facts",
        set(ids) <= compat_ids,
        "compat_read",
    )
    _expect(
        results,
        "compat read is no-store",
        _header(headers, "Cache-Control") == "no-store",
        "compat_read",
    )

    filter_query = urllib.parse.urlencode(
        {
            "since": since,
            "until": until,
            "limit": 100,
            "tenant_id": tenant,
            "client_id": "aero-im.source",
        }
    )
    status, _, filtered = client.call(
        "GET",
        f"{api}/api/v1/compat/snaplink/audit/events?{filter_query}",
        bootstrap,
        check="compat_filter",
        timeout=15,
    )
    _expect_status(status, 200, "compat_filter")
    filtered_items = _items(filtered, "events", "compat_filter")
    _expect(
        results,
        "compat client_id narrows to the source",
        bool(filtered_items)
        and all(item.get("source_system") == "aero-im.source" for item in filtered_items),
        "compat_filter",
    )

    status, _, receipt_view = client.call(
        "GET",
        f"{api}/api/v1/events/{urllib.parse.quote(ids[0], safe='')}/receipt?"
        + urllib.parse.urlencode({"tenant_id": tenant}),
        bootstrap,
        check="receipt_read",
        timeout=15,
    )
    _expect_status(status, 200, "receipt_read")
    _expect(
        results,
        "receipt metadata is readable",
        bool(receipt_view.get("hash")),
        "receipt_read",
    )


def _emit(result: dict) -> None:
    print(json.dumps(result, sort_keys=True, separators=(",", ":"), ensure_ascii=True))


def main(argv: list[str] | None = None) -> int:
    results: list[dict] = []
    report = ""
    try:
        config = _configure(argv)
        report = config["report"]
        _run_checks(config, results)
        _write_report(report, results, "ok")
        print(f"summary: {len(results)}/{len(results)} checks passed", flush=True)
        _emit({"status": "ok", "checks": len(results), "failed": 0})
        return 0
    except NotExecuted as error:
        _emit({"status": "not_executed", "reason": error.reason})
        return 2
    except Failed as error:
        if report:
            try:
                _write_report(report, results, "failed", error.reason, error.check)
            except Failed:
                pass
        result = {"status": "failed", "reason": error.reason}
        if error.check:
            result["check"] = error.check
        _emit(result)
        return 1
    except (BrokenPipeError, KeyboardInterrupt):
        return 1
    except Exception:
        # Fail closed without rendering an exception, response or credential.
        _emit({"status": "failed", "reason": "internal_error"})
        return 1


if __name__ == "__main__":
    sys.exit(main())
