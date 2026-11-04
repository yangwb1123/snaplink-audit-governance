#!/usr/bin/env python3
"""Offline fact-expectation manifest generator.

The tool is deliberately local and defensive:

* exactly two required arguments, ``--input`` and ``--output``;
* no environment credentials, stdin, metadata service, HTTP or eval;
* one flat UTF-8 JSON object with the shared v1 lexical rules;
* a bounded, link-refusing, owner-private input read;
* a bounded, sorted UTF-8 JSON output created as a new 0600 file in an
  existing private directory, never overwriting or removing anything;
* a closed public summary containing no paths, content, identity fields,
  digests or exception strings.

The output only adds the fixed format tag. Every other validated value is
copied from the independent input; no audit response or credential is read.
"""

from __future__ import annotations

import errno
import json
import os
from pathlib import Path
import re
import stat
import sys
import unicodedata

import platform_web_runtime as runtime

FORMAT = "snaplink.audit.fact-expectation.v1"
MAX_BYTES = 65536
MAX_STRING_BYTES = 4096
MAX_SAFE_INTEGER = 2**53 - 1
BOM = b"\xef\xbb\xbf"

REQUIRED_KEYS = frozenset(
    {"tenant_id", "event_id", "source_system", "event_type", "schema_id", "schema_version"}
)
OPTIONAL_KEYS = frozenset({"operation_id", "correlation_id", "fact_kind"})
ALLOWED_KEYS = REQUIRED_KEYS | OPTIONAL_KEYS | {"format"}

# Go's unicode.White_Space set. Python's str.isspace()/str.strip() also treat
# some C0 separators as whitespace, so the exact set is intentional here.
WHITE_SPACE = frozenset(
    "\u0009\u000a\u000b\u000c\u000d\u0020\u0085\u00a0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000"
)
KEY_FIELDS = frozenset({"event_id", "source_system", "schema_id", "operation_id", "correlation_id"})

REASONS = frozenset(
    {
        "written", "invalid_arguments", "unsupported_runtime", "invalid_input",
        "unsafe_input", "read_failed", "file_too_large", "file_drift",
        "unsafe_output", "output_exists", "write_failed", "internal_error",
    }
)
STATUSES = frozenset({"Passed", "Failed", "Missing"})


class Failure(Exception):
    def __init__(self, reason: str, missing: bool = False):
        super().__init__(reason)
        self.reason = reason
        self.missing = missing


def _public(status: str, reason: str) -> dict:
    return {
        "status": status if status in STATUSES else "Failed",
        "reason": reason if reason in REASONS else "internal_error",
        "format": FORMAT,
    }


def _check_runtime() -> None:
    # This check runs before any open, including the anchored parent walk.
    if sys.platform != "linux":
        raise Failure("unsupported_runtime", True)
    for name in ("O_NOFOLLOW", "O_NONBLOCK", "O_DIRECTORY"):
        value = getattr(os, name, 0)
        if type(value) is not int or value == 0:
            raise Failure("unsupported_runtime", True)
    if not all(hasattr(os, name) for name in ("geteuid", "fstat", "fsync", "fchmod")):
        raise Failure("unsupported_runtime", True)


def _path(value, reason: str) -> Path:
    try:
        return runtime.absolute_path(value)
    except runtime.Failure:
        raise Failure(reason, True) from None


def _arguments(argv) -> tuple[str, str]:
    if not isinstance(argv, (list, tuple)):
        raise Failure("invalid_arguments", True)
    values = {}
    index = 0
    while index < len(argv):
        name = argv[index]
        if name not in ("--input", "--output") or name in values or index + 1 >= len(argv):
            raise Failure("invalid_arguments", True)
        value = argv[index + 1]
        if not isinstance(value, str) or value == "":
            raise Failure("invalid_arguments", True)
        values[name] = value
        index += 2
    if set(values) != {"--input", "--output"}:
        raise Failure("invalid_arguments", True)
    return values["--input"], values["--output"]


def _identity(info):
    return (
        info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
        info.st_size, info.st_mtime_ns, info.st_ctime_ns,
    )


def _contains_surrogate(value: str) -> bool:
    return any(0xD800 <= ord(char) <= 0xDFFF for char in value)


def _validate_string(value, name: str) -> bytes:
    if type(value) is not str or value == "":
        raise Failure("invalid_input")
    try:
        raw = value.encode("utf-8", "strict")
    except UnicodeError:
        raise Failure("invalid_input") from None
    if len(raw) > MAX_STRING_BYTES:
        raise Failure("invalid_input")
    if value[0] in WHITE_SPACE or value[-1] in WHITE_SPACE:
        raise Failure("invalid_input")
    for char in value:
        if 0xD800 <= ord(char) <= 0xDFFF or unicodedata.category(char) == "Cc":
            raise Failure("invalid_input")
    if name in KEY_FIELDS:
        if any(char in WHITE_SPACE or char in "/\\" for char in value):
            raise Failure("invalid_input")
    if name == "tenant_id":
        if any(char in WHITE_SPACE or char in "/\\:" for char in value):
            raise Failure("invalid_input")
    return raw


def _int_token(token: str) -> int:
    if type(token) is not str or re.fullmatch(r"[1-9][0-9]*", token) is None:
        raise ValueError
    value = int(token)
    if value > MAX_SAFE_INTEGER:
        raise ValueError
    return value


def _reject_float(_value):
    raise ValueError


def _reject_constant(_value):
    raise ValueError


def _pairs(items):
    value = {}
    for key, item in items:
        if key in value:
            raise ValueError
        value[key] = item
    return value


def _parse(raw: bytes) -> dict:
    if type(raw) is not bytes or not 0 < len(raw) <= MAX_BYTES:
        raise Failure("invalid_input")
    if raw.startswith(BOM):
        raw = raw[len(BOM):]
    if raw.startswith(BOM):
        raise Failure("invalid_input")
    try:
        text = raw.decode("utf-8", "strict")
    except UnicodeError:
        raise Failure("invalid_input") from None
    try:
        value = json.loads(
            text,
            object_pairs_hook=_pairs,
            parse_int=_int_token,
            parse_float=_reject_float,
            parse_constant=_reject_constant,
        )
    except (ValueError, UnicodeError, RecursionError):
        raise Failure("invalid_input") from None
    if type(value) is not dict:
        raise Failure("invalid_input")
    if set(value) - ALLOWED_KEYS or not REQUIRED_KEYS <= set(value):
        raise Failure("invalid_input")
    if "format" in value and value["format"] != FORMAT:
        raise Failure("invalid_input")
    for name in (REQUIRED_KEYS | OPTIONAL_KEYS) - {"schema_version"}:
        if name in value:
            _validate_string(value[name], name)
    if "format" in value:
        _validate_string(value["format"], "format")
    version = value.get("schema_version")
    if type(version) is not int or not 1 <= version <= MAX_SAFE_INTEGER:
        raise Failure("invalid_input")
    return value


def _envelope(value: dict) -> bytes:
    output = dict(value)
    if "format" not in output:
        output["format"] = FORMAT
    try:
        text = json.dumps(
            output,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        raw = (text + "\n").encode("utf-8", "strict")
    except (ValueError, TypeError, UnicodeError, RecursionError):
        raise Failure("invalid_input") from None
    if len(raw) > MAX_BYTES:
        raise Failure("file_too_large")
    return raw


def _check_private_leaf(info) -> None:
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or info.st_uid != os.geteuid() or info.st_mode & 0o077
            or info.st_size < 0):
        raise Failure("unsafe_input")
    if info.st_size > MAX_BYTES:
        raise Failure("file_too_large")


def _directory(path: Path, reason: str):
    try:
        return runtime.Directory(path)
    except OSError:
        raise Failure(reason) from None


def _read_input(path: Path) -> bytes:
    with _directory(path.parent, "unsafe_input") as parent:
        try:
            fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent.fd)
        except OSError as error:
            if error.errno in (errno.ELOOP, errno.ENOTDIR):
                raise Failure("unsafe_input") from None
            raise Failure("read_failed") from None
        try:
            before = os.fstat(fd)
            _check_private_leaf(before)
            chunks = []
            total = 0
            while True:
                try:
                    chunk = os.read(fd, min(65536, MAX_BYTES + 1 - total))
                except OSError:
                    raise Failure("read_failed") from None
                if not chunk:
                    break
                total += len(chunk)
                if total > MAX_BYTES:
                    raise Failure("file_too_large")
                chunks.append(chunk)
            after = os.fstat(fd)
            try:
                linked = os.stat(path.name, dir_fd=parent.fd, follow_symlinks=False)
            except OSError:
                raise Failure("file_drift") from None
            if (total != before.st_size or _identity(before) != _identity(after)
                    or _identity(after) != _identity(linked)):
                raise Failure("file_drift")
            parent.verify()
            return b"".join(chunks)
        finally:
            os.close(fd)


def _write_output(path: Path, raw: bytes) -> None:
    with _directory(path.parent, "unsafe_output") as parent:
        info = parent.info
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077):
            raise Failure("unsafe_output")
        try:
            fd = os.open(
                path.name,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=parent.fd,
            )
        except FileExistsError:
            raise Failure("output_exists") from None
        except OSError:
            raise Failure("unsafe_output") from None
        try:
            current = os.fstat(fd)
            if (not stat.S_ISREG(current.st_mode) or current.st_nlink != 1
                    or current.st_uid != os.geteuid() or current.st_mode & 0o077):
                raise Failure("unsafe_output")
            os.fchmod(fd, 0o600)
            current = os.fstat(fd)
            if (stat.S_IMODE(current.st_mode) != 0o600
                    or current.st_nlink != 1 or current.st_uid != os.geteuid()):
                raise Failure("unsafe_output")
            view = memoryview(raw)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise Failure("write_failed")
                view = view[written:]
            os.fsync(fd)
            current = os.fstat(fd)
            linked = os.stat(path.name, dir_fd=parent.fd, follow_symlinks=False)
            if (not stat.S_ISREG(current.st_mode) or current.st_nlink != 1
                    or current.st_uid != os.geteuid() or stat.S_IMODE(current.st_mode) != 0o600
                    or current.st_size != len(raw) or _identity(current) != _identity(linked)):
                raise Failure("write_failed")
        finally:
            os.close(fd)
        os.fsync(parent.fd)
        linked = os.stat(path.name, dir_fd=parent.fd, follow_symlinks=False)
        if _identity(current) != _identity(linked):
            raise Failure("write_failed")
        parent.verify()


def execute(input_value, output_value) -> None:
    _check_runtime()
    input_path = _path(str(input_value), "invalid_arguments")
    output_path = _path(str(output_value), "invalid_arguments")
    if input_path == output_path:
        raise Failure("invalid_arguments", True)
    raw = _read_input(input_path)
    value = _parse(raw)
    _write_output(output_path, _envelope(value))


def main(argv=None) -> int:
    try:
        input_value, output_value = _arguments(sys.argv[1:] if argv is None else argv)
        execute(input_value, output_value)
    except Failure as error:
        print(json.dumps(_public("Missing" if error.missing else "Failed", error.reason),
                         sort_keys=True, separators=(",", ":")))
        return 2 if error.missing else 1
    except Exception:
        # Never reflect an exception, path, content fragment or schema value.
        print(json.dumps(_public("Failed", "internal_error"), sort_keys=True, separators=(",", ":")))
        return 1
    print(json.dumps(_public("Passed", "written"), sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
