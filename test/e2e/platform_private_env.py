#!/usr/bin/env python3
"""Read an allow-listed slice of a private env file in place.

This is the single loader shared by the platform protocol integration tool and
the read-only fact probe. It deliberately does not source, eval, copy, print or
export the file, and it never mutates ``os.environ``. Only caller-supplied
allow-listed keys are parsed and retained; every other line is skipped without
being executed or kept.

Safety contract:
  * the path is opened O_RDONLY|O_NOFOLLOW|O_NONBLOCK and fstat-checked before
    any read: current effective UID, regular file, one link, group/other mode
    bits clear, size at most 1 MiB;
  * symlinks, directories, FIFOs/special files and multiply-linked files are
    refused; the actual bytes read are also capped at 1 MiB;
  * only literal assignments (optional ``export`` prefix, single/double quoted
    or a simple unquoted token) are accepted; expansion markers, duplicate
    selected keys, control characters, invalid UTF-8, empty values and values
    over 4096 bytes are rejected;
  * errors are reduced to a fixed reason, never the path, contents, exception
    text or any parsed value.

The caller decides which subset of the allow-listed keys it needs. This module
does not know platform URLs, tenants, scopes or HTTP.
"""

from __future__ import annotations

import errno
import os
import re
import stat

MAX_ENV_BYTES = 1024 * 1024
MAX_SECRET_BYTES = 4096

_ASSIGNMENT = re.compile(r"\s*(?:export[ \t]+)?([A-Za-z_][A-Za-z0-9_]*)[ \t]*=(.*)")


class PrivateEnvError(Exception):
    """A private env file failed the fixed, non-reflecting safety contract."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _invalid() -> PrivateEnvError:
    return PrivateEnvError("invalid_env_file")


def _literal(raw: str) -> str:
    text = raw.strip()
    if not text:
        raise _invalid()
    if text[0] in ("'", '"'):
        quote = text[0]
        if len(text) < 2 or text[-1] != quote:
            raise _invalid()
        value = text[1:-1]
        if quote in value:
            raise _invalid()
    else:
        if "'" in text or '"' in text:
            raise _invalid()
        if any(char.isspace() for char in text):
            raise _invalid()
        value = text
    if not value:
        raise _invalid()
    if "$" in value or "`" in value:
        raise _invalid()
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in value):
        raise _invalid()
    try:
        encoded = value.encode("utf-8")
    except UnicodeError:
        raise _invalid() from None
    if len(encoded) > MAX_SECRET_BYTES:
        raise _invalid()
    return value


def read_private_env(path: str, allowed_keys) -> dict[str, str]:
    """Return exactly the allow-listed keys, or raise a fixed PrivateEnvError."""
    if not path:
        raise PrivateEnvError("missing_env_file")
    allowed = frozenset(allowed_keys)
    if not allowed:
        raise PrivateEnvError("missing_credentials")

    nofollow = getattr(os, "O_NOFOLLOW", 0)
    nonblock = getattr(os, "O_NONBLOCK", 0)
    if not nofollow or not nonblock:
        raise PrivateEnvError("unsupported_env_io")
    flags = os.O_RDONLY | nofollow | nonblock
    try:
        fd = os.open(path, flags)
    except OSError as error:
        if error.errno == errno.ELOOP:
            raise PrivateEnvError("unsafe_env_file") from None
        raise PrivateEnvError("unreadable_env_file") from None

    selected: dict[str, str] = {}
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_nlink != 1
            or info.st_mode & 0o077
        ):
            raise PrivateEnvError("unsafe_env_file")
        if info.st_size > MAX_ENV_BYTES:
            raise PrivateEnvError("env_file_too_large")

        handle = os.fdopen(fd, "rb")
        fd = -1
        with handle:
            consumed = 0
            while True:
                line = handle.readline(MAX_ENV_BYTES + 1)
                if not line:
                    break
                consumed += len(line)
                if consumed > MAX_ENV_BYTES or len(line) > MAX_ENV_BYTES:
                    raise PrivateEnvError("env_file_too_large")
                if line.endswith(b"\n"):
                    line = line[:-1]
                if line.endswith(b"\r"):
                    line = line[:-1]
                try:
                    text = line.decode("utf-8")
                except UnicodeDecodeError:
                    raise _invalid() from None
                match = _ASSIGNMENT.fullmatch(text)
                if match is None:
                    continue
                name, literal = match.group(1), match.group(2)
                if name not in allowed:
                    continue
                if name in selected:
                    raise _invalid()
                selected[name] = _literal(literal)
    except PrivateEnvError:
        raise
    except (OSError, ValueError, UnicodeError):
        raise PrivateEnvError("unreadable_env_file") from None
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass

    if set(selected) != allowed:
        raise PrivateEnvError("missing_credentials")
    return selected
