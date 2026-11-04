#!/usr/bin/env python3
"""Unit regressions for the shared allow-listed private env loader."""

from __future__ import annotations

import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from platform_private_env import (
    MAX_ENV_BYTES,
    MAX_SECRET_BYTES,
    PrivateEnvError,
    read_private_env,
)

KEY = "AUDIT_FACT_PROBE_BEARER"
OTHER = "SNAPLINK_CLIENT_SECRET_PLATFORM_AUDIT_BOOTSTRAP"
CANARY = "private-env-canary-never-print"


class PrivateEnvTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.counter = 0

    def write(self, content: bytes | str, name: str | None = None, mode: int = 0o600) -> Path:
        if name is None:
            self.counter += 1
            name = f"private-{self.counter}.env"
        path = self.root / name
        if isinstance(content, str):
            content = content.encode("utf-8")
        path.write_bytes(content)
        os.chmod(path, mode)
        return path

    def assert_reason(self, reason: str, path: str | Path, allowed=frozenset({KEY})) -> None:
        with self.assertRaises(PrivateEnvError) as caught:
            read_private_env(str(path), allowed)
        self.assertEqual(caught.exception.reason, reason)
        if str(path):
            self.assertNotIn(str(path), str(caught.exception))
        self.assertNotIn(CANARY, str(caught.exception))

    def test_literal_export_and_quoted_values_are_selected_only(self) -> None:
        path = self.write(
            "\n".join(
                (
                    "# unselected lines are not evaluated",
                    f"UNSELECTED=${CANARY}",
                    f"export {KEY}=plain-value",
                    f"{OTHER}=\"quoted value with spaces\"",
                )
            )
            + "\n"
        )
        selected = read_private_env(str(path), frozenset({KEY, OTHER}))
        self.assertEqual(selected, {KEY: "plain-value", OTHER: "quoted value with spaces"})

        path = self.write(f"export {KEY}='single quoted # value'\n")
        self.assertEqual(read_private_env(str(path), frozenset({KEY})), {KEY: "single quoted # value"})

    def test_crlf_and_blank_lines_are_accepted(self) -> None:
        path = self.write(f"\r\n{KEY}=value\r\n\r\n")
        self.assertEqual(read_private_env(str(path), frozenset({KEY})), {KEY: "value"})

    def test_invalid_utf8_empty_duplicate_expansion_and_control_are_rejected(self) -> None:
        cases = (
            (f"{KEY}=one\n{KEY}=two\n", "duplicate"),
            (f"{KEY}=$HOME\n", "dollar expansion"),
            (f"{KEY}=`id`\n", "command expansion"),
            (f"{KEY}=\n", "empty unquoted"),
            (f'{KEY}=""\n', "empty quoted"),
            (f"{KEY}=value with spaces\n", "unquoted spaces"),
            (f"{KEY}=value\x01\n", "control"),
            (f"{KEY}=value\x7f\n", "delete control"),
            (b"AUDIT_FACT_PROBE_BEARER=valid\n\xff\n", "invalid utf8"),
            (f"{KEY}=\"unterminated\n", "unterminated quote"),
            (f"{KEY}=a'b\n", "stray quote"),
        )
        for content, label in cases:
            with self.subTest(label=label):
                path = self.write(content)
                self.assert_reason("invalid_env_file", path)

    def test_selected_secret_size_limit_is_bytes(self) -> None:
        path = self.write(f"{KEY}=" + "a" * (MAX_SECRET_BYTES + 1) + "\n")
        self.assert_reason("invalid_env_file", path)

        path = self.write(f"{KEY}=" + "a" * MAX_SECRET_BYTES + "\n")
        self.assertEqual(
            len(read_private_env(str(path), frozenset({KEY}))[KEY].encode("utf-8")),
            MAX_SECRET_BYTES,
        )

    def test_file_and_line_size_limits(self) -> None:
        path = self.write(b"#" * (MAX_ENV_BYTES + 1))
        self.assert_reason("env_file_too_large", path)

        path = self.write(f"# {'x' * (MAX_ENV_BYTES + 1)}\n")
        self.assert_reason("env_file_too_large", path)

        path = self.write(f"{KEY}=" + "a" * (MAX_ENV_BYTES + 1) + "\n")
        self.assert_reason("env_file_too_large", path)

    def test_actual_read_overflow_is_detected_even_if_fstat_size_is_small(self) -> None:
        path = self.write(f"{KEY}=" + "a" * (MAX_ENV_BYTES + 1) + "\n")
        real_fstat = os.fstat

        def fake_fstat(fd):
            info = real_fstat(fd)
            values = list(info)
            values[6] = 0  # st_size: pretend fstat saw a tiny file
            return os.stat_result(values)

        with mock.patch("platform_private_env.os.fstat", side_effect=fake_fstat):
            self.assert_reason("env_file_too_large", path)

    def test_missing_empty_and_missing_key_have_fixed_reasons(self) -> None:
        self.assert_reason("missing_env_file", "")
        self.assert_reason("unreadable_env_file", self.root / "absent.env")
        path = self.write("SOMETHING=else\n")
        self.assert_reason("missing_credentials", path)

    def test_permissions_links_and_special_files_are_rejected(self) -> None:
        path = self.write(f"{KEY}=value\n", mode=0o644)
        self.assert_reason("unsafe_env_file", path)

        path = self.write(f"{KEY}=value\n")
        symlink = self.root / "link.env"
        symlink.symlink_to(path)
        self.assert_reason("unsafe_env_file", symlink)

        directory = self.root / "directory.env"
        directory.mkdir()
        self.assert_reason("unsafe_env_file", directory)

        fifo = self.root / "fifo.env"
        os.mkfifo(fifo, 0o600)
        self.assert_reason("unsafe_env_file", fifo)

        hardlink = self.root / "hardlink.env"
        os.link(path, hardlink)
        self.assert_reason("unsafe_env_file", hardlink)

    def test_required_safety_flags_fail_closed_before_open(self) -> None:
        path = self.write(f"{KEY}=value\n")
        for flag in ("O_NOFOLLOW", "O_NONBLOCK"):
            for capability in ("absent", "zero"):
                with self.subTest(flag=flag, capability=capability):
                    original = getattr(os, flag)
                    try:
                        if capability == "absent":
                            delattr(os, flag)
                        else:
                            setattr(os, flag, 0)
                        with mock.patch("platform_private_env.os.open") as opened:
                            self.assert_reason("unsupported_env_io", path)
                            opened.assert_not_called()
                    finally:
                        setattr(os, flag, original)

    def test_foreign_owner_is_rejected(self) -> None:
        path = self.write(f"{KEY}=value\n")
        info = list(path.stat())
        info[4] = os.geteuid() + 1
        # Exercise the post-open metadata boundary without requiring privileges
        # or changing an actual file to another UID. No payload read is allowed.
        with mock.patch("platform_private_env.os.fstat", return_value=os.stat_result(info)):
            with mock.patch("platform_private_env.os.fdopen") as opened:
                self.assert_reason("unsafe_env_file", path)
                opened.assert_not_called()
        if os.geteuid() == 0:
            # Retain the original physical foreign-owner oracle on root hosts.
            os.chown(path, 65534, 65534)
            os.chmod(path, 0o600)
            self.assert_reason("unsafe_env_file", path)

    def test_loader_never_mutates_environment(self) -> None:
        path = self.write(f"{KEY}=value\n")
        before = dict(os.environ)
        with mock.patch.dict(os.environ, {"PLATFORM_ENV_FILE": str(path)}, clear=False):
            expected = dict(os.environ)
            read_private_env(str(path), frozenset({KEY}))
            self.assertEqual(dict(os.environ), expected)
        self.assertEqual(dict(os.environ), before)

    def test_unselected_allowlisted_key_is_not_retained(self) -> None:
        path = self.write(f"{KEY}=wanted\n{OTHER}=unwanted\n")
        selected = read_private_env(str(path), frozenset({KEY}))
        self.assertEqual(selected, {KEY: "wanted"})
        self.assertNotIn(OTHER, selected)
        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)


if __name__ == "__main__":
    unittest.main()
