#!/usr/bin/env python3
"""Offline runtime regressions; no Go, browser, or platform HTTP is launched."""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import socket
import stat
import subprocess
import tempfile
import types
import unittest
from unittest import mock

import platform_web_runtime as runtime

CANARY = "private-path-response-password-token-canary"
SHA = "a" * 64


class Files(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.deadline = runtime.Deadline()

    def test_constructor_close_unknown_never_retries_a_reused_caller_descriptor(self):
        real_open, real_close = os.open, os.close
        opened, sentinel, raised = [], [], []

        def track_open(*args, **kwargs):
            fd = real_open(*args, **kwargs)
            opened.append(fd)
            return fd

        def close_unknown(fd):
            if not raised:
                raised.append(fd)
                real_close(fd)
                sentinel.append(real_open(os.devnull, os.O_RDONLY))
                raise OSError("unknown close outcome")
            return real_close(fd)

        try:
            with mock.patch.object(runtime.os, "open", side_effect=track_open), mock.patch.object(runtime.os, "close", side_effect=close_unknown):
                with self.assertRaises(OSError):
                    runtime.Directory(self.root)
            self.assertEqual(sentinel[0], raised[0])
            os.fstat(sentinel[0])  # Still caller-owned, not consumed by cleanup.
        finally:
            for fd in set(opened + sentinel):
                try:
                    real_close(fd)
                except OSError:
                    pass

    def make_dist(self):
        (self.root / "web-production/assets").mkdir(parents=True)
        (self.root / "web-production/index.html").write_bytes(b"production")
        (self.root / "web-production/assets/app.js").write_bytes(b"current")

    def manifest(self):
        with runtime.Directory(self.root / "web-production") as directory:
            files = runtime.tree_files(directory, self.deadline)
        value = {"schema_version": 1, "source_sha256": SHA, "files": files}
        with runtime.Directory(self.root) as directory:
            directory.write_json("web-production-manifest.json", value)
        return value

    def test_new_output_is_private_external_and_exclusive(self):
        path = self.root / "new"
        with runtime.create_output(path, self.root / "repo") as directory:
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o700)
            directory.write_json("result.json", {"safe": True})
            self.assertEqual(stat.S_IMODE((path / "result.json").stat().st_mode), 0o600)
            with self.assertRaises(FileExistsError):
                directory.write_json("result.json", {})
        with self.assertRaises(runtime.Failure):
            runtime.check_output(path, self.root / "repo")
        for value in (self.root, self.root / "nested"):
            with self.assertRaises(runtime.Failure):
                runtime.check_output(value, self.root)

    def test_output_and_every_ancestor_link_rejected(self):
        (self.root / "real").mkdir()
        (self.root / "link").symlink_to(self.root / "real", target_is_directory=True)
        with self.assertRaises(runtime.Failure) as caught:
            runtime.check_output(self.root / "link/out", self.root / "repo")
        self.assertTrue(caught.exception.missing)
        (self.root / "leaf").symlink_to(self.root / "real")
        with self.assertRaises(runtime.Failure):
            runtime.check_output(self.root / "leaf", self.root / "repo")
        for path in ("", "/", "relative", "/a/../b", "/a//b", "/a/./b", "/a\\b", "/a\n"):
            with self.subTest(path=path), self.assertRaises(runtime.Failure):
                runtime.absolute_path(path)

    def test_pinned_directory_replacement_rejected(self):
        old = self.root / "original"
        old.mkdir()
        with runtime.Directory(old) as directory:
            old.rename(self.root / "saved")
            old.mkdir()
            with self.assertRaises(runtime.Failure):
                directory.write_json("no.json", {})
        self.assertFalse((old / "no.json").exists())

    def test_manifest_exact_schema_hash_and_actual_size(self):
        self.make_dist()
        value = self.manifest()
        entry = value["files"]["assets/app.js"]
        self.assertEqual(entry, {"sha256": hashlib.sha256(b"current").hexdigest(), "bytes": 7})
        with runtime.Directory(self.root) as directory:
            self.assertEqual(runtime.validate_manifest(directory, SHA, self.deadline), value)
        for change in (lambda v: v.update(schema_version=True), lambda v: v.update(schema_version=2),
                       lambda v: v.update(extra=CANARY), lambda v: v.pop("schema_version"),
                       lambda v: v.update(source_sha256="b" * 64),
                       lambda v: v["files"]["index.html"].update(bytes=True),
                       lambda v: v["files"]["index.html"].update(bytes=1),
                       lambda v: v["files"]["index.html"].update(sha256="0" * 64),
                       lambda v: v["files"].update({"../escape": {"sha256": SHA, "bytes": 1}}),
                       lambda v: v["files"]["index.html"].update(extra=1)):
            mutated = json.loads(json.dumps(value))
            change(mutated)
            (self.root / "web-production-manifest.json").write_text(json.dumps(mutated))
            with runtime.Directory(self.root) as directory, self.assertRaises(runtime.Failure):
                runtime.validate_manifest(directory, SHA, self.deadline)

    def test_manifest_missing_extra_and_changed_assets_fail(self):
        self.make_dist()
        self.manifest()
        target = self.root / "web-production/assets/app.js"
        for value in (b"changed", b"longer-content"):
            target.write_bytes(value)
            with runtime.Directory(self.root) as directory, self.assertRaises(runtime.Failure):
                runtime.validate_manifest(directory, SHA, self.deadline)
        target.write_bytes(b"current")
        target.unlink()
        with runtime.Directory(self.root) as directory, self.assertRaises(runtime.Failure):
            runtime.validate_manifest(directory, SHA, self.deadline)
        target.write_bytes(b"current")
        (self.root / "web-production/extra.js").write_bytes(b"extra")
        with runtime.Directory(self.root) as directory, self.assertRaises(runtime.Failure):
            runtime.validate_manifest(directory, SHA, self.deadline)

    def test_assets_and_readers_reject_links_special_and_directory(self):
        self.make_dist()
        target = self.root / "web-production/assets/app.js"
        original = self.root / "original"
        original.write_bytes(b"current")
        for kind in ("symlink", "hardlink", "fifo", "directory"):
            target.unlink(missing_ok=True)
            if kind == "symlink":
                target.symlink_to(original)
            elif kind == "hardlink":
                os.link(original, target)
            elif kind == "fifo":
                os.mkfifo(target)
            else:
                target.mkdir()
            with self.subTest(kind=kind), runtime.Directory(self.root / "web-production") as directory:
                with self.assertRaises((OSError, runtime.Failure)):
                    directory.read("assets/app.js", self.deadline)
            if kind == "directory":
                target.rmdir()
        (self.root / "web-production/assets").rmdir()
        (self.root / "web-production/assets").symlink_to(self.root, target_is_directory=True)
        with runtime.Directory(self.root / "web-production") as directory, self.assertRaises((OSError, runtime.Failure)):
            runtime.tree_files(directory, self.deadline)

    def test_actual_read_size_and_mid_read_mutation_are_bound(self):
        target = self.root / "data"
        target.write_bytes(b"0123456789")
        original_read = os.read
        for operation in ("short", "mutate"):
            mutated = False

            def read(fd, size):
                nonlocal mutated
                raw = original_read(fd, size)
                if raw and not mutated:
                    mutated = True
                    if operation == "short":
                        return raw[:-1]
                    target.write_bytes(b"abcdefghij")
                return raw

            with self.subTest(operation=operation), runtime.Directory(self.root) as directory:
                with mock.patch.object(runtime.os, "read", side_effect=read), self.assertRaises(runtime.Failure):
                    directory.read("data", self.deadline)

    def test_close_and_sync_errors_preserve_unknown_output_no_retry(self):
        with runtime.Directory(self.root) as directory:
            with mock.patch.object(runtime.os, "fsync", side_effect=OSError(CANARY)), self.assertRaises(OSError):
                directory.write_json("unknown.json", {"safe": True})
            self.assertTrue((self.root / "unknown.json").exists())
            with self.assertRaises(FileExistsError):
                directory.write_json("unknown.json", {})

    def test_source_binds_head_index_untracked_and_contents(self):
        (self.root / "tracked").write_bytes(b"tracked")
        (self.root / "new").write_bytes(b"untracked")
        data = {"head": b"1" * 40 + b"\n", "index": b"100644 object 0\ttracked\0", "names": b"tracked\0new\0deleted\0"}

        def git(argv, *_args, **_kwargs):
            if "rev-parse" in argv:
                return 0, data["head"]
            return 0, data["index"] if "--stage" in argv else data["names"]

        with mock.patch.object(runtime, "command", side_effect=git):
            before = runtime.source_state(self.root, "git", {}, self.deadline)
            self.assertIsNone(before["files"]["deleted"])
            (self.root / "new").write_bytes(b"changed")
            after = runtime.source_state(self.root, "git", {}, self.deadline)
            self.assertNotEqual(before["source_sha256"], after["source_sha256"])
            data["index"] += b"stage-change"
            self.assertNotEqual(after["source_sha256"], runtime.source_state(self.root, "git", {}, self.deadline)["source_sha256"])
            data["head"] = b"2" * 40 + b"\n"
            self.assertNotEqual(after["head"], runtime.source_state(self.root, "git", {}, self.deadline)["head"])
            data["names"] += b"other\0"
            self.assertIn("other", runtime.source_state(self.root, "git", {}, self.deadline)["files"])

    def test_source_rejects_enumeration_and_index_drift_during_snapshot(self):
        for changed in ("head", "index", "names"):
            calls = {"head": 0, "index": 0, "names": 0}

            def git(argv, *_args, **_kwargs):
                key = "head" if "rev-parse" in argv else "index" if "--stage" in argv else "names"
                calls[key] += 1
                values = {"head": b"1" * 40 + b"\n", "index": b"stage", "names": b""}
                value = values[key]
                if key == changed and calls[key] > 1:
                    value = b"2" * 40 + b"\n" if key == "head" else value + b"change"
                return 0, value

            with self.subTest(changed=changed), mock.patch.object(runtime, "command", side_effect=git), self.assertRaises(runtime.Failure):
                runtime.source_state(self.root, "git", {}, self.deadline)


class Identity(unittest.TestCase):
    def test_origin_is_exact_localhost_origin_only(self):
        for value in ("http://localhost:28080", "https://localhost", "http://localhost:1"):
            self.assertEqual(runtime.localhost_origin(value), value)
        for value in ("http://127.0.0.1:28080", "http://localhost/", "http://localhost?", "http://localhost#", "http://user@localhost",
                      "http://localhost/path", "http://localhost:0", "http://localhost:65536", "https://example.org", "http://LOCALHOST",
                      "http://localhost\n", "http://localhost:080", "http://localhost:", None):
            with self.subTest(value=value), self.assertRaises(runtime.Failure):
                runtime.localhost_origin(value)

    def test_discovery_and_all_endpoints_are_exact_origin_before_jwks(self):
        origin = "http://localhost:34567"
        valid = {"issuer": origin, "jwks_uri": origin + "/jwks", "authorization_endpoint": origin + "/authorize", "token_endpoint": origin + "/token"}
        for name in ("issuer", "jwks_uri", "authorization_endpoint", "token_endpoint", "userinfo_endpoint"):
            for endpoint in ("http://127.0.0.1:34567/token", origin + "/token?secret=" + CANARY, "http://evil.invalid/token", origin + "//evil", origin + "/../bad"):
                value = dict(valid, **{name: endpoint})
                client = mock.Mock()
                client.get.return_value = json.dumps(value).encode()
                with self.subTest(name=name, endpoint=endpoint), self.assertRaises(runtime.Failure):
                    runtime.discover(origin, client, runtime.Deadline())
                self.assertEqual(client.get.call_count, 1)
        client = mock.Mock()
        client.get.side_effect = [json.dumps(valid).encode(), b'{"keys":[{"kty":"RSA"}]}']
        self.assertEqual(runtime.discover(origin, client, runtime.Deadline()), valid["jwks_uri"])
        for raw in (b"{}", b'{"keys":[]}', b'{"keys":[1]}', b'null'):
            client.get.side_effect = [json.dumps(valid).encode(), raw]
            with self.assertRaises(runtime.Failure):
                runtime.discover(origin, client, runtime.Deadline())

    def test_http_is_direct_no_redirect_and_bounded_without_real_network(self):
        connection = mock.Mock()
        response = connection.getresponse.return_value
        response.status = 302
        with mock.patch.object(runtime.http.client, "HTTPConnection", return_value=connection) as factory:
            with self.assertRaises(runtime.Failure):
                runtime.LocalHTTP().get("http://localhost:34567/discovery", runtime.Deadline())
            connection.request.assert_called_once()
            self.assertEqual(factory.call_args.args, ("localhost", 34567))
            connection.close.assert_called_once()
        response.status = 200
        response.read1.side_effect = [b"12345"]
        with mock.patch.object(runtime.http.client, "HTTPConnection", return_value=connection), self.assertRaises(runtime.Failure):
            runtime.LocalHTTP().get("http://localhost:34567/jwks", runtime.Deadline(), limit=4)


class Processes(unittest.TestCase):
    def process(self, capture=False):
        child = mock.Mock(pid=987654, stdout=None, returncode=None)
        child.wait.return_value = 0
        patcher = mock.patch.object(runtime.subprocess, "Popen", return_value=child)
        factory = patcher.start()
        self.addCleanup(patcher.stop)
        owned = runtime.OwnedProcess(["current-binary"], "/private", {"ONLY": "value"}, capture=capture)
        return owned, child, factory

    def test_child_streams_discarded_and_no_shell_or_inherited_environment(self):
        owned, child, factory = self.process()
        options = factory.call_args.kwargs
        self.assertEqual(options["stdout"], subprocess.DEVNULL)
        self.assertEqual(options["stderr"], subprocess.DEVNULL)
        self.assertEqual(options["stdin"], subprocess.DEVNULL)
        self.assertEqual(options["env"], {"ONLY": "value"})
        self.assertTrue(options["start_new_session"])
        self.assertNotIn("shell", options)
        with mock.patch.object(owned, "_live_group", return_value=False):
            self.assertEqual(owned.stop(runtime.Deadline()), 0)
        self.assertEqual(owned.stop(runtime.Deadline()), 0)
        child.wait.assert_called_once()

    def test_exit_observation_never_reaps_leader_before_group_cleanup(self):
        owned, child, _ = self.process()
        with mock.patch.object(runtime.os, "waitid", return_value=types.SimpleNamespace(si_status=0, si_code=os.CLD_EXITED)) as waitid:
            self.assertEqual(owned.exit_code(), 0)
            self.assertTrue(waitid.call_args.args[2] & os.WNOWAIT)
            child.poll.assert_not_called()
            child.wait.assert_not_called()

    def test_group_stop_escalation_wait_and_unknown_wait_not_retried(self):
        owned, child, _ = self.process()
        with mock.patch.object(owned, "_live_group", side_effect=[True, False, False]), mock.patch.object(owned, "_signal_group") as send:
            self.assertEqual(owned.stop(runtime.Deadline()), 0)
            send.assert_called_once_with(signal.SIGTERM)
        owned, child, _ = self.process()
        child.wait.side_effect = OSError(CANARY)
        with mock.patch.object(owned, "_live_group", return_value=False), mock.patch.object(owned, "_signal_group") as send:
            with self.assertRaises(runtime.Failure):
                owned.stop(runtime.Deadline())
            with self.assertRaises(runtime.Failure):
                owned.stop(runtime.Deadline())
            send.assert_not_called()
            child.wait.assert_called_once()

    def test_command_always_stops_own_child_on_timeout_cancel_and_failure(self):
        for error in (runtime.Failure("timeout"), KeyboardInterrupt(), OSError(CANARY)):
            child = mock.Mock()
            child.wait_exit.side_effect = error
            with self.subTest(error=type(error).__name__), mock.patch.object(runtime, "OwnedProcess", return_value=child):
                with self.assertRaises(type(error)):
                    runtime.command(["mock"], Path("/"), {}, runtime.Deadline(), 1)
                child.stop.assert_called_once()

    def test_stop_escalation_and_exhausted_deadline_do_not_add_wait_budget(self):
        owned, child, _ = self.process()
        child.wait.return_value = -9
        clock = mock.Mock(return_value=0)
        deadline = runtime.Deadline(100, clock)
        with mock.patch.object(owned, "_live_group", side_effect=[True, True, True, True, False]), \
                mock.patch.object(owned, "_signal_group") as send, \
                mock.patch.object(deadline, "pause", side_effect=lambda *_args, **_kwargs: setattr(clock, "return_value", 11)):
            self.assertEqual(owned.stop(deadline), -9)
            self.assertEqual(send.call_args_list, [mock.call(signal.SIGTERM), mock.call(signal.SIGKILL)])
        owned, child, _ = self.process()
        deadline = runtime.Deadline(100, clock)
        clock.return_value = 200
        with mock.patch.object(owned, "_live_group", return_value=True), mock.patch.object(owned, "_signal_group") as send:
            with self.assertRaises(runtime.Failure):
                owned.stop(deadline)
            self.assertIn(mock.call(signal.SIGKILL), send.call_args_list)
            child.wait.assert_called_once_with(timeout=0)

    def test_launch_cancellation_or_alarm_retains_and_stops_owner_before_raising(self):
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGALRM):
            deadline = runtime.Deadline()
            budget = runtime.SignalBudget(deadline)
            deadline.signals = budget
            child = mock.Mock()

            def launch(*_args, **_kwargs):
                budget._handle(number, None)
                return child

            expected = runtime.Failure if number == signal.SIGALRM else KeyboardInterrupt
            with self.subTest(number=number), mock.patch.object(runtime, "OwnedProcess", side_effect=launch):
                with self.assertRaises(expected):
                    runtime.command(["mock"], Path("/"), {}, deadline, 1)
                child.stop.assert_called_once_with(deadline)
                child.wait_exit.assert_not_called()

    def test_pid_socket_inode_ownership_checks_both_tables_without_reaping(self):
        owned, child, _ = self.process()
        header = "sl local_address rem_address st tx rx tr uid timeout inode\n"
        row = "0: 0100007F:8707 00000000:0000 0A 0:0 00:0 0 0 0 42\n"
        unknown = "1: 00000000000000000000000001000000:8707 0:0 0A 0:0 00:0 0 0 0 99\n"
        entry = mock.Mock()
        with mock.patch.object(owned, "exit_code", return_value=None), mock.patch.object(runtime, "Path") as path, \
                mock.patch.object(runtime.os, "readlink", return_value="socket:[42]"), \
                mock.patch("builtins.open", side_effect=[io.StringIO(header + row), io.StringIO(header), io.StringIO(header + row), io.StringIO(header + unknown)]):
            path.return_value.iterdir.return_value = [entry]
            self.assertTrue(owned.owns_listener(34567))
            self.assertFalse(owned.owns_listener(34567))
            path.assert_called_with("/proc", str(owned.pid), "fd")
        child.poll.assert_not_called()
        child.wait.assert_not_called()

    def test_deadline_is_absolute_and_cleanup_has_no_new_budget(self):
        clock = mock.Mock(return_value=100)
        deadline = runtime.Deadline(100, clock)
        self.assertEqual(deadline.remaining(), 80)
        clock.return_value = 150
        self.assertEqual(deadline.remaining(), 30)
        self.assertEqual(deadline.remaining(3), 3)
        clock.return_value = 181
        with self.assertRaises(runtime.Failure):
            deadline.remaining()
        self.assertEqual(deadline.remaining(cleanup=True), 19)
        clock.return_value = 201
        with self.assertRaises(runtime.Failure):
            deadline.remaining(cleanup=True)

    def test_nested_io_limits_never_reset_outer_deadline(self):
        clock = mock.Mock(return_value=0)
        deadline = runtime.Deadline(100, clock)
        with deadline.limited(5):
            self.assertEqual(deadline.remaining(), 5)
            clock.return_value = 3
            with deadline.limited(10):
                self.assertEqual(deadline.remaining(), 2)
            self.assertEqual(deadline.remaining(), 2)
        self.assertEqual(deadline.remaining(), 77)
        self.assertEqual(deadline.end, 100)

    def test_unknown_listener_is_not_reused_or_killed_random_owned_port(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            with mock.patch.object(runtime.subprocess, "Popen") as launch, mock.patch.object(runtime.os, "killpg") as kill:
                with self.assertRaises(runtime.Failure) as caught:
                    runtime.assert_port_free(listener.getsockname()[1])
                self.assertEqual(caught.exception.reason, "port_in_use")
                launch.assert_not_called()
                kill.assert_not_called()

    def test_readiness_cannot_probe_before_current_pid_owns_listener(self):
        child = mock.Mock()
        child.exit_code.return_value = None
        child.owns_listener.side_effect = [False, True, True]
        client = mock.Mock()
        with mock.patch.object(runtime.time, "sleep"):
            runtime.wait_ready(child, 34567, client, runtime.Deadline())
        self.assertEqual(client.get.call_count, 1)
        self.assertEqual(child.owns_listener.call_count, 3)
        self.assertTrue(client.get.call_args.args[0].startswith("http://127.0.0.1:34567/"))
        child.exit_code.return_value = 1
        client.reset_mock()
        with self.assertRaises(runtime.Failure):
            runtime.wait_ready(child, 34567, client, runtime.Deadline())
        client.get.assert_not_called()


if __name__ == "__main__":
    unittest.main()
