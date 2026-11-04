#!/usr/bin/env python3
"""Fail-closed local evidence primitives. No platform configuration is inherited.

Linux /proc and unreaped, session-leading children are deliberate requirements:
keeping the leader unreaped prevents PID/PGID reuse until its group is stopped.
Only git metadata is captured, bounded in memory; all other child output is lost.
"""
from __future__ import annotations

import contextlib
import errno
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import selectors
import signal
import socket
import ssl
import stat
import subprocess
import time
from urllib.parse import urlsplit

TOTAL_SECONDS = 1500
CLEANUP_SECONDS = 20
MAX_FILE_BYTES = 64 * 1024 * 1024
MAX_TREE_BYTES = 256 * 1024 * 1024
MAX_FILES = 10000
SAFE_INTEGER = 2**53 - 1


class Failure(Exception):
    """Only static internal reason identifiers may reach the public summary."""

    def __init__(self, reason: str, missing: bool = False):
        super().__init__(reason)
        self.reason = reason
        self.missing = missing


class Deadline:
    def __init__(self, seconds=TOTAL_SECONDS, clock=None):
        self.clock = time.monotonic if clock is None else clock
        self.end = self.clock() + seconds
        self.signals = None
        self.limits = []

    @contextlib.contextmanager
    def launching(self):
        # Defer asynchronous exceptions only until the caller has retained the
        # returned Popen owner. Do not mask signals in the exec'd child.
        budget = self.signals
        if budget is not None:
            budget.deferring += 1
        try:
            yield
        finally:
            if budget is not None:
                budget.deferring -= 1
                if budget.alarmed:
                    raise Failure("timeout")
                if budget.interrupted and not budget.cleaning:
                    raise KeyboardInterrupt

    @contextlib.contextmanager
    def limited(self, cap):
        # A smaller absolute I/O cap never extends/restarts the outer deadline.
        self.limits.append(self.clock() + self.remaining(cap))
        try:
            if self.signals is not None:
                self.signals.arm()
            yield
        finally:
            self.limits.pop()
            if self.signals is not None and not self.signals.alarmed:
                self.signals.arm()

    def remaining(self, cap=None, *, cleanup=False):
        now = self.clock()
        end = self.end - (0 if cleanup else CLEANUP_SECONDS)
        if self.limits:
            end = min(end, *self.limits)
        value = end - now
        if value <= 0:
            raise Failure("timeout")
        return min(value, cap) if cap is not None else value

    def pause(self, seconds, *, cleanup=False):
        time.sleep(min(seconds, self.remaining(cleanup=cleanup)))


class SignalBudget:
    """One absolute budget, including blocking I/O and final cleanup.

    The work alarm leaves a cleanup reservation, not a second overall deadline.
    Repeated cancellation during cleanup is remembered rather than interrupting
    stop/wait. No production API or browser timeout is changed.
    """

    def __init__(self, deadline):
        self.deadline = deadline
        self.cleaning = False
        self.interrupted = False
        self.previous = {}
        self.deferring = 0
        self.alarmed = False

    def __enter__(self):
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGALRM):
            self.previous[number] = signal.getsignal(number)
            signal.signal(number, self._handle)
        self.arm()
        self.deadline.signals = self
        return self

    def arm(self):
        signal.setitimer(signal.ITIMER_REAL, self.deadline.remaining(cleanup=self.cleaning))

    def _handle(self, number, _frame):
        if number == signal.SIGALRM:
            self.alarmed = True
            if not self.deferring:
                raise Failure("timeout")
            return
        self.interrupted = True
        if not self.cleaning and not self.deferring:
            raise KeyboardInterrupt

    def cleanup(self):
        self.cleaning = True
        self.alarmed = False
        self.arm()

    def __exit__(self, *_args):
        signal.setitimer(signal.ITIMER_REAL, 0)
        for number, handler in self.previous.items():
            signal.signal(number, handler)
        self.deadline.signals = None


def relative_parts(value):
    if (not isinstance(value, str) or not value or value.startswith("/")
            or "\\" in value or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise Failure("unsafe_path")
    parts = value.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise Failure("unsafe_path")
    return parts


def absolute_path(value):
    if not isinstance(value, str) or not value.startswith("/") or value == "/":
        raise Failure("invalid_output", True)
    try:
        relative_parts(value[1:])
    except Failure:
        raise Failure("invalid_output", True) from None
    return Path(value)


def _identity(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


class Directory:
    """Pinned directory opened without following any ancestor or leaf link."""

    def __init__(self, path):
        self.path = Path(path)
        if not self.path.is_absolute():
            raise Failure("unsafe_path")
        parts = relative_parts(str(self.path)[1:]) if self.path != Path("/") else []
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NONBLOCK
        fd = os.open("/", flags)
        try:
            for part in parts:
                child = os.open(part, flags, dir_fd=fd)
                old, fd = fd, child
                os.close(old)  # Never retry a possibly consumed descriptor.
        except BaseException:
            os.close(fd)
            raise
        self.fd = fd
        self.info = os.fstat(fd)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        fd, self.fd = self.fd, -1
        os.close(fd)  # A close error is an unknown result, never ignored/retried.

    def verify(self):
        with Directory(self.path) as current:
            if (current.info.st_dev, current.info.st_ino) != (self.info.st_dev, self.info.st_ino):
                raise Failure("file_drift")

    def child(self, relative):
        relative_parts(relative)
        self.verify()
        return Directory(self.path / relative)

    def mkdir(self, name):
        if len(relative_parts(name)) != 1:
            raise Failure("unsafe_path")
        self.verify()
        os.mkdir(name, 0o700, dir_fd=self.fd)
        with self.child(name) as child:
            if child.info.st_uid != os.geteuid() or child.info.st_mode & 0o077:
                raise Failure("unsafe_output")
        os.fsync(self.fd)

    def read(self, relative, deadline, *, limit=MAX_FILE_BYTES, collect=False):
        parts = relative_parts(relative)
        with self.child("/".join(parts[:-1])) if len(parts) > 1 else contextlib.nullcontext(self) as parent:
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            fd = os.open(parts[-1], flags, dir_fd=parent.fd)
            try:
                before = os.fstat(fd)
                if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
                        or before.st_uid != os.geteuid() or before.st_size > limit):
                    raise Failure("unsafe_file")
                digest, count, chunks = hashlib.sha256(), 0, []
                while True:
                    deadline.remaining()
                    chunk = os.read(fd, min(65536, limit + 1 - count))
                    if not chunk:
                        break
                    count += len(chunk)
                    if count > limit:
                        raise Failure("file_too_large")
                    digest.update(chunk)
                    if collect:
                        chunks.append(chunk)
                after = os.fstat(fd)
                linked = os.stat(parts[-1], dir_fd=parent.fd, follow_symlinks=False)
                if count != before.st_size or _identity(before) != _identity(after) or _identity(after) != _identity(linked):
                    raise Failure("file_drift")
                parent.verify()
                self.verify()
                return {"sha256": digest.hexdigest(), "bytes": count}, b"".join(chunks), before
            finally:
                os.close(fd)

    def write_json(self, name, value):
        if len(relative_parts(name)) != 1:
            raise Failure("unsafe_path")
        self.verify()
        raw = (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=self.fd)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_mode & 0o077:
                raise Failure("unsafe_file")
            view = memoryview(raw)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise Failure("write_failed")
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.fsync(self.fd)
        self.verify()


def check_output(path, repo):
    if path == repo or repo in path.parents:
        raise Failure("invalid_output", True)
    try:
        with Directory(path.parent) as parent:
            try:
                os.stat(path.name, dir_fd=parent.fd, follow_symlinks=False)
            except FileNotFoundError:
                return
    except OSError:
        raise Failure("invalid_output", True) from None
    raise Failure("output_exists", True)


def create_output(path, repo):
    check_output(path, repo)
    with Directory(path.parent) as parent:
        parent.mkdir(path.name)
    return Directory(path)


def tree_files(directory, deadline):
    result, total = {}, 0

    def walk(current, prefix):
        nonlocal total
        before = os.fstat(current.fd)
        names = sorted(os.listdir(current.fd))
        for name in names:
            deadline.remaining()
            relative_parts(name)
            info = os.stat(name, dir_fd=current.fd, follow_symlinks=False)
            relative = prefix + name
            if stat.S_ISDIR(info.st_mode):
                with current.child(name) as child:
                    walk(child, relative + "/")
            else:
                item, _, _ = current.read(name, deadline)
                result[relative] = item
                total += item["bytes"]
                if len(result) > MAX_FILES or total > MAX_TREE_BYTES:
                    raise Failure("tree_too_large")
        if _identity(before) != _identity(os.fstat(current.fd)) or names != sorted(os.listdir(current.fd)):
            raise Failure("file_drift")
        current.verify()

    walk(directory, "")
    if not result or "index.html" not in result or result["index.html"]["bytes"] == 0:
        raise Failure("invalid_artifact")
    return result


def strict_json(raw):
    def pairs(items):
        value = {}
        for key, item in items:
            if key in value:
                raise Failure("invalid_json")
            value[key] = item
        return value

    def constant(_value):
        raise Failure("invalid_json")

    try:
        return json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)
    except (ValueError, UnicodeError, RecursionError):
        raise Failure("invalid_json") from None


def validate_manifest(out, source_sha256, deadline):
    _, raw, _ = out.read("web-production-manifest.json", deadline, limit=4 * 1024 * 1024, collect=True)
    value = strict_json(raw)
    if (type(value) is not dict or set(value) != {"schema_version", "source_sha256", "files"}
            or type(value["schema_version"]) is not int or value["schema_version"] != 1
            or value["source_sha256"] != source_sha256 or type(value["files"]) is not dict):
        raise Failure("invalid_manifest")
    for name, item in value["files"].items():
        relative_parts(name)
        if (type(item) is not dict or set(item) != {"sha256", "bytes"}
                or not isinstance(item["sha256"], str) or not re.fullmatch(r"[0-9a-f]{64}", item["sha256"])
                or type(item["bytes"]) is not int or not 0 <= item["bytes"] <= SAFE_INTEGER):
            raise Failure("invalid_manifest")
    with out.child("web-production") as dist:
        if tree_files(dist, deadline) != value["files"]:
            raise Failure("artifact_drift")
    return value


def localhost_origin(value):
    try:
        parsed = urlsplit(value)
        port = parsed.port
        if (not isinstance(value, str) or any(ord(c) <= 32 or ord(c) == 127 for c in value)
                or value != parsed.scheme + "://" + parsed.netloc
                or parsed.scheme not in ("http", "https") or parsed.hostname != "localhost"
                or parsed.username is not None or parsed.password is not None
                or parsed.path or parsed.query or parsed.fragment
                or "?" in value or "#" in value or parsed.netloc != "localhost" + (":" + str(port) if port is not None else "")
                or port is not None and not 1 <= port <= 65535):
            raise ValueError
    except (ValueError, TypeError, AttributeError):
        raise Failure("invalid_idp", True) from None
    return value


def same_origin_endpoint(value, origin):
    try:
        parsed, base = urlsplit(value), urlsplit(origin)
        if (not isinstance(value, str) or any(ord(c) <= 32 or ord(c) == 127 for c in value)
                or parsed.scheme != base.scheme or parsed.netloc != base.netloc
                or parsed.username is not None or parsed.password is not None
                or parsed.query or parsed.fragment or "?" in value or "#" in value
                or not parsed.path.startswith("/") or parsed.path.startswith("//")
                or "\\" in parsed.path or "%" in parsed.path):
            raise ValueError
        relative_parts(parsed.path[1:])
    except (ValueError, TypeError, AttributeError):
        raise Failure("invalid_identity") from None
    return value


class LocalHTTP:
    """Direct HTTP(S), never urllib proxies or redirects. Bounded actual bytes.

    SignalBudget additionally bounds header parsing and slow-drip responses by
    the same overall absolute deadline. TLS retains localhost SNI verification.
    """

    def get(self, url, deadline, limit=65536, timeout=5):
        parsed = urlsplit(url)
        if parsed.hostname not in ("localhost", "127.0.0.1") or parsed.scheme not in ("http", "https"):
            raise Failure("invalid_identity")
        with deadline.limited(timeout):
            cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
            options = {"context": ssl.create_default_context()} if parsed.scheme == "https" else {}
            connection = cls(parsed.hostname, parsed.port, timeout=deadline.remaining(), **options)
            try:
                connection.request("GET", parsed.path or "/", headers={"Accept": "application/json", "Connection": "close"})
                response = connection.getresponse()
                if response.status != 200:  # Includes every redirect; never follow Location.
                    raise Failure("http_failed")
                raw = bytearray()
                while True:
                    if connection.sock is not None:
                        connection.sock.settimeout(deadline.remaining())
                    chunk = response.read1(min(8192, limit + 1 - len(raw)))
                    if not chunk:
                        break
                    raw.extend(chunk)
                    if len(raw) > limit:
                        raise Failure("response_too_large")
                deadline.remaining()
                return bytes(raw)
            finally:
                connection.close()


def discover(origin, client, deadline):
    value = strict_json(client.get(origin + "/.well-known/openid-configuration", deadline))
    if type(value) is not dict or value.get("issuer") != origin:
        raise Failure("invalid_identity")
    for name in ("jwks_uri", "authorization_endpoint", "token_endpoint"):
        same_origin_endpoint(value.get(name), origin)
    # Also validate optional OIDC endpoints, not just the three consumed ones.
    for name, endpoint in value.items():
        if name.endswith("_endpoint") and endpoint is not None:
            same_origin_endpoint(endpoint, origin)
    jwks = strict_json(client.get(value["jwks_uri"], deadline))
    if type(jwks) is not dict or type(jwks.get("keys")) is not list or not jwks["keys"] or any(type(key) is not dict for key in jwks["keys"]):
        raise Failure("invalid_identity")
    return value["jwks_uri"]


def assert_port_free(port):
    for family, host in ((socket.AF_INET, "127.0.0.1"), (socket.AF_INET6, "::1")):
        try:
            with socket.socket(family, socket.SOCK_STREAM) as probe:
                if family == socket.AF_INET6:
                    probe.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
                probe.bind((host, port))
        except OSError as error:
            if family == socket.AF_INET6 and error.errno in (errno.EAFNOSUPPORT, errno.EADDRNOTAVAIL):
                continue
            raise Failure("port_in_use") from None


class OwnedProcess:
    """A new session, retained zombie leader, and Linux waitid(WNOWAIT).

    No poll()/wait() reaps the session leader before group cleanup. Consequently
    its numeric PGID cannot be recycled while killpg is used. Never signal an
    observed listener PID or discover/kill a pre-existing service.
    """

    def __init__(self, argv, cwd, env, *, capture=False):
        self.process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                        stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                                        stderr=subprocess.DEVNULL, start_new_session=True)
        self.pid = self.process.pid
        self.closed = False
        self.stop_failed = False
        self.stopped_code = None

    def exit_code(self):
        info = os.waitid(os.P_PID, self.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        if info is None:
            return None
        return info.si_status if info.si_code == os.CLD_EXITED else -info.si_status

    def wait_exit(self, deadline, cap, capture_limit=0):
        until = deadline.clock() + deadline.remaining(cap)
        raw = bytearray()
        selector = selectors.DefaultSelector()
        pipe = self.process.stdout
        try:
            if pipe is not None:
                os.set_blocking(pipe.fileno(), False)
                selector.register(pipe, selectors.EVENT_READ)
            while True:
                left = min(deadline.remaining(), until - deadline.clock())
                if left <= 0:
                    raise Failure("timeout")
                if pipe is not None:
                    for key, _ in selector.select(min(left, 0.05)):
                        chunk = os.read(key.fd, 65536)
                        raw.extend(chunk)
                        if len(raw) > capture_limit:
                            raise Failure("metadata_too_large")
                        if not chunk:
                            selector.unregister(pipe)
                            pipe = None
                code = self.exit_code()
                if code is not None and pipe is None:
                    return code, bytes(raw)
                if pipe is None:
                    deadline.pause(min(left, 0.05))
        finally:
            selector.close()

    def _live_group(self):
        # The unreaped leader pins this session ID even after exit.
        for entry in Path("/proc").iterdir():
            if not entry.name.isdecimal():
                continue
            try:
                text = (entry / "stat").read_text()
                fields = text[text.rindex(")") + 2:].split()
                if int(fields[2]) == self.pid and int(fields[3]) == self.pid and fields[0] not in ("Z", "X"):
                    return True
            except FileNotFoundError:
                continue
        return False

    def _signal_group(self, number):
        try:
            os.killpg(self.pid, number)
        except ProcessLookupError:
            pass

    def stop(self, deadline):
        if self.closed:
            if self.stop_failed:
                raise Failure("stop_failed")
            return self.stopped_code
        self.closed = True  # Unknown stop/close outcomes are not blindly retried.
        wait_started = False
        try:
            if self._live_group():
                self._signal_group(signal.SIGTERM)
                until = deadline.clock() + min(10, deadline.remaining(cleanup=True) / 2)
                while self._live_group() and deadline.clock() < until:
                    deadline.pause(0.05, cleanup=True)
                if self._live_group():
                    self._signal_group(signal.SIGKILL)
                    while self._live_group():
                        deadline.pause(0.05, cleanup=True)
            timeout = deadline.remaining(cleanup=True)
            wait_started = True
            self.stopped_code = self.process.wait(timeout=timeout)
        except BaseException:
            self.stop_failed = True
            # Best effort signal without adding a new wait budget. Leader has
            # not yet been reaped on any failure preceding wait().
            if not wait_started:
                try:
                    self._signal_group(signal.SIGKILL)
                    self.process.wait(timeout=0)
                except BaseException:
                    pass
            raise Failure("stop_failed") from None
        finally:
            if self.process.stdout is not None:
                try:
                    self.process.stdout.close()
                except OSError:
                    self.stop_failed = True
                    raise Failure("stop_failed") from None
        return self.stopped_code

    def owns_listener(self, port):
        if self.exit_code() is not None:
            return False
        inodes = set()
        for entry in Path("/proc", str(self.pid), "fd").iterdir():
            try:
                value = os.readlink(entry)
                if value.startswith("socket:["):
                    inodes.add(value[8:-1])
            except FileNotFoundError:
                continue
        found = False
        for table in ("tcp", "tcp6"):
            with open("/proc/net/" + table, encoding="ascii") as handle:
                for line in handle:
                    fields = line.split()
                    if len(fields) > 9 and fields[3] == "0A" and fields[1].split(":")[-1] == format(port, "04X"):
                        if fields[9] not in inodes:
                            return False
                        if table == "tcp" and fields[1] == "0100007F:" + format(port, "04X"):
                            found = True
        return found and self.exit_code() is None


def command(argv, cwd, env, deadline, cap, *, capture_limit=0):
    deadline.remaining()
    child = None
    try:
        with deadline.launching():
            child = OwnedProcess(argv, cwd, env, capture=bool(capture_limit))
        return child.wait_exit(deadline, cap, capture_limit)
    finally:
        if child is not None:
            child.stop(deadline)


def source_state(repo, git, env, deadline):
    def metadata(args):
        code, raw = command([git, "-c", "core.fsmonitor=false", "-c", "core.untrackedCache=false", *args],
                            repo, env, deadline, 30, capture_limit=16 * 1024 * 1024)
        if code != 0:
            raise Failure("source_unavailable")
        return raw

    head = metadata(["rev-parse", "--verify", "HEAD"]).strip().decode("ascii")
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head):
        raise Failure("source_unavailable")
    index = metadata(["ls-files", "--stage", "-z"])
    names = metadata(["ls-files", "--cached", "--others", "--exclude-standard", "-z"]).split(b"\0")
    files, total = {}, 0
    with Directory(repo) as root:
        for name in sorted(set(names) - {b""}):
            deadline.remaining()
            relative = name.decode("utf-8", "strict")
            relative_parts(relative)
            try:
                item, _, info = root.read(relative, deadline)
                item["mode"] = stat.S_IMODE(info.st_mode)
                total += item["bytes"]
                files[relative] = item
            except FileNotFoundError:
                files[relative] = None  # Bind intentional tracked deletions too.
            if len(files) > MAX_FILES or total > MAX_TREE_BYTES:
                raise Failure("tree_too_large")
    # Bind enumeration and index/HEAD on both sides of the actual byte reads.
    if (metadata(["rev-parse", "--verify", "HEAD"]).strip().decode("ascii") != head
            or metadata(["ls-files", "--stage", "-z"]) != index
            or set(metadata(["ls-files", "--cached", "--others", "--exclude-standard", "-z"]).split(b"\0")) != set(names)):
        raise Failure("source_drift")
    value = {"head": head, "index_sha256": hashlib.sha256(index).hexdigest(), "files": files}
    value["source_sha256"] = hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return value


def wait_ready(child, port, client, deadline):
    until = deadline.clock() + deadline.remaining(30)
    while deadline.clock() < until:
        deadline.remaining()
        if child.exit_code() is not None:
            raise Failure("api_exited")
        if child.owns_listener(port):
            try:
                client.get("http://127.0.0.1:" + str(port) + "/readyz", deadline, limit=4096, timeout=min(2, until - deadline.clock()))
                if child.owns_listener(port):
                    return
            except (OSError, http.client.HTTPException):
                pass
            except Failure as error:
                if error.reason != "http_failed":
                    raise
        left = until - deadline.clock()
        if left > 0:
            deadline.pause(min(0.25, left))
    raise Failure("api_not_ready")
