"""Runs a MetricFlow server process over a bundle, for one dbt invocation.

The protocol a server command follows, e.g. metricflow-sql's `metricflow-serve`:

- It's run with `--bundle <directory> --catalog <name>` appended: the bundle it serves, and the
  name of the semantic catalog its objects are in, the dbt project's.
- Once it's listening, it prints a JSON object with the `port` it listens on, and optionally its
  `host`, as a line of stdout, e.g. `{"host": "127.0.0.1", "port": 54321}`. Other lines are
  ignored.
- It exits when its stdin closes. One that doesn't is sent SIGTERM, then SIGKILL; on Windows, it's
  killed with `taskkill`.

The same command converts a legacy MetricFlow semantic manifest, run with
`convert-legacy <manifest> <fragment> --bundle <name> --dialect <dialect>` appended: it writes the
fragment, prints each thing it didn't convert on a line of stdout, and exits. A conversion is
cached, by a key of its input and converter (see `convert_legacy`), so an unchanged project's
parse doesn't run it again.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import queue
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import IO, Any

from dbt_metricflow_sql.client import MetricFlowError

logger = logging.getLogger(__name__)

# The server loads every object of the bundle before it listens.
_START_TIMEOUT_SECONDS = 120
_STOP_TIMEOUT_SECONDS = 10
# How much of the server's log a failure shows.
_LOG_TAIL_LINES = 20
# The server command's subcommand converting a legacy semantic manifest.
_CONVERT_LEGACY = "convert-legacy"
_CONVERT_TIMEOUT_SECONDS = 120
# The conversion's cache, beside the converter's files: its key, and what it didn't convert.
_CONVERT_CACHE = "cache.json"
# Changes when the cache's key or contents do, so an older cache is never read as current.
_CONVERT_CACHE_VERSION = 1
# Windows' counterpart of a new session, for `Popen`'s `creationflags`.
_NEW_PROCESS_GROUP = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0


class ServerProcess:
    """A running server; `url` is where it listens. Raises `MetricFlowError` if it won't start."""

    def __init__(
        self,
        command: list[str],
        bundle: Path,
        catalog: str,
        log: Path,
        cwd: Path,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self._log = log
        log.parent.mkdir(parents=True, exist_ok=True)
        self._log_file = log.open("wb")
        argv = [*command, "--bundle", str(bundle.resolve()), "--catalog", catalog]
        try:
            self._process = subprocess.Popen(
                argv,
                cwd=cwd,
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=self._log_file,
                # Its own process group, so stopping it stops what it runs, e.g. `uv run`'s child.
                start_new_session=sys.platform != "win32",
                creationflags=_NEW_PROCESS_GROUP,
            )
        except OSError as error:
            self._log_file.close()
            raise MetricFlowError(f"couldn't run the server `{' '.join(argv)}`: {error}") from error
        # The address the server prints, or None if its stdout closes first.
        addresses: queue.Queue[dict[str, Any] | None] = queue.Queue()
        assert self._process.stdout is not None
        threading.Thread(
            target=_read_address, args=(self._process.stdout, addresses), daemon=True
        ).start()
        try:
            address = addresses.get(timeout=_START_TIMEOUT_SECONDS)
        except queue.Empty:
            self.stop()
            raise MetricFlowError(
                f"the server didn't start in {_START_TIMEOUT_SECONDS}s{self._log_tail()}"
            ) from None
        if address is None:
            self.stop()
            raise MetricFlowError(
                f"the server exited with {self._process.returncode} before it started"
                f"{self._log_tail()}"
            )
        self.url = f"http://{address.get('host') or '127.0.0.1'}:{address['port']}"

    def stop(self) -> None:
        """Stops the server: closing its stdin, then signalling it if it doesn't exit."""
        process = self._process
        if process.poll() is None:
            assert process.stdin is not None
            try:
                process.stdin.close()
                process.wait(_STOP_TIMEOUT_SECONDS)
            except (OSError, subprocess.TimeoutExpired):
                _kill(process)
        else:
            # Let a failed start's exit code be read.
            process.wait()
        self._log_file.close()

    def _log_tail(self) -> str:
        # Give the process a moment to flush its last words.
        time.sleep(0.1)
        lines = self._log.read_text(errors="replace").splitlines()[-_LOG_TAIL_LINES:]
        if not lines:
            return f" (log: {self._log})"
        return f"; its log, {self._log}, ends:\n" + "\n".join(lines)


def _kill(process: subprocess.Popen[bytes]) -> None:
    """Stops `process` and what it runs, e.g. `uv run`'s child, as it didn't exit by itself."""
    if sys.platform == "win32":
        # Windows has no process group signals: `taskkill /T` stops the process's tree, and `/F`
        # forcibly, as a console-less process can't be asked to exit.
        with contextlib.suppress(OSError, subprocess.TimeoutExpired):
            subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(process.pid)],
                capture_output=True,
                timeout=_STOP_TIMEOUT_SECONDS,
                check=False,
            )
        # Its tree may already be gone, or `taskkill` may not have run: this stops the process.
        process.kill()
        try:
            process.wait(_STOP_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            logger.warning("the server, process %d, didn't stop", process.pid)
        return
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(process.pid, sig)
            process.wait(_STOP_TIMEOUT_SECONDS)
            break
        except ProcessLookupError:
            break
        except subprocess.TimeoutExpired:
            continue


def _read_address(stdout: IO[bytes], addresses: queue.Queue[dict[str, Any] | None]) -> None:
    """Puts the first address `stdout` prints, then reads on, so the server never blocks on a
    full pipe, until it closes; puts None if it closes first."""
    found = False
    for line in stdout:
        if found:
            continue
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if type(message) is dict and type(message.get("port")) is int:
            found = True
            addresses.put(message)
    if not found:
        addresses.put(None)


def convert_legacy(
    server: Callable[[], tuple[list[str], Mapping[str, str] | None]],
    identity: dict[str, Any],
    manifest: dict[str, Any],
    directory: Path,
    bundle: str,
    dialect: str,
    cwd: Path,
    check: Callable[[dict[str, Any]], None],
) -> tuple[dict[str, Any], list[str]]:
    """
    `manifest`, a legacy semantic manifest, as a fragment of `bundle`, and what wasn't converted,
    by the server command's `convert-legacy`, which reads and writes files in `directory`.
    `server` gives that command and the environment to run it in, None for this process's; it's
    called only when the conversion runs. `check` raises for a fragment that isn't valid.

    The result is cached in `directory`, keyed by the manifest, the converter's `identity`, e.g.
    its command and version, `bundle`, `dialect` and the cache's version: while the key matches,
    the last conversion's fragment and lines are reused, and the command isn't run. Only a
    conversion that succeeds, with a valid fragment, is cached. Raises `MetricFlowError` for one
    that fails.
    """
    directory.mkdir(parents=True, exist_ok=True)
    source, target = directory / "semantic_manifest.json", directory / "fragment.json"
    cache = directory / _CONVERT_CACHE
    text = json.dumps(manifest)
    key = _convert_key(text, identity, bundle, dialect)
    cached = _cached_conversion(cache, target, key, check)
    if cached is not None:
        return cached
    cache.unlink(missing_ok=True)
    source.write_text(text)
    target.unlink(missing_ok=True)
    command, env = server()
    argv = [
        *command,
        _CONVERT_LEGACY,
        str(source.resolve()),
        str(target.resolve()),
        "--bundle",
        bundle,
        "--dialect",
        dialect,
    ]
    try:
        result = subprocess.run(
            argv,
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=_CONVERT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise MetricFlowError(f"couldn't run `{' '.join(argv)}`: {error}") from error
    if result.returncode != 0:
        stderr = "\n".join(result.stderr.splitlines()[-_LOG_TAIL_LINES:])
        raise MetricFlowError(
            f"converting the legacy semantics failed with {result.returncode}: {stderr}"
        )
    try:
        fragment = json.loads(target.read_text())
    except (OSError, ValueError) as error:
        raise MetricFlowError(
            f"the legacy semantics' converter wrote no fragment: {error}"
        ) from error
    if type(fragment) is not dict:
        raise MetricFlowError(
            "the legacy semantics' converter wrote a fragment that isn't an object"
        )
    check(fragment)
    unconverted = result.stdout.splitlines()
    cache.write_text(json.dumps({"key": key, "unconverted": unconverted}))
    return fragment, unconverted


def _convert_key(manifest: str, identity: dict[str, Any], bundle: str, dialect: str) -> str:
    """The sha256 of a conversion's input, `manifest` exactly as the converter reads it, and
    everything else its output depends on."""
    key = {
        "version": _CONVERT_CACHE_VERSION,
        "manifest": manifest,
        "converter": identity,
        "bundle": bundle,
        "dialect": dialect,
    }
    return hashlib.sha256(json.dumps(key, sort_keys=True).encode()).hexdigest()


def _cached_conversion(
    cache: Path, target: Path, key: str, check: Callable[[dict[str, Any]], None]
) -> tuple[dict[str, Any], list[str]] | None:
    """The conversion `cache` holds for `key`, with `target`'s fragment; None if there's none,
    or it doesn't parse, or its fragment isn't valid."""
    try:
        cached = json.loads(cache.read_text())
        fragment = json.loads(target.read_text())
    except (OSError, ValueError):
        return None
    if type(cached) is not dict or cached.get("key") != key or type(fragment) is not dict:
        return None
    unconverted = cached.get("unconverted")
    if type(unconverted) is not list or not all(type(line) is str for line in unconverted):
        return None
    try:
        check(fragment)
    except ValueError:
        return None
    return fragment, unconverted
