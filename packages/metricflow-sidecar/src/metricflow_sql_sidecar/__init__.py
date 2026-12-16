"""metricflow-sql's `metricflow-serve`, as an executable that needs no Python environment.

Each wheel carries the executable for its platform, which embeds its own CPython and
metricflow-sql (see `hatch_build.py`), e.g. for dbt-metricflow-sql to run in dbt's environment,
whatever its Python.

The executable is a scie. Its launcher, scie-jump, finds its own file through `/proc/self/exe` on
Linux, so it can't start where `/proc` isn't mounted, as in some sandboxed environments.
On Linux, `server_command` runs the scie's payload without its launcher, and works there too.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import logging
import os
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import zlib
from collections.abc import Generator, Iterator, Mapping
from pathlib import Path
from typing import IO, Any, NamedTuple

logger = logging.getLogger(__name__)

# The zip end of central directory record's signature, and its size without the comment. The lift
# manifest follows the record of a scie's last file, a zip.
_EOCD_SIGNATURE = b"PK\x05\x06"
_EOCD_SIZE = 22
_TAIL_SCAN = _EOCD_SIZE + 0xFFFF + 64 * 1024
_CHUNK = 1024 * 1024
# In the cache's directory for this executable: its unpacked payload, and its PEX's own unpack.
_PAYLOAD = "payload"
_PEX_ROOT = "pex"
# Locked while one process unpacks or repairs the install.
_LOCK = "payload.lock"
# The only boot command this runs: the configure binding's CPython with its PEX. Another might need
# what the launcher does.
_BOOT_EXE = "{scie.bindings.configure:PYTHON}"
_BOOT_ARGS = ["{scie.bindings.configure:PEX}"]
# The boot command's variables, each only as pex sets it. Running the PEX as a file makes each
# unneeded: `PEX_VENV` is removed anyway, the PEX finds its own entry point, and with `__PEX_EXE__`
# unset it never runs itself again through the launcher.
_BOOT_ENV: dict[str, str | None] = {
    "=PEX_VENV": None,
    "=__PEX_ENTRY_POINT__": "{scie.bindings.configure:PEX}",
    "=__PEX_EXE__": "{scie}",
}
# How old a partial unpack is before another process takes it for one that was interrupted.
_STALE_PARTIAL = 60 * 60
# Only Linux's launcher needs `/proc`; elsewhere the launcher runs the scie, as it always has.
_UNPACKS = sys.platform.startswith("linux")
# What a manifest or a payload that isn't as expected raises while it's read.
_MALFORMED = (KeyError, TypeError, IndexError, tarfile.TarError, EOFError, zlib.error)
# How long the unpacked CPython has to start when a repair checks it.
_START_CHECK_SECONDS = 30


def server_path() -> Path:
    """The `metricflow-serve` executable, or FileNotFoundError if this install has none."""
    name = "metricflow-serve.exe" if sys.platform == "win32" else "metricflow-serve"
    path = Path(__file__).parent / "bin" / name
    if not path.is_file():
        raise FileNotFoundError(f"metricflow-sql-sidecar has no `{name}` at {path}")
    return path


class ServerCommand(NamedTuple):
    """A command that runs the server, and the whole environment to run it in."""

    argv: list[str]
    env: dict[str, str]


def server_command(
    cache: Path | None = None, environ: Mapping[str, str] | None = None
) -> ServerCommand:
    """
    The command that runs `metricflow-serve`, and the environment to run it in. On Linux, without
    its scie launcher, and so without `/proc`: the scie's CPython and PEX, unpacked on first use
    into `cache`, else the user's cache directory, in `environ`, else this process's, without the
    variables that configure Python or a PEX, as the scie's own boot binding removes them: a stray
    `PEX_MODULE` or `PYTHONPATH` would run something else. Elsewhere, the executable itself, in
    `environ` as it is.
    Each file is checked against the scie's manifest as it's unpacked. A later call checks only
    that the files it runs exist; `repair_server` checks an install that fails to run.
    FileNotFoundError if this install has no executable; ValueError if it isn't a scie this can
    run; OSError if unpacking it fails.
    """
    scie = server_path()
    if not _UNPACKS:
        return ServerCommand(argv=[str(scie)], env=dict(os.environ if environ is None else environ))
    directory = _install_dir(scie, cache)
    payload = directory / _PAYLOAD
    try:
        argv = _command(scie, payload)
        if not _installed(argv):
            _unpack_once(scie, directory, payload, argv)
    except _MALFORMED as error:
        raise ValueError(f"{scie} isn't a scie this can run: {error!r}") from error
    return ServerCommand(
        argv=argv,
        env=_isolated(os.environ if environ is None else environ, directory / _PEX_ROOT),
    )


def repair_server(cache: Path | None = None) -> bool:
    """
    After `server_command`'s command fails to run: on Linux, checks its install, and unpacks it
    again if it's damaged, e.g. a PEX cut short. True if it did, so the command is worth running
    once more; False if the install is intact, and so isn't why it failed, and outside Linux,
    where the launcher repairs its own unpack. It checks under the install's lock, so a repair
    another process made meanwhile is kept. Raises as `server_command` does.
    """
    if not _UNPACKS:
        return False
    scie = server_path()
    directory = _install_dir(scie, cache)
    payload = directory / _PAYLOAD
    try:
        argv = _command(scie, payload)
        directory.mkdir(parents=True, exist_ok=True)
        with _locked(directory / _LOCK):
            if _intact(scie, argv, directory / _PEX_ROOT):
                return False
            logger.debug("unpacking %s again: its install at %s is damaged", scie, directory)
            shutil.rmtree(directory / _PEX_ROOT, ignore_errors=True)
            _unpack_locked(scie, directory, payload, argv)
    except _MALFORMED as error:
        raise ValueError(f"{scie} isn't a scie this can run: {error!r}") from error
    return True


def _install_dir(scie: Path, cache: Path | None) -> Path:
    """
    The install's directory, made absolute: the command runs from another directory, e.g. the
    project's, where a relative path would find nothing.
    """
    return (cache or _cache_dir()).absolute() / _install_key(scie)


def _intact(scie: Path, argv: list[str], pex_root: Path) -> bool:
    """
    Whether the install runs: its PEX matches the scie's manifest, and its CPython starts. The
    PEX is the one file kept as the manifest lists it; CPython is checked by running it.
    """
    python, pex = (Path(word) for word in argv)
    manifest, _ = _manifest(scie)
    (expected,) = (file for file in _files(manifest) if _placeholder(file) == pex.name)
    try:
        with pex.open("rb") as file:
            reader = _Hashing(file, expected["size"] + 1)
            for _ in reader.chunks():
                pass
    except OSError:
        return False
    if reader.size != expected["size"] or reader.hexdigest() != expected["hash"]:
        return False
    try:
        started = subprocess.run(
            [str(python), "-I", "-S", "-c", ""],
            env=_isolated(os.environ, pex_root),
            capture_output=True,
            timeout=_START_CHECK_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return started.returncode == 0


def _installed(argv: list[str]) -> bool:
    return all(Path(word).is_file() for word in argv)


def _unpack_once(scie: Path, directory: Path, payload: Path, argv: list[str]) -> None:
    """
    Unpacks into `payload` under the install's lock, unless another process did first: it checks
    again once it holds the lock, so it never replaces another process's install.
    """
    directory.mkdir(parents=True, exist_ok=True)
    with _locked(directory / _LOCK):
        if not _installed(argv):
            _unpack_locked(scie, directory, payload, argv)


@contextlib.contextmanager
def _locked(path: Path) -> Generator[None, None, None]:
    """
    An exclusive lock on `path`, so one process at a time unpacks or repairs the install, even
    across containers sharing the cache. Where the file system can't lock, as some network file
    systems can't, installs aren't coordinated.
    """
    with path.open("a+b") as file:
        try:
            if sys.platform != "win32":  # Windows never unpacks, so never gets here
                import fcntl  # noqa: PLC0415, not on Windows

                fcntl.flock(file, fcntl.LOCK_EX)
        except OSError:
            logger.debug("can't lock %s: unpacking without coordination", path, exc_info=True)
        yield


def _unpack_locked(scie: Path, directory: Path, payload: Path, argv: list[str]) -> None:
    """Unpacks into a partial directory, then renames it, so no process runs a partial payload."""
    _remove_stale_partials(directory)
    partial = Path(tempfile.mkdtemp(prefix=f"{_PAYLOAD}.", suffix=".partial", dir=directory))
    try:
        with contextlib.suppress(OSError):
            payload.rename(partial / "damaged")
        unpacking = partial / _PAYLOAD
        unpacking.mkdir()
        _unpack(scie, unpacking)
        unpacking.rename(payload)
    except OSError:
        if not _installed(argv):
            raise
    finally:
        shutil.rmtree(partial, ignore_errors=True)
    missing = next((word for word in argv if not Path(word).is_file()), None)
    if missing is not None:
        raise ValueError(f"{scie}'s payload has no `{Path(missing).relative_to(payload)}`")


def _remove_stale_partials(directory: Path) -> None:
    """Removes partial unpacks that an interrupted process left behind."""
    cutoff = time.time() - _STALE_PARTIAL
    for entry in directory.glob("*.partial"):
        try:
            stale = entry.stat().st_mtime < cutoff
        except OSError:
            continue
        if stale:
            shutil.rmtree(entry, ignore_errors=True)


def _isolated(environ: Mapping[str, str], pex_root: Path) -> dict[str, str]:
    env = {
        name: value
        for name, value in environ.items()
        if not name.upper().startswith(("PEX_", "__PEX_", "PYTHON"))
    }
    env["PEX_ROOT"] = str(pex_root)
    return env


def _cache_dir() -> Path:
    """
    Where to unpack: under `SCIE_BASE`, where a user points a scie's own unpack, e.g. away from a
    read-only cache; else in the user's cache directory; else, without a home directory, as in a
    chroot without HOME or a user entry, in a directory of the user's own in the temporary
    directory.
    """
    if os.environ.get("SCIE_BASE"):
        return Path(os.environ["SCIE_BASE"]) / "metricflow-sql-sidecar"
    try:
        home = Path.home()
    except (RuntimeError, KeyError):
        home = None
    if sys.platform == "win32":
        base = os.environ.get("LOCALAPPDATA") or (home and home / "AppData" / "Local")
    elif sys.platform == "darwin":
        base = home and home / "Library" / "Caches"
    else:
        base = os.environ.get("XDG_CACHE_HOME") or (home and home / ".cache")
    if base:
        return Path(base) / "metricflow-sql-sidecar"
    return _private_temporary_directory()


def _private_temporary_directory() -> Path:
    """
    A directory in the temporary directory that only this user can write to, or OSError. Other
    users can write to the temporary directory itself, and what's unpacked is run without being
    checked again, so another user's files there mustn't be taken for an install. Windows gives
    each user a temporary directory of their own.
    """
    temporary = Path(tempfile.gettempdir())
    if sys.platform == "win32":
        return temporary / "metricflow-sql-sidecar"
    uid = os.getuid()
    directory = temporary / f"metricflow-sql-sidecar-{uid}"
    with contextlib.suppress(FileExistsError):
        directory.mkdir(mode=0o700)
    status = directory.lstat()
    if (
        not stat.S_ISDIR(status.st_mode)
        or status.st_uid != uid
        or status.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
    ):
        raise OSError(f"{directory} isn't a directory that only this user can write to")
    return directory


def _install_key(scie: Path) -> str:
    """
    A directory name for this executable: of its path, size and modification time, so another
    install or version never reuses this one's unpack. Its contents are checked on unpacking.
    """
    stat = scie.stat()
    key = f"{scie.resolve()}\0{stat.st_size}\0{stat.st_mtime_ns}"
    return hashlib.sha256(key.encode()).hexdigest()[:16]


def _command(scie: Path, payload: Path) -> list[str]:
    """
    The configure binding's CPython and PEX, in `payload`. The binding's script, other arguments
    and environment only find these two files.
    """
    manifest, _ = _manifest(scie)
    boot = manifest["scie"]["lift"]["boot"]
    command = boot["commands"][""]
    if command["exe"] != _BOOT_EXE or command.get("args") != _BOOT_ARGS:
        raise ValueError(
            f"{scie}'s boot command is `{command['exe']}` with {command.get('args')}, not "
            f"`{_BOOT_EXE}` with {_BOOT_ARGS}"
        )
    env = command.get("env")
    env = {} if env is None else env
    if not isinstance(env, dict):
        raise ValueError(f"{scie}'s boot command's `env` is {env!r}")
    for name, value in env.items():
        if name not in _BOOT_ENV or value != _BOOT_ENV[name]:
            raise ValueError(
                f"{scie}'s boot command sets `{name}` to {value!r}, which running it without its "
                "launcher doesn't"
            )
    binding = boot["bindings"]["configure"]
    files = _files(manifest)
    archives = {_placeholder(file) for file in files if file.get("type") == "tar.gz"}
    blobs = {_placeholder(file) for file in files if file.get("type", "blob") == "blob"}
    executable, argument = binding["exe"], binding["args"][0]
    head, slash, path = executable.partition("/")
    archive, parts, pex = _named(head), path.split("/"), _named(argument)
    if not slash or archive is None or archive not in archives or not all(map(_component, parts)):
        raise ValueError(
            f"the `configure` binding runs `{executable}`, not a file of the scie's CPython"
        )
    if pex is None or pex not in blobs:
        raise ValueError(f"the `configure` binding's PEX is `{argument}`, not a file of the scie")
    return [str(payload.joinpath(archive, *parts)), str(payload / pex)]


def _named(word: str) -> str | None:
    """The placeholder that is all of `word`, e.g. `pex` of `{pex}`, else None."""
    if word.startswith("{") and word.endswith("}"):
        return word[1:-1]
    return None


def _component(name: str) -> bool:
    """
    Whether `name` is one plain component of a path, which joined to a directory stays in it, and
    which Windows doesn't take for another name, as it does `a.` for `a`.
    """
    return (
        name not in ("", ".", "..")
        and not any(char in name for char in "/\\:\0")
        and not name.endswith((".", " "))
    )


def _unpack(scie: Path, directory: Path) -> None:
    """Writes the scie's payload into `directory`, checking each file's SHA-256."""
    manifest, zip_end = _manifest(scie)
    jump_size = manifest["scie"]["jump"]["size"]
    files = _files(manifest)
    end = jump_size + sum(file["size"] for file in files)
    if end != zip_end:
        raise ValueError(f"{scie}'s files end at byte {end}, not at its zip's end, {zip_end}")
    with scie.open("rb") as source:
        source.seek(jump_size)
        for file in files:
            reader = _Hashing(source, file["size"])
            path = directory / _placeholder(file)
            if file.get("type") == "tar.gz":
                with tarfile.open(fileobj=reader, mode="r|gz") as archive:
                    # Its files are written before its hash is known, so none may land outside
                    # `path`: the data filter refuses them, else, on a Python without it, this.
                    if hasattr(tarfile, "data_filter"):
                        archive.extractall(path, filter="data")
                    else:
                        archive.extractall(path, members=_inside(archive, path))
                reader.drain()
            else:
                with path.open("wb") as out:
                    for chunk in reader.chunks():
                        out.write(chunk)
                if file.get("executable"):
                    path.chmod(0o755)
            if reader.size != file["size"] or reader.hexdigest() != file["hash"]:
                raise ValueError(
                    f"`{file['name']}` is {reader.size} bytes with SHA-256 {reader.hexdigest()}, "
                    f"not {file['size']} bytes with {file['hash']}"
                )


def _inside(archive: tarfile.TarFile, path: Path) -> Iterator[tarfile.TarInfo]:
    """`archive`'s members, or ValueError for one, or a link, that would be outside `path`."""
    root = path.resolve()
    for member in archive:
        target = (root / member.name).resolve()
        if member.issym():
            linked = (target.parent / member.linkname).resolve()
        elif member.islnk():
            linked = (root / member.linkname).resolve()
        else:
            linked = target
        for where in (target, linked):
            if where != root and root not in where.parents:
                raise ValueError(f"the archive's `{member.name}` is outside {path}")
        yield member


def _manifest(scie: Path) -> tuple[dict[str, Any], int]:
    """The scie's lift manifest, and where its payload ends: after the zip that is its last file."""
    with scie.open("rb") as file:
        length = file.seek(0, os.SEEK_END)
        start = max(0, length - _TAIL_SCAN)
        file.seek(start)
        tail = file.read()
    eocd = tail.rfind(_EOCD_SIGNATURE)
    if eocd < 0 or eocd + _EOCD_SIZE > len(tail):
        raise ValueError(f"{scie} has no zip end of central directory record")
    comment = int.from_bytes(tail[eocd + 20 : eocd + 22], "little")
    zip_end = eocd + _EOCD_SIZE + comment
    try:
        manifest = json.loads(tail[zip_end:])
    except ValueError as error:
        raise ValueError(f"{scie}'s lift manifest isn't JSON: {error}") from error
    return manifest, start + zip_end


def _files(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    """
    The payload's files. Each is written to its placeholder in the payload's directory, so it
    must stay there, and be the only file there.
    """
    files = manifest["scie"]["lift"]["files"]
    seen: set[str] = set()
    for file in files:
        if file.get("type", "blob") not in ("blob", "tar.gz"):
            raise ValueError(f"`{file['name']}` is a `{file['type']}`, which isn't supported")
        name = _placeholder(file)
        # Compared as a case-insensitive file system, e.g. macOS's or Windows', compares them.
        if not _component(name) or name.lower() in seen:
            raise ValueError(f"`{name}` isn't the name of a file of its own in the payload")
        seen.add(name.lower())
    return files


def _placeholder(file: dict[str, Any]) -> str:
    """What placeholders call `file`: its key, else its name."""
    key = file.get("key")
    return key if isinstance(key, str) else str(file["name"])


class _Hashing(io.RawIOBase):
    """Reads `size` bytes of `source`, counting and hashing them."""

    def __init__(self, source: IO[bytes], size: int) -> None:
        super().__init__()
        self._source = source
        self._left = size
        self.size = 0
        self._hash = hashlib.sha256()

    def readable(self) -> bool:  # noqa: PLR6301, overrides io.RawIOBase; no typing.override on 3.9
        return True

    def readinto(self, buffer: Any) -> int:
        data = self._source.read(min(len(buffer), self._left))
        buffer[: len(data)] = data
        self._left -= len(data)
        self.size += len(data)
        self._hash.update(data)
        return len(data)

    def chunks(self) -> Iterator[bytes]:
        while chunk := self.read(_CHUNK):
            yield bytes(chunk)

    def drain(self) -> None:
        """Reads what's left, e.g. after the archive's end, so all of the file is hashed."""
        for _ in self.chunks():
            pass

    def hexdigest(self) -> str:
        return self._hash.hexdigest()
