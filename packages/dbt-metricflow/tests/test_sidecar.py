"""metricflow-sql-sidecar's `server_command`, which runs its scie's payload without the scie's
launcher, on a scie built here as pex builds the real one."""

from __future__ import annotations

import errno
import hashlib
import io
import json
import os
import shutil
import stat
import subprocess
import sys
import tarfile
import threading
import time
import zipfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import metricflow_sql_sidecar


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _python_distribution(links: tuple[tuple[str, bytes, str], ...] = ()) -> bytes:
    """A gzipped tar of one executable, `python/bin/python3.12`, and `links`: each a name, a
    tarfile link type and what it links to."""
    content = b"#!/bin/sh\necho python\n"
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        info = tarfile.TarInfo("python/bin/python3.12")
        info.size = len(content)
        info.mode = 0o755
        archive.addfile(info, io.BytesIO(content))
        for name, kind, target in links:
            link = tarfile.TarInfo(name)
            link.type, link.linkname = kind, target
            archive.addfile(link)
    return buffer.getvalue()


def _pex() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("__main__.py", "print('serve')\n")
    return buffer.getvalue()


_BOOT = {
    "exe": "{scie.bindings.configure:PYTHON}",
    "args": ["{scie.bindings.configure:PEX}"],
    "env": {"=PEX_VENV": None, "=__PEX_EXE__": "{scie}"},
}


def _scie(
    path: Path,
    *,
    corrupt: bool = False,
    boot: dict[str, Any] | None = None,
    lift: str = "lift",
    links: tuple[tuple[str, bytes, str], ...] = (),
    edit: Callable[[dict[str, Any]], None] | None = None,
) -> Path:
    """A scie as pex builds the sidecar's: a launcher, CPython, a binding script, the PEX, then the
    manifest on its own line. `corrupt` changes one byte of the PEX after it is hashed; `boot` is
    the boot command; `lift` names the manifest's lift key; `links` are added to CPython's tar;
    `edit` changes the lift manifest."""
    jump, binding, pex = b"#!jump\n", b"print('bind')\n", _pex()
    python = _python_distribution(links)
    manifest = {
        "scie": {
            "lift": {
                "name": "metricflow-serve",
                "files": [
                    {
                        "name": "cpython.tar.gz",
                        "key": "python-distribution",
                        "size": len(python),
                        "hash": _sha256(python),
                        "type": "tar.gz",
                    },
                    {
                        "name": "configure-binding.py",
                        "size": len(binding),
                        "hash": _sha256(binding),
                        "type": "blob",
                    },
                    {
                        "name": "pex",
                        "size": len(pex),
                        "hash": _sha256(pex),
                        "type": "blob",
                        "executable": True,
                    },
                ],
                "boot": {
                    "commands": {"": _BOOT if boot is None else boot},
                    "bindings": {
                        "configure": {
                            "exe": "{python-distribution}/python/bin/python3.12",
                            "args": ["{pex}", "{configure-binding.py}", "abc"],
                        }
                    },
                },
            },
            "jump": {"size": len(jump), "version": "1.12.0", "hash": _sha256(jump)},
        }
    }
    if edit is not None:
        edit(manifest["scie"]["lift"])
    manifest["scie"][lift] = manifest["scie"].pop("lift")
    if corrupt:
        pex = bytes([pex[0] ^ 1]) + pex[1:]
    path.write_bytes(jump + python + binding + pex + b"\n" + json.dumps(manifest).encode())
    return path


@pytest.fixture(autouse=True)
def unpacks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Runs the payload as on Linux, on any platform the tests run on."""
    monkeypatch.setattr(metricflow_sql_sidecar, "_UNPACKS", True)


def test_outside_linux_it_runs_the_executable_itself(
    scie: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(metricflow_sql_sidecar, "_UNPACKS", False)

    command = metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={"PEX_ROOT": "x"})

    assert command == ([str(scie)], {"PEX_ROOT": "x"})
    assert not (tmp_path / "cache").exists()


@pytest.fixture
def scie(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = _scie(tmp_path / "metricflow-serve")
    monkeypatch.setattr(metricflow_sql_sidecar, "server_path", lambda: path)
    return path


def test_runs_the_payload_with_its_own_python(scie: Path, tmp_path: Path) -> None:
    cache = tmp_path / "cache"

    command = metricflow_sql_sidecar.server_command(cache, environ={})

    python, pex = (Path(word) for word in command.argv)
    assert python.name == "python3.12"
    assert python.read_text() == "#!/bin/sh\necho python\n"
    assert pex.name == "pex"
    assert zipfile.is_zipfile(pex)
    assert pex.parent == python.parents[3]
    assert pex.is_relative_to(cache)
    if os.name == "posix":
        assert pex.stat().st_mode & stat.S_IXUSR
        assert python.stat().st_mode & stat.S_IXUSR


def test_runs_apart_from_the_users_python(scie: Path, tmp_path: Path) -> None:
    environ = {
        "PATH": "/bin",
        "PYTHONPATH": "/shadow",
        "PYTHONHOME": "/nowhere",
        "PEX_MODULE": "other.module",
        "pex_root": "/elsewhere",
        "__PEX_ENTRY_POINT__": "/other.pex",
    }

    command = metricflow_sql_sidecar.server_command(tmp_path / "cache", environ=environ)

    assert set(command.env) == {"PATH", "PEX_ROOT"}
    assert command.env["PATH"] == "/bin"
    assert Path(command.env["PEX_ROOT"]).is_relative_to(tmp_path / "cache")


def test_unpacks_once(scie: Path, tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    first = metricflow_sql_sidecar.server_command(cache, environ={})
    marker = Path(first.argv[1]).parent / "marker"
    marker.touch()

    second = metricflow_sql_sidecar.server_command(cache, environ={})

    assert second == first
    assert marker.exists()
    (directory,) = cache.iterdir()
    assert sorted(entry.name for entry in directory.iterdir()) == ["payload", "payload.lock"]


def test_a_file_that_does_not_match_its_hash_is_not_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _scie(tmp_path / "metricflow-serve", corrupt=True)
    monkeypatch.setattr(metricflow_sql_sidecar, "server_path", lambda: path)
    cache = tmp_path / "cache"

    with pytest.raises(ValueError, match="`pex` is "):
        metricflow_sql_sidecar.server_command(cache, environ={})

    (directory,) = cache.iterdir()
    assert [entry.name for entry in directory.iterdir()] == ["payload.lock"]


def test_a_file_that_is_not_a_scie_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "metricflow-serve"
    path.write_bytes(b"#!/bin/sh\nexec metricflow-serve\n")
    monkeypatch.setattr(metricflow_sql_sidecar, "server_path", lambda: path)

    with pytest.raises(ValueError, match="end of central directory"):
        metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={})


def test_the_real_executable_runs_its_payload(tmp_path: Path) -> None:
    command = metricflow_sql_sidecar.server_command(tmp_path / "cache")

    result = subprocess.run(
        [*command.argv, "--help"],
        env=command.env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "usage:" in result.stdout


def _use(path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(metricflow_sql_sidecar, "server_path", lambda: path)
    return path


@pytest.mark.parametrize(
    "name", ["{outside}", "../escaped", "a/b", "..", "", "C:x", "pex", "PEX", "binding."]
)
def test_a_file_outside_the_payload_or_on_another_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    outside = tmp_path / "escaped"

    def edit(lift: dict[str, Any]) -> None:
        binding = lift["files"][1]
        binding["name"] = name.format(outside=outside)
        binding["hash"] = "0" * 64

    _use(_scie(tmp_path / "metricflow-serve", edit=edit), monkeypatch)
    cache = tmp_path / "cache"

    with pytest.raises(ValueError, match="of its own in the payload"):
        metricflow_sql_sidecar.server_command(cache, environ={})

    assert not outside.exists()
    assert not cache.exists()


@pytest.mark.parametrize(
    ("executable", "pex"),
    [
        ("/unverified/python", "{pex}"),
        ("{python-distribution}/../../python3", "{pex}"),
        ("{python-distribution}", "{pex}"),
        ("{pex}/python3.12", "{pex}"),
        ("{python-distribution}/python/bin/python3.12", "/other.pex"),
        ("{python-distribution}/python/bin/python3.12", "{python-distribution}"),
        ("{python-distribution}/python/bin/python3.12", "--pex={pex}"),
    ],
)
def test_a_binding_that_runs_something_else_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, executable: str, pex: str
) -> None:

    def edit(lift: dict[str, Any]) -> None:
        binding = lift["boot"]["bindings"]["configure"]
        binding["exe"], binding["args"][0] = executable, pex

    _use(_scie(tmp_path / "metricflow-serve", edit=edit), monkeypatch)

    with pytest.raises(ValueError, match="`configure` binding"):
        metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={})


def test_a_scie_whose_boot_command_sets_another_variable_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    boot = {**_BOOT, "env": {"=PEX_VENV": None, "PEX_INHERIT_PATH": "prefer"}}
    _use(_scie(tmp_path / "metricflow-serve", boot=boot), monkeypatch)

    with pytest.raises(ValueError, match="PEX_INHERIT_PATH"):
        metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={})


def test_a_file_whose_key_is_empty_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:

    def edit(lift: dict[str, Any]) -> None:
        lift["files"][1]["key"] = ""

    _use(_scie(tmp_path / "metricflow-serve", edit=edit), monkeypatch)

    with pytest.raises(ValueError, match="isn't the name of a file of its own"):
        metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={})


@pytest.mark.parametrize(
    "env",
    [
        {"=__PEX_ENTRY_POINT__": "other.module:main"},
        {"=PEX_VENV": "1"},
        {"=__PEX_EXE__": None},
        "PEX_VENV",
        [],
        0,
        "",
    ],
)
def test_a_scie_whose_boot_command_sets_a_variable_otherwise_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env: object
) -> None:
    _use(_scie(tmp_path / "metricflow-serve", boot={**_BOOT, "env": env}), monkeypatch)

    with pytest.raises(ValueError, match="boot command"):
        metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={})


def test_a_scie_whose_boot_command_sets_its_variables_as_pex_does_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = {
        "=PEX_VENV": None,
        "=__PEX_ENTRY_POINT__": "{scie.bindings.configure:PEX}",
        "=__PEX_EXE__": "{scie}",
    }
    _use(_scie(tmp_path / "metricflow-serve", boot={**_BOOT, "env": env}), monkeypatch)

    command = metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={})

    assert all(Path(word).is_file() for word in command.argv)


def test_an_install_made_while_waiting_for_the_lock_is_kept(
    scie: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache = tmp_path / "cache"
    first = metricflow_sql_sidecar.server_command(cache, environ={})
    payload = Path(first.argv[1]).parent
    directory = payload.parent
    shutil.rmtree(payload)
    found_none, resume = threading.Event(), threading.Event()
    installed = metricflow_sql_sidecar._installed  # noqa: SLF001, to pause after the first check

    def pausing(argv: list[str]) -> bool:
        result = installed(argv)
        if threading.current_thread().name == "waiting" and not found_none.is_set():
            found_none.set()
            assert resume.wait(10)
        return result

    monkeypatch.setattr(metricflow_sql_sidecar, "_installed", pausing)
    result: list[metricflow_sql_sidecar.ServerCommand] = []
    with metricflow_sql_sidecar._locked(directory / "payload.lock"):  # noqa: SLF001, the lock
        waiting = threading.Thread(
            target=lambda: result.append(metricflow_sql_sidecar.server_command(cache, environ={})),
            name="waiting",
        )
        waiting.start()
        assert found_none.wait(10)
        # It found no payload. Another install finishes before it goes on to the lock.
        partial = tmp_path / "installing"
        partial.mkdir()
        metricflow_sql_sidecar._unpack(scie, partial)  # noqa: SLF001, another process's install
        partial.rename(payload)
        marker = payload / "marker"
        marker.touch()
        resume.set()
    waiting.join(10)

    assert result == [first]
    assert marker.exists()


def test_a_file_system_that_cant_lock_is_used_without_the_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fcntl = pytest.importorskip("fcntl")

    def flock(_file: object, _operation: int) -> None:
        raise OSError(errno.ENOLCK, "No locks available")

    monkeypatch.setattr(fcntl, "flock", flock)

    with metricflow_sql_sidecar._locked(tmp_path / "payload.lock"):  # noqa: SLF001, the lock
        entered = True

    assert entered


@pytest.mark.parametrize("index", [0, 1])
def test_a_payload_missing_what_it_runs_is_unpacked_again(
    scie: Path, tmp_path: Path, index: int
) -> None:
    cache = tmp_path / "cache"
    first = metricflow_sql_sidecar.server_command(cache, environ={})
    Path(first.argv[index]).unlink()

    second = metricflow_sql_sidecar.server_command(cache, environ={})

    assert second == first
    assert all(Path(word).is_file() for word in second.argv)
    (directory,) = cache.iterdir()
    assert sorted(entry.name for entry in directory.iterdir()) == ["payload", "payload.lock"]


def test_an_interrupted_unpack_is_removed_once_its_stale(scie: Path, tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    first = metricflow_sql_sidecar.server_command(cache, environ={})
    directory = Path(first.argv[1]).parents[1]
    stale, fresh = directory / "payload.old.partial", directory / "payload.new.partial"
    for partial in (stale, fresh):
        (partial / "payload").mkdir(parents=True)
    an_hour_and_more_ago = time.time() - 2 * 60 * 60
    os.utime(stale, (an_hour_and_more_ago, an_hour_and_more_ago))
    Path(first.argv[1]).unlink()

    metricflow_sql_sidecar.server_command(cache, environ={})

    assert not stale.exists()
    assert fresh.is_dir()


def test_a_scie_whose_boot_command_is_another_fails_before_unpacking(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    boot = {**_BOOT, "args": ["{scie.bindings.configure:PEX}", "--other"]}
    path = _scie(tmp_path / "metricflow-serve", boot=boot)
    monkeypatch.setattr(metricflow_sql_sidecar, "server_path", lambda: path)
    cache = tmp_path / "cache"

    with pytest.raises(ValueError, match="boot command"):
        metricflow_sql_sidecar.server_command(cache, environ={})

    assert not cache.exists()


def test_a_manifest_without_what_it_needs_fails_as_not_a_scie(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _scie(tmp_path / "metricflow-serve", lift="other")
    monkeypatch.setattr(metricflow_sql_sidecar, "server_path", lambda: path)

    with pytest.raises(ValueError, match="isn't a scie this can run: KeyError"):
        metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={})


def test_without_a_home_directory_it_unpacks_in_the_temporary_directory(
    scie: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def no_home() -> Path:
        raise RuntimeError("Could not determine home directory.")

    monkeypatch.setattr(Path, "home", staticmethod(no_home))
    for name in ("SCIE_BASE", "XDG_CACHE_HOME", "LOCALAPPDATA"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(metricflow_sql_sidecar.tempfile, "gettempdir", lambda: str(tmp_path))

    command = metricflow_sql_sidecar.server_command(environ={})

    if sys.platform == "win32":
        assert Path(command.argv[1]).is_relative_to(tmp_path / "metricflow-sql-sidecar")
    else:
        private = tmp_path / f"metricflow-sql-sidecar-{os.getuid()}"
        assert Path(command.argv[1]).is_relative_to(private)
        assert stat.S_IMODE(private.stat().st_mode) & 0o077 == 0


@pytest.mark.skipif(sys.platform == "win32", reason="Windows gives each user a temporary directory")
@pytest.mark.parametrize("kind", ["writable by others", "a link"])
def test_without_a_home_directory_a_temporary_directory_others_can_write_to_is_refused(
    scie: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kind: str
) -> None:

    def no_home() -> Path:
        raise RuntimeError("Could not determine home directory.")

    monkeypatch.setattr(Path, "home", staticmethod(no_home))
    for name in ("SCIE_BASE", "XDG_CACHE_HOME", "LOCALAPPDATA"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(metricflow_sql_sidecar.tempfile, "gettempdir", lambda: str(tmp_path))
    private = tmp_path / f"metricflow-sql-sidecar-{os.getuid()}"
    if kind == "a link":
        (tmp_path / "elsewhere").mkdir(mode=0o700)
        private.symlink_to(tmp_path / "elsewhere")
    else:
        private.mkdir()
        private.chmod(0o777)

    with pytest.raises(OSError, match="only this user can write to"):
        metricflow_sql_sidecar.server_command(environ={})


def test_it_unpacks_under_scie_base_where_its_set(
    scie: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("SCIE_BASE", str(tmp_path / "base"))

    command = metricflow_sql_sidecar.server_command(environ={})

    assert Path(command.argv[1]).is_relative_to(tmp_path / "base" / "metricflow-sql-sidecar")


def test_a_relative_cache_is_made_absolute_before_the_command_runs_elsewhere(
    scie: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    invoked, project = tmp_path / "invoked", tmp_path / "project"
    invoked.mkdir()
    project.mkdir()
    monkeypatch.chdir(invoked)
    monkeypatch.setenv("SCIE_BASE", "relative")

    command = metricflow_sql_sidecar.server_command(environ={})

    # The command runs from the project's directory, not the one dbt was invoked in.
    monkeypatch.chdir(project)
    assert all(Path(word).is_absolute() and Path(word).is_file() for word in command.argv)
    assert Path(command.argv[1]).is_relative_to(invoked / "relative")
    assert Path(command.env["PEX_ROOT"]).is_absolute()
    assert (
        metricflow_sql_sidecar.server_command(Path("cache"), environ={})
        .argv[0]
        .startswith(str(project / "cache"))
    )


@pytest.mark.parametrize("damage", ["a PEX cut short", "a CPython that won't start"])
def test_a_damaged_install_is_unpacked_again_once(scie: Path, tmp_path: Path, damage: str) -> None:
    cache = tmp_path / "cache"
    command = metricflow_sql_sidecar.server_command(cache, environ={})
    python, pex = (Path(word) for word in command.argv)
    intact = python.read_bytes(), pex.read_bytes()
    if damage == "a PEX cut short":
        pex.write_bytes(intact[1][: len(intact[1]) // 2])
    else:
        python.write_text("#!/bin/sh\nexit 1\n")
    pex_root = Path(command.env["PEX_ROOT"])
    pex_root.mkdir()
    # The damaged install still looks warm, so the command is the same.
    assert metricflow_sql_sidecar.server_command(cache, environ={}) == command

    assert metricflow_sql_sidecar.repair_server(cache)

    assert (python.read_bytes(), pex.read_bytes()) == intact
    assert not pex_root.exists()
    # Intact now, so a later failure isn't the install's, and nothing is unpacked again.
    marker = pex.parent / "marker"
    marker.touch()
    assert not metricflow_sql_sidecar.repair_server(cache)
    assert marker.exists()
    (directory,) = cache.iterdir()
    assert sorted(entry.name for entry in directory.iterdir()) == ["payload", "payload.lock"]


def test_outside_linux_nothing_is_repaired(
    scie: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(metricflow_sql_sidecar, "_UNPACKS", False)

    assert not metricflow_sql_sidecar.repair_server(tmp_path / "cache")
    assert not (tmp_path / "cache").exists()


@pytest.fixture(params=["data filter", "no data filter"])
def extraction(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """With tarfile's data filter, and as on a Python without it, which checks members itself."""
    if request.param == "no data filter":
        monkeypatch.delattr(tarfile, "data_filter", raising=False)
        # From 3.14, an archive with no filter of its own uses tarfile's `data_filter`, which is
        # gone here: extract without one, as a Python without the data filter does.
        if hasattr(tarfile, "fully_trusted_filter"):
            monkeypatch.setattr(
                tarfile.TarFile, "extraction_filter", staticmethod(tarfile.fully_trusted_filter)
            )


@pytest.mark.usefixtures("extraction")
@pytest.mark.parametrize(
    "link",
    [
        ("python/escape", tarfile.SYMTYPE, "../../outside"),
        ("python/hard", tarfile.LNKTYPE, "../outside"),
        ("../outside", tarfile.SYMTYPE, "python"),
    ],
)
def test_a_cpython_member_outside_the_payload_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, link: tuple[str, bytes, str]
) -> None:
    path = _scie(tmp_path / "metricflow-serve", links=(link,))
    monkeypatch.setattr(metricflow_sql_sidecar, "server_path", lambda: path)
    cache = tmp_path / "cache"

    with pytest.raises(ValueError, match=r"outside|isn't a scie this can run"):
        metricflow_sql_sidecar.server_command(cache, environ={})

    assert not (tmp_path / "outside").exists()
    (directory,) = cache.iterdir()
    assert [entry.name for entry in directory.iterdir()] == ["payload.lock"]


@pytest.mark.usefixtures("extraction")
def test_a_cpython_link_inside_the_payload_is_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _scie(
        tmp_path / "metricflow-serve",
        links=(("python/bin/python3", tarfile.SYMTYPE, "python3.12"),),
    )
    monkeypatch.setattr(metricflow_sql_sidecar, "server_path", lambda: path)

    command = metricflow_sql_sidecar.server_command(tmp_path / "cache", environ={})

    link = Path(command.argv[0]).parent / "python3"
    assert link.is_symlink()
    assert link.resolve() == Path(command.argv[0]).resolve()
