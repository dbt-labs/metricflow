"""
Finding Wizard, installing it, and checking its version.

Ported from `wizard.rs`'s `find_binary`, `install`, `check_version` and `is_older`, and from
`dbt-dist-classify`'s `executable_candidates`, whose folders `find_binary` searches.
"""

from __future__ import annotations

import ntpath
import os
import shutil
import subprocess
import sys
from pathlib import PureWindowsPath
from typing import Optional

from dbt_metricflow_sql.evals_v2._rust import parse_u64, split_whitespace, trim

# The Wizard CLI's executable.
WIZARD_EXECUTABLE = "dbt-wizard"

# The oldest Wizard `dbtsl eval` runs: the first whose ACP server it reads.
MIN_VERSION = "0.1.1-beta.174"

# Where Wizard is installed from.
INSTALL_CDN_HOST = "public.cdn.getdbt.com"

# How much of Wizard's stderr an error keeps.
STDERR_TAIL = 2000

_WINDOWS = sys.platform == "win32"


def _home() -> str | None:
    """The user's home folder, as `executable_candidates` reads it: absolute, and not empty."""
    names = ("USERPROFILE", "HOME") if _WINDOWS else ("HOME", "USERPROFILE")
    for name in names:
        value = os.environ.get(name)
        if value and os.path.isabs(value):
            return value
    return None


def _folders() -> list[str]:
    """The per-user folders Wizard may be in, after `PATH`, in order."""
    home = _home()
    if _WINDOWS:
        local_app_data = os.environ.get("LOCALAPPDATA")
        if not (local_app_data and os.path.isabs(local_app_data)) and home:
            local_app_data = os.path.join(home, "AppData", "Local")
        folders = [
            os.path.join(home, ".local", "bin") if home else None,
            os.path.join(local_app_data, "Microsoft", "WinGet", "Links")
            if local_app_data
            else None,
            os.path.join(home, ".pyenv", "pyenv-win", "shims") if home else None,
        ]
    else:
        folders = [
            os.path.join(home, ".local", "bin") if home else None,
            os.path.join(home, ".pyenv", "shims") if home else None,
            "/opt/homebrew/bin",
            "/usr/local/bin",
        ]
    return [folder for folder in folders if folder is not None]


def _split_windows_path(value: str) -> list[str]:
    """`PATH` split as Windows' `env::split_paths` does: on `;`, outside quotes, which are dropped."""
    entries: list[str] = []
    current: list[str] = []
    quoted = False
    for char in value:
        if char == '"':
            quoted = not quoted
        elif char == ";" and not quoted:
            entries.append("".join(current))
            current = []
        else:
            current.append(char)
    entries.append("".join(current))
    return entries


def find_binary() -> str | None:
    """Wizard's executable: on `PATH`, else in the folders `dbt` looks in."""
    if _WINDOWS:
        extensions = []
        for value in os.environ.get("PATHEXT", "").split(";"):
            extension = value.strip()
            if not extension.startswith("."):
                extension = "." + extension
            if extension.lower() in (".com", ".exe", ".bat", ".cmd"):
                extensions.append(extension)
        extensions = extensions or [".COM", ".EXE", ".BAT", ".CMD"]
        entries = _split_windows_path(os.environ.get("PATH", ""))
        for folders, suffixes in ((entries, extensions), (_folders(), [".exe", *extensions])):
            for folder in folders:
                if not PureWindowsPath(folder).is_absolute():
                    continue
                for suffix in suffixes:
                    candidate = ntpath.join(folder, WIZARD_EXECUTABLE + suffix)
                    if os.path.isfile(candidate):
                        return candidate
        return None
    entries = os.environ.get("PATH", "").split(os.pathsep)
    for folder in [*(entry or "." for entry in entries), *_folders()]:
        found = shutil.which(WIZARD_EXECUTABLE, path=folder)
        if found:
            return os.path.abspath(found)
    return None


def _install_command() -> list[str]:
    if _WINDOWS:
        return [
            "powershell.exe",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-Command",
            "& ([scriptblock]::Create((Invoke-RestMethod "
            f"'https://{INSTALL_CDN_HOST}/dbt-wizard/install/install-wizard.ps1'))) "
            f"-Cdn '{INSTALL_CDN_HOST}'",
        ]
    return [
        "sh",
        "-c",
        'script=$(curl -fsSL "$0") && printf \'%s\' "$script" | sh -s -- --cdn "$1"',
        f"https://{INSTALL_CDN_HOST}/dbt-wizard/install/install-wizard.sh",
        INSTALL_CDN_HOST,
    ]


def _is_terminal() -> bool:
    try:
        return bool(sys.stdin is not None and sys.stdin.isatty())
    except (ValueError, OSError):
        return False


def install() -> str:
    """
    Installs Wizard with its install script, when `dbtsl eval` runs in a terminal. Returns where.

    Raises `WizardNotFound` if it can't.
    """
    # Installing is for someone at a terminal to see; never in CI.
    if not _is_terminal():
        raise WizardNotFound(
            f"{WIZARD_EXECUTABLE} isn't installed; run `dbtsl eval` once in a terminal to install "
            "it, then run the evals again"
        )
    print(
        f"{WIZARD_EXECUTABLE} isn't installed; installing it as the agent harness that evals "
        "run against",
        flush=True,
    )
    try:
        # An install into a directory only an administrator can write asks for a password, so
        # stdin is the terminal's.
        output = subprocess.run(_install_command(), stdin=None, capture_output=True, check=False)
    except OSError as error:
        raise WizardNotFound(
            f"couldn't run {WIZARD_EXECUTABLE}'s install script: {error}"
        ) from error
    if output.returncode != 0:
        raise WizardNotFound(
            f"couldn't install {WIZARD_EXECUTABLE} (exit status: {output.returncode}): "
            f"{tail(output.stderr.decode('utf-8', errors='replace'))}"
        )
    binary = find_binary()
    if binary is None:
        raise WizardNotFound(f"{WIZARD_EXECUTABLE} wasn't found after it was installed")
    print(f"Installed {WIZARD_EXECUTABLE} at {binary}", flush=True)
    return binary


class WizardNotFound(Exception):
    """Wizard isn't there, or isn't one `dbtsl eval` can run: its message says what to do."""


def check_version(binary: str | os.PathLike[str]) -> None:
    """Raises `WizardNotFound` if the Wizard at `binary` is older than `MIN_VERSION`, or doesn't
    say its version."""
    try:
        output = subprocess.run(
            [os.fspath(binary), "--version"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            check=False,
        )
    except OSError as error:
        raise WizardNotFound(f"couldn't run {os.fspath(binary)}: {error}") from error
    stdout = output.stdout.decode("utf-8", errors="replace")
    # `dbt-wizard 0.1.1-beta.174.16`
    words = split_whitespace(stdout)
    version = words[-1] if words else ""
    older = is_older(version, MIN_VERSION)
    if older is None:
        raise WizardNotFound(
            f"{os.fspath(binary)} didn't report a version {WIZARD_EXECUTABLE} has: {tail(stdout)}"
        )
    if older:
        raise WizardNotFound(
            f"{os.fspath(binary)} is {WIZARD_EXECUTABLE} {version}, but dbtsl eval needs "
            f"{MIN_VERSION} or later; run `{WIZARD_EXECUTABLE} update`, then run the evals again"
        )


# The release, then its pre-release identifiers, numeric (`(False, n, "")`) or not
# (`(True, 0, id)`): numeric identifiers come before alphanumeric ones.
_Key = tuple[list[int], Optional[list[tuple[bool, int, str]]]]


def _key(version: str) -> _Key | None:
    release_text, dash, pre_text = version.partition("-")
    release = []
    for part in release_text.split("."):
        number = parse_u64(part)
        if number is None:
            return None
        release.append(number)
    if len(release) != 3:
        return None
    if not dash:
        return release, None
    pre = []
    for identifier in pre_text.split("."):
        number = parse_u64(identifier)
        # A number too big for a `u64` is alphanumeric, as in Rust.
        pre.append((False, number, "") if number is not None else (True, 0, identifier))
    return release, pre


def is_older(version: str, minimum: str) -> bool | None:
    """
    Whether `version` comes before `minimum`, by semver precedence. `None` if `version` isn't one.
    """
    version_key, minimum_key = _key(version), _key(minimum)
    if version_key is None or minimum_key is None:
        return None
    (release, pre), (minimum_release, minimum_pre) = version_key, minimum_key
    if release != minimum_release:
        return release < minimum_release
    # A release comes after its pre-releases.
    if pre is None:
        return False
    if minimum_pre is None:
        return True
    return pre < minimum_pre


def default_home() -> str:
    """`$DBT_WIZARD_HOME`, or Wizard's default home."""
    if "DBT_WIZARD_HOME" in os.environ:
        return os.environ["DBT_WIZARD_HOME"]
    try:
        return os.path.join(os.path.expanduser("~"), ".dbt", "wizard")
    except Exception:
        return os.path.join(".dbt", "wizard")


def tail(text: str) -> str:
    """The last `STDERR_TAIL` characters of `text` (and one more), after `...` if it has more."""
    text = trim(text)
    if len(text) > STDERR_TAIL:
        return "..." + text[-(STDERR_TAIL + 1) :]
    return text
