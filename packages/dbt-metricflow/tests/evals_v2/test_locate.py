"""
Finding Wizard and checking its version: `wizard.rs`'s `versions_compare_by_semver_precedence` and
`an_old_wizard_is_refused`, with expected text changed only where dbt v1 says `dbtsl eval`.

The rest are new: where Wizard is looked for, and installing it.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from dbt_metricflow_sql.evals_v2.wizard import locate
from dbt_metricflow_sql.evals_v2.wizard.locate import WizardNotFound, check_version, is_older

# Rust's `cfg(unix)` tests: they run the fake, a `/bin/sh` wrapper.
unix = pytest.mark.skipif(sys.platform == "win32", reason="runs a /bin/sh wrapper")


def test_versions_compare_by_semver_precedence() -> None:
    minimum = "0.1.1-beta.174"
    assert is_older("0.1.1-beta.68", minimum) is True
    assert is_older("0.1.1-beta.173.9", minimum) is True
    assert is_older("0.1.1-beta.174", minimum) is False
    assert is_older("0.1.1-beta.174.16", minimum) is False
    assert is_older("0.1.1", minimum) is False
    assert is_older("0.1.0", minimum) is True
    assert is_older("0.2.0-alpha", minimum) is False
    assert is_older("0.1.1-alpha.500", minimum) is True
    assert is_older("dev", minimum) is None
    # A number too big for a `u64` is alphanumeric.
    assert is_older("0.1.1-beta.99999999999999999999", minimum) is False


@unix
def test_an_old_wizard_is_refused(tmp_path: Path) -> None:
    script = tmp_path / "dbt-wizard"

    def version(text: str) -> None:
        script.write_text(f"#!/bin/sh\necho 'dbt-wizard {text}'\n")
        script.chmod(0o755)
        check_version(script)

    version("0.1.1-beta.174.16")
    with pytest.raises(WizardNotFound) as error:
        version("0.1.1-beta.68")
    assert str(error.value).endswith(
        "is dbt-wizard 0.1.1-beta.68, but dbtsl eval needs 0.1.1-beta.174 or later; run "  # dbtsl
        "`dbt-wizard update`, then run the evals again"
    )
    with pytest.raises(WizardNotFound, match="didn't report a version dbt-wizard has: dbt-wiz"):
        version("dev")


def test_install_needs_a_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(locate, "_is_terminal", lambda: False)
    with pytest.raises(WizardNotFound) as error:
        locate.install()
    assert str(error.value) == (
        "dbt-wizard isn't installed; run `dbtsl eval` once in a terminal to install it, then "
        "run the evals again"
    )


def executable(path: Path) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\n")
    path.chmod(0o755)
    return str(path)


@unix
def test_path_is_searched_before_the_folders(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    executable(home / ".local" / "bin" / "dbt-wizard")
    on_path = executable(tmp_path / "bin" / "dbt-wizard")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PATH", str(tmp_path / "bin"))
    assert locate.find_binary() == on_path


@unix
def test_the_local_bin_is_searched_when_path_is_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    local = executable(home / ".local" / "bin" / "dbt-wizard")
    (tmp_path / "empty").mkdir()
    monkeypatch.chdir(tmp_path / "empty")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PATH", "")
    assert locate.find_binary() == local


def test_tail_keeps_the_end() -> None:
    assert locate.tail("  short  ") == "short"
    assert locate.tail("b" * 2000) == "b" * 2000
    # `nth(STDERR_TAIL)` from the end keeps one character more than `STDERR_TAIL`.
    assert locate.tail("a" + "b" * 2000) == "...a" + "b" * 2000
    assert locate.tail("xyz" + "b" * 2001) == "..." + "b" * 2001


@pytest.mark.parametrize("first", [r"tools", r"\tools", r"C:tools", r"C:\scripts"])
def test_windows_lookup_skips_unlaunchable_candidates(
    first: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(locate, "_WINDOWS", True)
    monkeypatch.setenv("PATH", first + r";C:\Wizard")
    monkeypatch.setenv("PATHEXT", ".PY;.EXE")
    installed = r"C:\Wizard\dbt-wizard.EXE"
    files = {first + r"\dbt-wizard.PY", r"tools\dbt-wizard.EXE", installed}
    monkeypatch.setattr(locate.os.path, "isfile", files.__contains__)
    assert locate.find_binary() == installed


def test_windows_lookup_reads_quoted_path_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(locate, "_WINDOWS", True)
    monkeypatch.setenv("PATH", r'"C:\Program Files;x\Wizard";C:\other')
    monkeypatch.setenv("PATHEXT", ".EXE")
    installed = r"C:\Program Files;x\Wizard\dbt-wizard.EXE"
    monkeypatch.setattr(locate.os.path, "isfile", {installed}.__contains__)
    assert locate.find_binary() == installed
