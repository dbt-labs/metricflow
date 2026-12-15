"""Builds the wheel's executable: metricflow-sql's `metricflow-serve` as a pex scie.

The scie embeds a standalone CPython and metricflow-sql's `server` extra, locked by the
workspace's `uv.lock`, so it runs without a Python environment. Its native dependencies, e.g.
sqlglotc, make it the build machine's platform's alone: the wheel is tagged for that platform,
e.g. `py3-none-macosx_11_0_arm64`, and CI builds one wheel per platform.

It runs uv, which builds the wheel, so is the `UV` it sets, or else on `PATH`.
"""

from __future__ import annotations

import logging
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

logger = logging.getLogger(__name__)

# The last before scie-jump 1.13.0, whose scies fail on Windows: it decodes the JSON env file pex
# writes on first run as borrowed strings, which can't hold the escaped `\` of Windows paths.
PEX_VERSION = "2.98.2"
PYTHON_VERSION = "3.12"
# The python-build-standalone release, and its CPython, the scie embeds, so a build embeds the
# same one wherever and whenever it runs.
PBS_RELEASE = "20261026"
PBS_PYTHON_VERSION = "3.12.16"
# The wheel platform tag of each (OS, machine) the scie builds on: the oldest each runs on, as
# python-build-standalone's CPython and the dependencies' wheels allow.
PLATFORM_TAGS = {
    ("Darwin", "arm64"): "macosx_11_0_arm64",
    ("Darwin", "x86_64"): "macosx_10_13_x86_64",
    ("Linux", "x86_64"): "manylinux_2_17_x86_64",
    ("Linux", "aarch64"): "manylinux_2_17_aarch64",
    ("Windows", "AMD64"): "win_amd64",
}


class SidecarBuildHook(BuildHookInterface):  # ty: ignore[missing-type-argument]
    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        if self.target_name != "wheel":
            raise RuntimeError("metricflow-sql-sidecar is only built as wheels, one per platform")
        key = (platform.system(), platform.machine())
        if key not in PLATFORM_TAGS:
            raise RuntimeError(f"metricflow-sql-sidecar can't be built on {key}")
        uv = os.environ.get("UV") or shutil.which("uv")
        if uv is None:
            raise RuntimeError("Building metricflow-sql-sidecar requires uv")

        package = Path(self.root)
        workspace = package.parent.parent
        name = "metricflow-serve.exe" if sys.platform == "win32" else "metricflow-serve"
        # Under the package, not the system's temporary directory: pex reports a failure with paths
        # relative to the working directory, which fails itself on Windows across drives, e.g. C:
        # and D:, hiding the error.
        (package / "build").mkdir(exist_ok=True)
        self._directory = tempfile.TemporaryDirectory(dir=package / "build")
        directory = Path(self._directory.name)
        requirements = directory / "requirements.txt"
        # pex names the scie for its output file, and science adds `.exe` on Windows.
        output = directory / "metricflow-serve"
        # metricflow-sql's own dependencies, as the workspace locks them.
        # fmt: off
        subprocess.run(
            [
                uv, "export", "--project", str(workspace), "--frozen",
                "--package", "metricflow-sql", "--extra", "server",
                "--no-dev", "--no-hashes", "--no-emit-workspace", "--no-header", "--no-annotate",
                "--quiet", "--output-file", str(requirements),
            ],
            check=True,
        )
        subprocess.run(
            [
                uv, "tool", "run", "--python", PYTHON_VERSION, "--from", f"pex=={PEX_VERSION}",
                "pex", "--requirement", str(requirements), str(package.parent / "metricflow"),
                "--console-script", "metricflow-serve",
                "--interpreter-constraint", f"=={PYTHON_VERSION}.*",
                "--scie", "eager", "--scie-only", "--scie-pbs-release", PBS_RELEASE,
                "--scie-python-version", PBS_PYTHON_VERSION, "--scie-pbs-stripped",
                "--output-file", str(output),
            ],
            check=True,
        )
        # fmt: on
        build_data["force_include"][str(directory / name)] = f"metricflow_sql_sidecar/bin/{name}"
        build_data["tag"] = f"py3-none-{PLATFORM_TAGS[key]}"
        build_data["pure_python"] = False

    def finalize(self, version: str, build_data: dict[str, Any], artifact_path: str) -> None:
        self._directory.cleanup()
