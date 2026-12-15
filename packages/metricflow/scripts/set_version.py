"""
Sets the version of the packages published to PyPI, from a release's tag.

Each `pyproject.toml` carries a placeholder version, `0.0.0`, and a release writes its tag's
version into all three before building, so the tag is the version's only source. It also pins
dbt-metricflow-sql's `sidecar` extra to that version, so upgrading the plugin upgrades its server
too. It isn't committed: `uv.lock` keeps the placeholder, so check it before setting the version.

    python3 scripts/set_version.py 1.2.3
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

PACKAGES = Path(__file__).parents[2]
# Each published package, by its name, and its directory.
PUBLISHED = {
    "metricflow-sql": "metricflow",
    "dbt-metricflow-sql": "dbt-metricflow",
    "metricflow-sql-sidecar": "metricflow-sidecar",
}
# `[project]`'s `version`, the first line setting one, which is `[project]`'s in each.
VERSION = re.compile(r'^version = ".*"$', re.MULTILINE)
# dbt-metricflow-sql's `sidecar` extra's pin.
SIDECAR_PIN = re.compile(r'"metricflow-sql-sidecar==[^"]*"')


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("version", help="e.g. 1.2.3, a tag's without its prefix")
    version = parser.parse_args().version
    for package, directory in PUBLISHED.items():
        path = PACKAGES / directory / "pyproject.toml"
        text, count = VERSION.subn(f'version = "{version}"', path.read_text(), count=1)
        if count != 1:
            raise RuntimeError(f"{path} sets no version")
        if package == "dbt-metricflow-sql":
            text, count = SIDECAR_PIN.subn(f'"metricflow-sql-sidecar=={version}"', text)
            if count != 1:
                raise RuntimeError(f"{path} pins no metricflow-sql-sidecar")
        path.write_text(text)
        print(f"{package} {version}")


if __name__ == "__main__":
    main()
