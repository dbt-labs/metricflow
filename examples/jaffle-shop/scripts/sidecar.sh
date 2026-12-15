#!/usr/bin/env bash
# Installs MetricFlow's sidecar 0.5.8 into .sidecar/ and prints its path, for dbt versions that bundle an
# older one:
#
#   export DBT_METRICFLOW_SERVER="$(scripts/sidecar.sh --path)"
set -euo pipefail

SIDECAR_VERSION="0.5.8"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV="$ROOT/.sidecar"

quiet=false
[ "${1:-}" = "--path" ] && quiet=true

say() { $quiet || echo "$@" >&2; }

if [ ! -d "$VENV" ] || ! "$VENV/bin/python" -c "
import metricflow_sql_sidecar as m
from importlib.metadata import version
import sys
sys.exit(0 if version('metricflow-sql-sidecar') == '$SIDECAR_VERSION' else 1)
" 2>/dev/null; then
  say "Installing metricflow-sql-sidecar==$SIDECAR_VERSION into .sidecar/ ..."
  rm -rf "$VENV"
  if command -v uv >/dev/null 2>&1; then
    uv venv -q "$VENV"
    uv pip install -q --python "$VENV/bin/python" "metricflow-sql-sidecar==$SIDECAR_VERSION"
  else
    python3 -m venv "$VENV"
    "$VENV/bin/python" -m pip install -q --upgrade pip
    "$VENV/bin/python" -m pip install -q "metricflow-sql-sidecar==$SIDECAR_VERSION"
  fi
fi

BIN="$("$VENV/bin/python" -c "
import metricflow_sql_sidecar, pathlib
print(pathlib.Path(metricflow_sql_sidecar.__file__).parent / 'bin' / 'metricflow-serve')
")"
chmod +x "$BIN"

if $quiet; then
  echo "$BIN"
else
  echo "metricflow-sql-sidecar $SIDECAR_VERSION installed."
  echo
  echo "  export DBT_METRICFLOW_SERVER=\"\$(scripts/sidecar.sh --path)\""
  echo
  echo "Path: $BIN"
fi
