#!/usr/bin/env bash
# Builds an unsigned dbt_semantic_layer_v2.taco with Tableau's packager.
#   ./build-taco.sh                  # into packages/metricflow/build/tableau/
#   ./build-taco.sh --validate-only  # check the files, build nothing
# TABLEAU_SDK_DIR: a connector-plugin-sdk checkout to use instead of the pinned one.
set -euo pipefail

connector=dbt_semantic_layer_v2
# master on 2026-07-21, packager 2.1.2.
sdk_commit=1f9571b2503c19e685b957da9b489d923c5fbb8a
# The packager's imports.
packager_requirements=(--with xmlschema==4.3.2 --with defusedxml==0.7.1 --with packaging==26.4)

here="$(cd "$(dirname "$0")" && pwd)"
# Outside this folder: Tableau loads each of its subfolders as a connector.
dest="$here/../../build/tableau"

validate_only=false
case "${1:-}" in
  "") ;;
  --validate-only) validate_only=true ;;
  *)
    echo "Usage: $0 [--validate-only]" >&2
    exit 2
    ;;
esac

for tool in uv jar; do
  if ! command -v "$tool" >/dev/null; then
    echo "$tool is not on PATH. The packager runs with uv and needs a JDK's jar." >&2
    exit 1
  fi
done

work="$(mktemp -d)"
fetching=""
trap 'rm -rf "$work" ${fetching:+"$fetching"}' EXIT

sdk="${TABLEAU_SDK_DIR:-}"
if [[ -z "$sdk" ]]; then
  cache="${XDG_CACHE_HOME:-$HOME/.cache}/metricflow-sql"
  sdk="$cache/tableau-connector-plugin-sdk-$sdk_commit"
  if [[ ! -d "$sdk" ]]; then
    echo "Fetching Tableau's connector packager into $sdk"
    mkdir -p "$cache"
    fetching="$(mktemp -d "$cache/.tableau-connector-plugin-sdk.XXXXXX")"
    git -C "$fetching" init --quiet
    git -C "$fetching" remote add origin https://github.com/tableau/connector-plugin-sdk.git
    # Only the packager and its schemas.
    git -C "$fetching" sparse-checkout set connector-packager validation
    git -C "$fetching" fetch --quiet --depth 1 --filter=blob:none origin "$sdk_commit"
    git -C "$fetching" checkout --quiet FETCH_HEAD
    mv "$fetching" "$sdk"
    fetching=""
  fi
fi
if [[ ! -d "$sdk/connector-packager" || ! -d "$sdk/validation" ]]; then
  echo "No connector-packager and validation folders in $sdk" >&2
  exit 1
fi

# A copy: the packager writes into the folder it packages.
cp -R "$here/$connector" "$work/$connector"

packager_options=(--log "$work" --dest "$work/out")
if $validate_only; then
  packager_options+=(--validate-only)
fi

status=0
(
  # The packager reads ../validation from its current directory.
  cd "$sdk/connector-packager"
  # No .pyc files in the checkout.
  PYTHONDONTWRITEBYTECODE=1 uv run --quiet --no-project --python 3.12 "${packager_requirements[@]}" \
    python -m connector_packager.package "$work/$connector" "${packager_options[@]}"
) >"$work/console.txt" 2>&1 || status=$?

log="$work/packaging_logs.txt"
fail() {
  echo "$1" >&2
  # Lines naming the log's folder, which this script removes.
  local gone=(-e "for more information" -e "^The log path ")
  # No log: the packager didn't start.
  if [[ -f "$log" ]]; then
    grep -v "${gone[@]}" "$log" >&2 || true
    echo "What the packager printed:" >&2
  fi
  # Tracebacks and jar's errors never reach the log.
  grep -v "${gone[@]}" "$work/console.txt" >&2 || true
  exit 1
}

# The packager exits with 0 even when validation fails.
if [[ $status -ne 0 ]] || ! grep -q "Validation succeeded" "$log" 2>/dev/null; then
  fail "The connector's files did not pass Tableau's packager:"
fi
grep "\[WARNING\]" "$log" >&2 || true

if $validate_only; then
  echo "The connector's files passed Tableau's packager."
  exit 0
fi

# The file's name depends on the packager's version.
built=("$work/out"/*.taco)
if [[ ! -f "${built[0]}" ]]; then
  fail "Tableau's packager did not build the file:"
fi

mkdir -p "$dest"
dest="$(cd "$dest" && pwd)"
mv "${built[0]}" "$dest/$connector.taco"
echo "Built $dest/$connector.taco"
