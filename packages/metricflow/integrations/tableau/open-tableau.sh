#!/usr/bin/env bash
# Starts Tableau Desktop (macOS) with the connector in this folder, which is unsigned here, so
# Tableau only loads it with signature checks off. Quit Tableau first: a running instance keeps
# its connectors.
#
#   ./open-tableau.sh         # the connector's files, as they are in dbt_semantic_layer_v2/
#   ./open-tableau.sh --taco  # the file ./build-taco.sh built from them
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
case "${1:-}" in
  "")
    # Tableau loads a connector from each folder in ConnectPluginsPath, so it gets this folder,
    # whose only one is dbt_semantic_layer_v2/.
    plugins="$here"
    ;;
  --taco)
    # build-taco.sh's folder, which holds nothing but the file. With the connector's folder beside
    # it Tableau would load one of the two and drop the other.
    plugins="$here/../../build/tableau"
    if [[ ! -f "$plugins/dbt_semantic_layer_v2.taco" ]]; then
      echo "No dbt_semantic_layer_v2.taco yet: run ./build-taco.sh first" >&2
      exit 1
    fi
    plugins="$(cd "$plugins" && pwd)"
    ;;
  *)
    echo "Usage: $0 [--taco]" >&2
    exit 2
    ;;
esac

# Without a match ls fails, and `set -e` would end the script here, before the message below.
app="${TABLEAU_APP:-$(ls -d /Applications/Tableau\ Desktop*.app 2>/dev/null | sort | tail -1 || true)}"
if [[ -z "$app" ]]; then
  echo "No Tableau Desktop in /Applications: set TABLEAU_APP to its .app" >&2
  exit 1
fi

exec "$app/Contents/MacOS/Tableau" \
  -DConnectPluginsPath="$plugins" \
  -DDisableVerifyConnectorPluginSignature=true
