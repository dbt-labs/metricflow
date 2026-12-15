"""Compiles semantic SQL over bundle directories, and searches and reads their objects, run by a
process manager, e.g. dbt's.

    metricflow-serve --bundle target/metricflow --catalog jaffle_shop

`metricflow-serve convert-legacy ...` instead converts a legacy MetricFlow semantic manifest into
a fragment, and exits: see `metricflow_sql.converters.legacy`. `metricflow-serve
convert-legacy-yaml ...` replaces a dbt project's MetricFlow v1 YAML with v2 YAML, in each v1 file
and one new file for what they share, and exits: see `metricflow_sql.converters.legacy_yaml`.

Once it's listening, it prints one JSON line to stdout, `{"host": "127.0.0.1", "port": 54321}`,
for its manager to connect to; it logs to stderr, at INFO and above. When its stdin is a pipe, it exits once the pipe
closes, e.g. when its manager exits, however it does.

The bundles' objects are in one semantic catalog, `--catalog`, e.g. a dbt project's name, so
unqualified tables resolve to it. It only compiles, and each compile names its dialects: see
`metricflow_sql.server.compile`. It also serves `/v1/search` and `/v1/objects` over them: see
`metricflow_sql.server.registry`.

It requires the `server` extra (`metricflow-sql[server]`).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import socket
import stat
import sys
import threading
from pathlib import Path

from sqlglot.errors import SqlglotError

try:
    import uvicorn

    from metricflow_sql.server.app import create_compile_app
except ImportError as error:
    raise ImportError(
        "Serving requires starlette and uvicorn; install the `metricflow-sql[server]` extra"
    ) from error
from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.protocols import CatalogLike
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.compiler import Compiler
from metricflow_sql.converters import legacy, legacy_yaml
from metricflow_sql.objects.base import DEFAULT_NAMESPACE
from metricflow_sql.registry.memory import InMemoryRegistry
from metricflow_sql.registry.operation import Batch, Insert
from metricflow_sql.registry.registry import Registry
from metricflow_sql.schemas.bundle import (
    FRAGMENT_SUFFIXES,
    Bundle,
    bundle_dialect,
    bundle_normalization_strategy,
    load_bundle,
)

logger = logging.getLogger(__name__)

DEFAULT_CATALOG = "metrics"
# The subcommand converting a legacy MetricFlow semantic manifest, for dbt-metricflow-sql.
CONVERT_LEGACY = "convert-legacy"
# The subcommand migrating a dbt project's MetricFlow v1 YAML to v2 YAML.
CONVERT_LEGACY_YAML = "convert-legacy-yaml"
_LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def load_registry(directories: list[Path]) -> InMemoryRegistry | None:
    """
    A registry of the objects of every bundle in `directories`, merged as one bundle's are, or
    None if none has a fragment, e.g. a dbt project's that declares no semantics.
    """
    # Each directory's files under a prefix of its own, so their paths can't collide.
    bundle = Bundle(
        {
            f"{index}/{path}": content
            for index, directory in enumerate(directories)
            for path, content in Bundle.from_directory(directory).files.items()
        }
    )
    if not any(path.endswith(FRAGMENT_SUFFIXES) for path in bundle.files):
        logger.info("Loaded no objects from %s", ", ".join(str(path) for path in directories))
        return None
    # Names are normalized as the bundle's first fragment's dialect normalizes them.
    strategy = bundle_normalization_strategy(bundle)
    registry = InMemoryRegistry(dialect=bundle_dialect(bundle), normalization_strategy=strategy)
    objects = load_bundle(bundle, strategy)
    registry.apply(Batch([Insert(obj) for obj in objects]))
    logger.info(
        "Loaded %d objects from %s", len(objects), ", ".join(str(path) for path in directories)
    )
    return registry


def _compiler(registry: Registry | None, catalog: str) -> Compiler:
    """Compiles queries of `registry`, served as `catalog`."""
    strategy = registry.normalization_strategy if registry is not None else None
    catalogs: dict[str, CatalogLike] = (
        {} if registry is None else {catalog: SemanticCatalog(registry)}
    )
    return Compiler(
        cluster=Cluster(catalogs, normalization_strategy=strategy),
        catalog=catalog,
        db=DEFAULT_NAMESPACE,
        normalization_strategy=strategy,
    )


class _Server(uvicorn.Server):
    """A uvicorn server that prints where it listens once it does."""

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        await super().startup(sockets)
        # Startup fails, e.g. for a port in use, without raising.
        if self.started:
            host, port = self.servers[0].sockets[0].getsockname()[:2]
            print(json.dumps({"host": host, "port": port}), flush=True)


def _exit_when_stdin_closes(server: uvicorn.Server) -> None:
    while os.read(sys.stdin.fileno(), 4096):
        pass
    logger.info("stdin closed: stopping")
    server.should_exit = True


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bundle",
        type=Path,
        action="append",
        default=[],
        help="A bundle directory to serve; repeat for several, merged.",
    )
    parser.add_argument(
        "--catalog", default=DEFAULT_CATALOG, help="The name of the bundles' semantic catalog."
    )
    parser.add_argument("--host", default="127.0.0.1", help="Host to bind the server to.")
    parser.add_argument("--port", type=int, default=0, help="Port to bind; a free one by default.")
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(stream=sys.stderr, level=logging.INFO, format=_LOG_FORMAT)
    if sys.argv[1:2] == [CONVERT_LEGACY]:
        legacy.main(sys.argv[2:])
        return
    if sys.argv[1:2] == [CONVERT_LEGACY_YAML]:
        legacy_yaml.main(sys.argv[2:])
        return
    args = parse_args()
    for directory in args.bundle:
        if not directory.is_dir():
            sys.exit(f"Bundle `{directory}` isn't a directory")
    try:
        registry = load_registry(args.bundle)
    except (SqlglotError, ValueError) as error:
        sys.exit(f"Invalid bundle: {error}")

    logger.info("Serving them as catalog `%s`", args.catalog)
    app = create_compile_app(_compiler(registry, args.catalog), registry)
    # No logging config of uvicorn's own, which logs requests to stdout: its loggers propagate to
    # the root's, on stderr, as stdout is for the address.
    server = _Server(
        uvicorn.Config(app, host=args.host, port=args.port, log_config=None, log_level="info")
    )
    if stat.S_ISFIFO(os.fstat(sys.stdin.fileno()).st_mode):
        threading.Thread(target=_exit_when_stdin_closes, args=(server,), daemon=True).start()
    server.run()
    logger.info("Stopped")


if __name__ == "__main__":
    main()
