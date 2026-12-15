from __future__ import annotations

import logging

from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool

from metricflow_sql.compiler.compiler import Compiler, Plan
from metricflow_sql.registry.registry import Registry
from metricflow_sql.server.compile import compile_routes
from metricflow_sql.server.registry import registry_routes

logger = logging.getLogger(__name__)


def create_compile_app(compiler: Compiler, registry: Registry | None = None) -> Starlette:
    """
    A server of `/v1/compile` (see `metricflow_sql.server.compile`), with no warehouse, and of
    `/v1/search` and `/v1/objects` over `registry`, the objects `compiler` compiles against (see
    `metricflow_sql.server.registry`).

    It compiles with `compiler` on Starlette's threadpool, so concurrent compiles share it, and
    its registry must be safe to read from several threads, e.g. an `InMemoryRegistry` that's
    no longer written.
    """

    async def compile_sql(sql: str, *, input_dialect: str, output_dialect: str) -> Plan:
        return await run_in_threadpool(
            compiler.compile,
            sql,
            read_only=True,
            input_dialect=input_dialect,
            output_dialect=output_dialect,
            with_tables=True,
        )

    return Starlette(
        routes=[*compile_routes(lambda request: compile_sql), *registry_routes(registry)]
    )
