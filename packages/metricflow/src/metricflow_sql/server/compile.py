"""Compiles semantic SQL to warehouse SQL without running it, e.g. for dbt to build.

    POST /v1/compile {
        "sql": "SELECT AGG(revenue) FROM sales",
        "input_dialect": "bigquery",
        "output_dialect": "bigquery"
    }
    -> 200 {
        "sql": "SELECT SUM(amount) ...",
        "tables": [["warehouse", "main", "sales"]],
        "explain": false
    }
       or 400 {"error": "..."}

`input_dialect` is the SQL's, and `output_dialect` the compiled SQL's, e.g. both a warehouse's
for dbt: no Trino in the path. `tables` are the physical tables the compiled SQL reads, by
their parts as written, e.g. for dbt to order the model after the models that build them.
`explain` is true for `EXPLAIN <query>`, whose `sql` is the query's compiled SQL: its result,
rather than SQL to run.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import Protocol

from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import SqlglotError
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import BaseRoute, Route

from metricflow_sql.compiler.compiler import Plan
from metricflow_sql.server.errors import UserError

logger = logging.getLogger(__name__)


class Compile(Protocol):
    """Compiles `sql` as `Compiler.compile` does `with_tables`."""

    def __call__(self, sql: str, *, input_dialect: str, output_dialect: str) -> Awaitable[Plan]: ...


# A request's `Compile`, e.g. against the environment the request names.
CompileFor = Callable[[Request], Compile]


def compile_routes(compile_for: CompileFor) -> list[BaseRoute]:
    """
    The `/v1/compile` route, compiling with `compile_for(request)`.

    `compile_for` is called before the body is read, so an exception it raises fails the request
    rather than being answered as a bad body.
    """

    async def post_compile(request: Request) -> JSONResponse:
        compile_sql = compile_for(request)
        body = await request.json()
        for key in ("input_dialect", "output_dialect"):
            try:
                # Checked as sqlglot reads it, then passed on as text.
                Dialect.get_or_raise(body.get(key))
            except ValueError as e:
                return JSONResponse({"error": f"Invalid `{key}`: {e}"}, status_code=400)
        try:
            plan = await compile_sql(
                body["sql"],
                input_dialect=body["input_dialect"],
                output_dialect=body["output_dialect"],
            )
        except KeyError as e:
            return JSONResponse({"error": f"Missing `{e.args[0]}`"}, status_code=400)
        except (SqlglotError, UserError, ValueError) as e:
            logger.info("compile failed: %s", e)
            return JSONResponse({"error": str(e)}, status_code=400)
        logger.info("Compiled:\n%s\n=>\n%s", body["sql"].strip(), plan.out_sql)
        assert plan.tables is not None, "compiled `with_tables`"
        return JSONResponse(
            {
                "sql": plan.out_sql,
                "tables": [list(table) for table in plan.tables],
                "explain": plan.explain,
            }
        )

    return [Route("/v1/compile", post_compile, methods=["POST"])]
