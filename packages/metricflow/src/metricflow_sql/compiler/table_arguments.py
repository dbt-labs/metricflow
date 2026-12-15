from __future__ import annotations

import logging

from sqlglot import exp

logger = logging.getLogger(__name__)

# Key into `exp.Table.meta` holding a table function's arguments, by parameter name.
TABLE_ARGUMENTS = "arguments"


def bind_table_arguments(table: exp.Table) -> None:
    """
    Turns a table function into a plain table that carries its arguments.

    A dataset's parameters are arguments of the table it is read as, e.g.
    `FROM bulk_store_sales(min_quantity => 90)` becomes `FROM bulk_store_sales`, with
    `{"min_quantity": 90}` in the table's meta for dataset expansion to render with. Must
    run before qualification, so it sees ordinary tables.
    """
    match table.this:
        case exp.Anonymous(this=name, expressions=arguments):
            bound: dict[str, exp.Expr] = {}
            for argument in arguments:
                match argument:
                    case exp.Kwarg(this=parameter, expression=value):
                        bound[parameter.name] = value
                    case _:
                        raise ValueError(
                            f"Table function arguments must be named, e.g. "
                            f"`{name}(parameter => value)`: {argument.sql()}"
                        )
            table.set("this", exp.to_identifier(name))
            table.meta[TABLE_ARGUMENTS] = bound
