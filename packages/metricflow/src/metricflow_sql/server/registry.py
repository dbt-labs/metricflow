"""The JSON API reading a registry's objects: searching them, and looking them up by id.

    GET /v1/search?q=return+rate&limit=10&offset=0&type=Metric&type=Page
    -> 200 {"results": [{"id": "f:...", "type": "Metric", "label": "...", "description": "...",
                         "parent": "t:...", "score": 1.0},
                        {"id": "p:...", "type": "Page", ..., "section": [...], "text": "..."}],
            "total": 42, "next_offset": 10}

    GET /v1/objects?id=metric:sales:revenue&id=p:homepage
    -> 200 {"objects": {"metric:sales:revenue": {...}, "p:homepage": null}}

Each handler opens the registry a `RequestRegistryFactory` selects for the request, e.g. the
environment its caller is admitted to, off the event loop, as registries block. Errors are
`{"message": "..."}`, with a 400 for a bad request.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from typing import Any

from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import BaseRoute, Route

from metricflow_sql.objects.base import Id
from metricflow_sql.registry.registry import OBJECT_TYPES, Registry
from metricflow_sql.server.http import ApiError, Handler, endpoint, json_response
from metricflow_sql.server.serde import hit_to_json, object_to_json

logger = logging.getLogger(__name__)

RegistryFactory = Callable[[], AbstractContextManager[Registry]]
RequestRegistryFactory = Callable[[Request], RegistryFactory]

DEFAULT_SEARCH_LIMIT = 10
MAX_SEARCH_LIMIT = 100
MAX_BATCH_IDS = 100

type BatchLookup[T] = Callable[[Registry, Sequence[Id]], Mapping[Id, T | None]]

_OBJECT_TYPES_BY_LOWERCASE = {name.lower(): name for name in OBJECT_TYPES}

MISSING_SEARCH_QUERY = "Missing query parameter `q`"


def parse_search_types(names: Sequence[str]) -> frozenset[str] | None:
    """
    The `OBJECT_TYPES` that `names` name, case-insensitively, e.g. `metric` for `Metric`; None,
    keeping every type, when `names` is empty. Raises `ValueError` for a name that isn't a type.
    """
    if not names:
        return None
    types: set[str] = set()
    for name in names:
        object_type = _OBJECT_TYPES_BY_LOWERCASE.get(name.strip().lower())
        if object_type is None:
            raise ValueError(
                f"Unknown object type '{name}'. Types: {', '.join(sorted(OBJECT_TYPES))}"
            )
        types.add(object_type)
    return frozenset(types)


def search_to_json(
    registry: Registry,
    query: str,
    limit: int,
    offset: int,
    types: frozenset[str] | None,
) -> dict[str, Any]:
    """
    One page of a search, as the search APIs return it: its `results`, the `total` matching
    chunks across every page, and the `next_offset` to pass for the next page, null on the last.
    """
    results = registry.search(query, limit, offset=offset, types=types)
    end = offset + len(results.hits)
    return {
        "results": [hit_to_json(hit, registry.dialect) for hit in results.hits],
        "total": results.total,
        "next_offset": end if end < results.total else None,
    }


async def read_registry[T](registry_factory: RegistryFactory, read: Callable[[Registry], T]) -> T:
    """Runs `read` against a freshly opened registry, off the event loop - registries block."""

    def run() -> T:
        with registry_factory() as registry:
            return read(registry)

    return await run_in_threadpool(run)


async def read_batch[T](
    registry_factory: RegistryFactory,
    keys: list[str],
    lookup: BatchLookup[T],
    to_json: Callable[[T, str], Any],
) -> dict[str, Any]:
    """
    Looks up the ids `keys` name in one batch, as JSON keyed like the input.

    Keys are what the caller passed, e.g. an alias like `metric:a:b`, which can differ from the
    id it names, and whose names are read as the registry normalizes names. Values are None
    where `lookup` has none. Raises `ValueError` for a key that isn't an id.
    """

    def read(registry: Registry) -> dict[str, Any]:
        dialect = registry.dialect
        ids_by_key = {
            key: Id.resolve(key, dialect, registry.normalization_strategy) for key in keys
        }
        values = lookup(registry, list(dict.fromkeys(ids_by_key.values())))
        return {
            key: None if (value := values[object_id]) is None else to_json(value, dialect)
            for key, object_id in ids_by_key.items()
        }

    return await read_registry(registry_factory, read)


def batch_endpoint[T](
    result_key: str,
    lookup: BatchLookup[T],
    to_json: Callable[[T, str], Any],
    registry_factory: RequestRegistryFactory,
) -> Handler:
    """
    A handler looking up the ids given as repeated `id` query parameters, e.g.
    `?id=metric:sales:revenue&id=p:homepage`, returning `{result_key: {id: value or null}}`.
    """

    @endpoint
    async def handler(request: Request) -> Response:
        keys = request.query_params.getlist("id")
        if not 1 <= len(keys) <= MAX_BATCH_IDS:
            raise ApiError(400, f"Pass between 1 and {MAX_BATCH_IDS} `id` query parameters")
        try:
            values = await read_batch(registry_factory(request), keys, lookup, to_json)
        except ValueError as error:
            raise ApiError(400, str(error)) from error
        return json_response({result_key: values})

    return handler


def objects_endpoint(registry_factory: RequestRegistryFactory) -> Handler:
    """Object lookup with the registry selected per request (see `batch_endpoint`)."""
    return batch_endpoint(
        "objects", lambda registry, ids: registry.get_objects(ids), object_to_json, registry_factory
    )


def _int_parameter(request: Request, name: str, default: int) -> int:
    try:
        return int(request.query_params.get(name, default))
    except ValueError as error:
        raise ApiError(400, f"Query parameter `{name}` must be an integer") from error


def search_endpoint(registry_factory: RequestRegistryFactory) -> Handler:
    """
    Search, `?q=<query>&limit=<n>&offset=<n>`, with the registry selected per request. Repeated
    `type` parameters, e.g. `&type=Metric&type=Calculation`, keep only objects of those types.
    """

    @endpoint
    async def handler(request: Request) -> Response:
        query = request.query_params.get("q", "").strip()
        if not query:
            raise ApiError(400, MISSING_SEARCH_QUERY)
        limit = _int_parameter(request, "limit", DEFAULT_SEARCH_LIMIT)
        if not 1 <= limit <= MAX_SEARCH_LIMIT:
            raise ApiError(400, f"Query parameter `limit` must be between 1 and {MAX_SEARCH_LIMIT}")
        offset = _int_parameter(request, "offset", 0)
        if offset < 0:
            raise ApiError(400, "Query parameter `offset` must not be negative")
        try:
            types = parse_search_types(request.query_params.getlist("type"))
        except ValueError as error:
            raise ApiError(400, str(error)) from error

        results = await read_registry(
            registry_factory(request),
            lambda registry: search_to_json(registry, query, limit, offset, types),
        )
        return json_response(results)

    return handler


def registry_routes(registry: Registry | None) -> list[BaseRoute]:
    """
    `/v1/search` and `/v1/objects` over one `registry`, which must be safe to read from several
    threads, e.g. an `InMemoryRegistry` that's no longer written. Without one, e.g. for a dbt
    project that declares no semantics, search finds nothing and every id names nothing.
    """
    if registry is None:
        return [
            Route("/v1/search", _empty_search, methods=["GET"]),
            Route("/v1/objects", _no_objects, methods=["GET"]),
        ]
    served = registry

    def factory(request: Request) -> RegistryFactory:
        return lambda: nullcontext(served)

    return [
        Route("/v1/search", search_endpoint(factory), methods=["GET"]),
        Route("/v1/objects", objects_endpoint(factory), methods=["GET"]),
    ]


@endpoint
async def _empty_search(request: Request) -> Response:
    if not request.query_params.get("q", "").strip():
        raise ApiError(400, MISSING_SEARCH_QUERY)
    return json_response({"results": [], "total": 0, "next_offset": None})


@endpoint
async def _no_objects(request: Request) -> Response:
    keys = request.query_params.getlist("id")
    if not 1 <= len(keys) <= MAX_BATCH_IDS:
        raise ApiError(400, f"Pass between 1 and {MAX_BATCH_IDS} `id` query parameters")
    return json_response({"objects": dict.fromkeys(keys)})
