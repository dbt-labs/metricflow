"""Metricflow HTTP client: compiling, publishing, searching, reading objects, and querying."""

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from email.message import Message
from http.client import HTTPResponse
from typing import Any, cast

logger = logging.getLogger(__name__)

_TIMEOUT_SECONDS = 10
# Bundles can be large, and the server reads one as it syncs it.
_PUBLISH_TIMEOUT_SECONDS = 300
_INDEX_REFRESH_TIMEOUT_SECONDS = 20
# Starting an eval run checks the token with dbt Cloud and the evals with dbt platform, then starts it.
_EVAL_RUN_TIMEOUT_SECONDS = 60
# The header naming a publish's catalog, the MetricFlow environment to query the bundle in, e.g.
# `prod`: on the request, the one to publish to, if any; on the response, the one published to.
CATALOG_HEADER = "X-Dbt-Catalog"
# The header of a publish's request naming the dbt Cloud profile the environment runs as, if the
# publish creates it.
PROFILE_HEADER = "X-Dbt-Profile"
# The header naming the catalog, i.e. the environment, a query, compile, search or lookup reads, as
# Trino's protocol names a session's catalog, e.g. `prod`. Without it, the server reads its default.
TRINO_CATALOG_HEADER = "X-Trino-Catalog"
# The header naming the dialect a query's semantic SQL is written in, e.g. `bigquery`. Without it,
# the server reads it as Trino's; it answers one it doesn't know with an error.
DIALECT_HEADER = "X-Dbt-Dialect"
# Trino's protocol requires a user; the server identifies the caller by its token instead.
_TRINO_USER_HEADER = "X-Trino-User"
_TRINO_USER = "dbtsl"


class MetricFlowError(Exception):
    """A request to a MetricFlow server failed: it's unreachable, or it rejected the request."""


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """
    Follows no redirect, so a 3xx raises `HTTPError`: urllib would otherwise send the redirect's
    host the request's headers, e.g. `Authorization`.
    """

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:  # noqa: PLR6301
        return None


# For the server's requests and the upload alike.
_OPENER = urllib.request.build_opener(_NoRedirectHandler)


@dataclass(frozen=True)
class Compiled:
    """Warehouse SQL compiled from semantic SQL."""

    sql: str
    # The physical tables `sql` reads, by their parts, e.g. `("analytics", "main", "orders")`.
    tables: tuple[tuple[str, ...], ...]
    # Whether the semantic SQL was `EXPLAIN <query>`, so `sql` is its result, not SQL to run.
    explain: bool = False


def compile_sql(url: str, sql: str, dialect: str, input_dialect: str | None = None) -> Compiled:
    """
    Metricflow SQL, in `input_dialect` if given, else the warehouse's `dialect`, to warehouse SQL,
    pretty-printed.
    """
    response = _request(
        url,
        "POST",
        "/v1/compile",
        {"sql": sql, "input_dialect": input_dialect or dialect, "output_dialect": dialect},
    ).body
    return Compiled(
        sql=str(response["sql"]),
        tables=tuple(tuple(str(part) for part in table) for table in response.get("tables", [])),
        explain=bool(response.get("explain", False)),
    )


@dataclass(frozen=True)
class Published:
    """A bundle published to a MetricFlow server."""

    name: str
    version: int
    # False if the server already had this bundle, as its current version.
    changed: bool
    # The catalog it was published to, if the server names one, e.g. `prod`.
    catalog: str | None = None


def publish_bundle(
    url: str,
    name: str,
    archive: bytes,
    headers: Mapping[str, str] | None = None,
) -> Published:
    """
    Publishes the zip `archive` of a bundle to the server at `url`, as the next version of
    the bundle `name`: uploads it through the URL the server gives, then asks the server to
    publish it. `headers`, e.g. credentials, go with each request to the server, and never
    with the upload.
    """
    timeout = _PUBLISH_TIMEOUT_SECONDS
    upload = _request(
        url, "POST", "/api/v1/bundles/uploads", {"size": len(archive)}, timeout, headers
    ).body
    upload_url = str(upload["url"])
    # Only the headers the server gives: the URL is the store's, e.g. S3's, which mustn't see
    # the server's credentials.
    put = urllib.request.Request(
        upload_url, data=archive, headers=dict(upload["headers"]), method=str(upload["method"])
    )
    # Named by its host: the URL itself carries a signature.
    parts = urllib.parse.urlsplit(upload_url)
    _send(put, f"{parts.scheme}://{parts.netloc}", timeout)
    path = f"/api/v1/bundles/{urllib.parse.quote(name, safe='')}"
    response = _request(url, "PUT", path, {"ref": upload["ref"]}, timeout, headers)
    result = response.body
    return Published(
        name=str(result["name"]),
        version=int(result["version"]),
        changed=bool(result["changed"]),
        catalog=response.headers.get(CATALOG_HEADER) or None,
    )


def refresh_indexes(url: str, headers: Mapping[str, str], invocation_id: str) -> None:
    """Refresh the indexes in the deployment job's linked environment."""
    _request(
        url,
        "POST",
        "/api/v1/indexes/refresh",
        {"invocation_id": invocation_id},
        timeout=_INDEX_REFRESH_TIMEOUT_SECONDS,
        headers=headers,
    )


@dataclass(frozen=True)
class EvalRun:
    """An eval run dbt platform started."""

    run_id: str
    evals: tuple[str, ...]


def start_eval_run(
    url: str,
    environment: str,
    headers: Mapping[str, str],
    evals: Mapping[str, Any],
    eval_names: Sequence[str] = (),
    started_from: Mapping[str, str | None] | None = None,
) -> EvalRun:
    """
    Starts a run of `evals`, an eval file in dbt v2's layout, on dbt platform: only `eval_names`, if
    given. The MetricFlow server at `url` takes the account from the token and runs the evals on
    the dbt environment linked to `environment`. `started_from` is what the run records about what
    started it: `trigger`, `commit` and `pull_request`, each left out when None.
    """
    query = urllib.parse.urlencode(
        [
            ("environment", environment),
            *(("eval", n) for n in eval_names),
            *((k, v) for k, v in (started_from or {}).items() if v is not None),
        ]
    )
    response = _request(
        url,
        "POST",
        f"/api/v1/evals/runs?{query}",
        evals,
        timeout=_EVAL_RUN_TIMEOUT_SECONDS,
        headers=headers,
    ).body
    try:
        return EvalRun(run_id=str(response["run_id"]), evals=tuple(map(str, response["evals"])))
    except (KeyError, TypeError):
        raise MetricFlowError(f"unexpected answer starting an eval run: {response}") from None


def eval_run(url: str, headers: Mapping[str, str], run_id: str) -> dict[str, Any]:
    """An eval run's status and, once it ends, its results, from the MetricFlow server at `url`."""
    response = _request(
        url,
        "GET",
        f"/api/v1/evals/runs/{urllib.parse.quote(run_id, safe='')}",
        headers=headers,
    ).body
    if type(response) is not dict or not isinstance(response.get("status"), str):
        raise MetricFlowError(f"unexpected answer reading eval run {run_id}: {response}")
    return response


@dataclass(frozen=True)
class SearchHit:
    """A chunk of an object of the semantic layer that matched a search."""

    # The object's id, e.g. `p:homepage`, to look it up by.
    id: str
    # The object's type, e.g. `Metric`, label, description, and `parent`, the id of the table it
    # lives on. Servers before these fields send none of them.
    type: str | None
    label: str | None
    description: str | None
    parent: str | None
    score: float
    # A page's matching passage and its heading trail within the page, e.g. `("Sales", "Metrics")`.
    # Servers send them only for pages, and earlier ones for every object.
    section: tuple[str, ...] = ()
    text: str | None = None


def search(
    url: str, query: str, limit: int, headers: Mapping[str, str] | None = None
) -> tuple[SearchHit, ...]:
    """The chunks of the semantic layer's objects that match `query`, best first."""
    params = urllib.parse.urlencode({"q": query, "limit": limit})
    response = _request(url, "GET", f"/v1/search?{params}", headers=headers).body
    return tuple(
        SearchHit(
            id=str(hit["id"]),
            type=_optional_str(hit.get("type")),
            label=_optional_str(hit.get("label")),
            description=_optional_str(hit.get("description")),
            parent=_optional_str(hit.get("parent")),
            score=float(hit.get("score", 0.0)),
            section=tuple(str(heading) for heading in hit.get("section", [])),
            text=_optional_str(hit.get("text")),
        )
        for hit in response["results"]
    )


def _optional_str(value: Any) -> str | None:
    return None if value is None else str(value)


def get_objects(
    url: str, ids: Sequence[str], headers: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """
    The semantic layer's objects, as JSON, by the ids given, e.g. `p:homepage` or an alias such as
    `metric:sales:revenue`: None for an id naming no object.
    """
    params = urllib.parse.urlencode([("id", object_id) for object_id in ids])
    response = _request(url, "GET", f"/v1/objects?{params}", headers=headers).body
    return dict(response["objects"])


# The prefixes of Trino's numeric types, e.g. `decimal(10,2)`, whose values Trino sends as strings.
_TRINO_NUMERIC_TYPES = ("tinyint", "smallint", "integer", "bigint", "real", "double", "decimal")


@dataclass(frozen=True)
class QueryResult:
    """A query's result."""

    columns: tuple[str, ...]
    rows: tuple[tuple[Any, ...], ...]
    # Whether each column is numeric, e.g. to align it to the right.
    numeric: tuple[bool, ...]


def run_query(
    url: str,
    sql: str,
    headers: Mapping[str, str] | None = None,
    input_dialect: str | None = None,
) -> QueryResult:
    """
    Runs the semantic SQL `sql` on the server at `url`, over Trino's client protocol: submits it
    to `/v1/statement`, then follows each response's `nextUri` until there is none, collecting its
    rows. A `nextUri` is requested from `url`'s own scheme and host, whatever it names, so
    `headers`, e.g. credentials, never go elsewhere. `sql` is read in `input_dialect`, e.g.
    `bigquery`, if given, else as Trino's. Raises `MetricFlowError` if the query fails.
    """
    request_headers = {**(headers or {}), _TRINO_USER_HEADER: _TRINO_USER}
    if input_dialect:
        request_headers[DIALECT_HEADER] = input_dialect
    results = _request(
        url,
        "POST",
        "/v1/statement",
        sql.encode(),
        headers=request_headers,
        content_type="text/plain",
    ).body
    columns: tuple[str, ...] = ()
    numeric: tuple[bool, ...] = ()
    rows: list[tuple[Any, ...]] = []
    while True:
        error = results.get("error")
        if error is not None:
            raise MetricFlowError(str(error.get("message") or error))
        if results.get("columns") and not columns:
            columns = tuple(str(column["name"]) for column in results["columns"])
            numeric = tuple(
                str(column.get("type", "")).lower().startswith(_TRINO_NUMERIC_TYPES)
                for column in results["columns"]
            )
        rows.extend(tuple(row) for row in results.get("data") or [])
        next_uri = results.get("nextUri")
        if not next_uri:
            return QueryResult(columns=columns, rows=tuple(rows), numeric=numeric)
        # Only the path and query, e.g. `/v1/statement/executing/<id>?page=1`.
        parts = urllib.parse.urlsplit(str(next_uri))
        path = parts.path + (f"?{parts.query}" if parts.query else "")
        results = _request(url, "GET", path, headers=request_headers).body


@dataclass(frozen=True)
class _Response:
    """A JSON response from the server."""

    body: dict[str, Any]
    headers: Message


def _request(
    url: str,
    method: str,
    path: str,
    body: Mapping[str, Any] | bytes | None = None,
    timeout: float = _TIMEOUT_SECONDS,
    headers: Mapping[str, str] | None = None,
    content_type: str = "application/json",
) -> _Response:
    """
    Sends a request to the server at `url`, returning its JSON response. A mapping `body` is sent
    as JSON, and bytes as they are, as `content_type`; None sends no body.
    """
    parts = urllib.parse.urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise MetricFlowError(f"invalid URL `{url}`: it must be like http://localhost:8080")
    data: bytes | None
    if body is None:
        data = None
    elif type(body) is bytes:
        data = body
    else:
        data = json.dumps(body).encode()
    request_headers = dict(headers or {})
    if data is not None:
        request_headers["Content-Type"] = content_type
    request = urllib.request.Request(
        f"{url.rstrip('/')}{path}", data=data, headers=request_headers, method=method
    )
    content, response_headers = _send(request, url, timeout)
    return _Response(body=json.loads(content), headers=response_headers)


def _send(request: urllib.request.Request, url: str, timeout: float) -> tuple[bytes, Message]:
    """
    Sends `request`, returning the response's body and headers. A redirect is an error, naming its
    host.
    """
    try:
        with cast("HTTPResponse", _OPENER.open(request, timeout=timeout)) as response:
            return response.read(), response.headers
    except urllib.error.HTTPError as e:
        location = e.headers.get("Location")
        if 300 <= e.code < 400 and location:
            # Named by its host, as the upload's URL is: a `Location` can carry a signature. A
            # relative one, e.g. `/other`, is on the request's host.
            parts = urllib.parse.urlsplit(urllib.parse.urljoin(request.full_url, location))
            raise MetricFlowError(
                f"redirected ({e.code}) to {parts.scheme}://{parts.netloc}, not followed"
            ) from e
        raise MetricFlowError(_error_message(e.read())) from e
    # `URLError` (refused, DNS) and timeouts, which a read can raise unwrapped, are both `OSError`s.
    except OSError as e:
        raise MetricFlowError(f"unreachable at {url}: {e}") from e


def _error_message(content: bytes) -> str:
    """
    The message of an error response, e.g. `{"message": "..."}` or FastAPI's `{"detail": "..."}`,
    else its raw body.
    """
    text = content.decode(errors="replace")
    try:
        body = json.loads(text)
    except ValueError:
        return text
    message: Any | None = None
    if type(body) is dict:
        message = body.get("message", body.get("error", body.get("detail")))
    return text if message is None else str(message)
