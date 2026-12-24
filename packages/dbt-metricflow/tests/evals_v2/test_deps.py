"""What a piece of Jinja references, found without rendering it."""

from __future__ import annotations

from typing import Any

import pytest

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")

from dbt_common.clients.jinja import get_environment
from jinja2 import nodes

from dbt_metricflow_sql.evals_v2.deps import RUBRIC_CALLS, SQL_CALLS, JinjaError, references

Found = tuple[str, tuple[str, ...], dict[str, Any]]


def _found(template: str, calls: tuple[str, ...]) -> list[Found]:
    """Each call `references` finds: its name, string arguments and constant keyword arguments."""
    found: list[Found] = []
    for call in references(template, calls):
        assert isinstance(call.node, nodes.Name)
        args = tuple(arg.value for arg in call.args if isinstance(arg, nodes.Const))
        kwargs = {kw.key: kw.value.value for kw in call.kwargs if isinstance(kw.value, nodes.Const)}
        found.append((call.node.name, args, kwargs))
    return found


def test_every_branch_and_filter_counts() -> None:
    template = """
select 1 from {{ ref('orders') }}
{% if target.name == 'prod' %}
union all select 1 from {{ source('raw', 'payments') }}
{% else %}
union all select 1 from {{ ref('finance', 'fct_sales') }}
{% endif %}
union all select 1 from {{ ref('payments') | lower }} cross join {{ ref('customers') }}
"""
    assert _found(template, SQL_CALLS) == [
        ("ref", ("orders",), {}),
        ("source", ("raw", "payments"), {}),
        ("ref", ("finance", "fct_sales"), {}),
        ("ref", ("payments",), {}),
        ("ref", ("customers",), {}),
    ]


def test_keyword_arguments_are_kept() -> None:
    assert _found("{{ ref('orders', v=2) }} {{ ref('orders', version=3) }}", SQL_CALLS) == [
        ("ref", ("orders",), {"v": 2}),
        ("ref", ("orders",), {"version": 3}),
    ]
    # Over lines, in either kind of quote.
    assert _found('{{ ref(\n  "orders",\n  v=2\n) }}', SQL_CALLS) == [
        ("ref", ("orders",), {"v": 2})
    ]


def test_a_keyword_argument_that_is_not_a_constant_is_kept_too() -> None:
    [call] = references("{{ ref('orders', v=var('v')) }}", SQL_CALLS)
    [kwarg] = call.kwargs
    assert kwarg.key == "v"
    assert isinstance(kwarg.value, nodes.Call)


def test_a_found_call_renders() -> None:
    [call] = references("{{ ref('orders', v=1 + 1) }}", SQL_CALLS)
    template = nodes.Template([nodes.Output([call], lineno=1)], lineno=1)
    jinja = get_environment()
    template.set_environment(jinja)
    seen: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def ref(*args: Any, **kwargs: Any) -> str:
        seen.append((args, kwargs))
        return ""

    jinja.from_string(template).render({"ref": ref})
    assert seen == [(("orders",), {"v": 2})]


def test_metrics_only_where_allowed() -> None:
    template = "{{ metric('revenue') }} {{ ref('orders') }}"
    assert _found(template, SQL_CALLS) == [("ref", ("orders",), {})]
    assert _found(template, RUBRIC_CALLS) == [
        ("metric", ("revenue",), {}),
        ("ref", ("orders",), {}),
    ]


def test_calls_with_other_arguments_are_left_to_fail_when_rendered() -> None:
    template = "{{ ref(var('table')) }} {{ ref('a', var('b')) }} {{ ref(*names) }} {{ ref() }}"
    assert _found(template, SQL_CALLS) == []


def test_a_call_inside_an_argument_is_found_before_the_call() -> None:
    assert _found("{{ my_macro(ref('a')) }}", SQL_CALLS) == [("ref", ("a",), {})]


def test_dbts_own_tags_parse() -> None:
    template = """
{% call statement('x', fetch_result=True) %}
  select * from {{ ref('orders') }}
{% endcall %}
{% do log('hello') %}
"""
    assert _found(template, SQL_CALLS) == [("ref", ("orders",), {})]


def test_only_a_bare_name_is_a_reference() -> None:
    assert _found("{{ other.ref('a') }} {{ xref('b') }}", SQL_CALLS) == []


def test_text_that_is_not_jinja_is_an_error() -> None:
    with pytest.raises(JinjaError):
        references("select {{ this", SQL_CALLS)
    with pytest.raises(JinjaError):
        references("{% if x %}", SQL_CALLS)


def test_quotes_and_parentheses_inside_strings_are_arguments() -> None:
    template = "{{ ref('we)ird(name') }} {{ source('a', \"c)\") }} {{ source('a\\'b', 'c') }}"
    assert _found(template, SQL_CALLS) == [
        ("ref", ("we)ird(name",), {}),
        ("source", ("a", "c)"), {}),
        ("source", ("a'b", "c"), {}),
    ]


@pytest.mark.parametrize(
    "template",
    [
        "{# was ref('orders', v=1) #} select * from {{ ref('orders', v=2) }}",
        "select 'ref(\"orders\", v=1)' as note, * from {{ ref('orders', v=2) }}",
        "{% raw %}ref('orders', v=1){% endraw %} {{ ref('orders', v=2) }}",
        "{#- ref('orders', v=1) -#}\r\n{{ ref('orders', v=2) }}",
    ],
)
def test_a_call_s_arguments_are_not_taken_from_text_or_a_comment_before_it(template: str) -> None:
    assert _found(template, SQL_CALLS) == [("ref", ("orders",), {"v": 2})]


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        ("{# was ref('orders', v=1) #} {{ ref('orders') }}", [("ref", ("orders",), {})]),
        ("Use ref('orders', v=1) style. {{ ref('orders') }}", [("ref", ("orders",), {})]),
        (
            "{{ ref('a') }} {# ref('a', v=9) #} {{ ref('a', v=2) }}",
            [("ref", ("a",), {}), ("ref", ("a",), {"v": 2})],
        ),
        ("{% raw %}{{ ref('a', v=9) }}{% endraw %}{{ ref('a') }}", [("ref", ("a",), {})]),
        (
            "x  \n {%- if t -%}\r\n  ref('a', v=9) {{ ref('a') }}{%- endif %}",
            [("ref", ("a",), {})],
        ),
    ],
)
def test_a_call_in_text_or_a_comment_is_not_found(template: str, expected: list[Found]) -> None:
    assert _found(template, RUBRIC_CALLS) == expected


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        (
            "Compare {{ ref(var('m', 'orders')) }} with {{ ref('orders', version=2) }}",
            [("ref", ("orders",), {"version": 2})],
        ),
        (
            "{{ ref('orders') }}\n{{ ref(x, 'orders') }}{{ ref('orders', v=3) }}",
            [("ref", ("orders",), {}), ("ref", ("orders",), {"v": 3})],
        ),
    ],
)
def test_a_call_that_is_left_out_does_not_hide_a_later_one(
    template: str, expected: list[Found]
) -> None:
    assert _found(template, RUBRIC_CALLS) == expected


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        ("{{ ref('a') if ref(var('a')) else '' }}", [("ref", ("a",), {})]),
        ("{{ ref('a', v=2) if ref(var('x')) }}", [("ref", ("a",), {"v": 2})]),
    ],
)
def test_an_inline_ifs_test_is_left_out_when_it_is_not_a_reference(
    template: str, expected: list[Found]
) -> None:
    assert _found(template, RUBRIC_CALLS) == expected
