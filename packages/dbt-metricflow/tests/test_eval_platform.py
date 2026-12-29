"""`dbtsl eval-platform`, on a stand-in dbt platform."""

from __future__ import annotations

import json
import subprocess
import urllib.parse
from pathlib import Path
from typing import Any

import pytest

from tests.utils import copy_project, stand_in

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
plugin = pytest.importorskip("dbt_metricflow_sql.plugin")
cli = pytest.importorskip("dbt_metricflow_sql.cli")

TOKEN = "dbtc_token_secret"
RUNS = "/api/v1/evals/runs?environment=prod"
STARTED = (201, {"run_id": "0123456789ab", "evals": ["order_counts", "revenue"]})
RUNNING = {"run_id": "0123456789ab", "status": "running", "cases_done": 1, "cases_total": 2}
PASSED = {
    "run_id": "0123456789ab",
    "status": "passed",
    "pass_rate": 1.0,
    "cases_passed": 2,
    "cases_failed": 0,
    "cases_errored": 0,
    "cases": [
        {"eval": "order_counts", "case": "count_orders", "agent": "analyst", "status": "passed"},
        {"eval": "revenue", "case": "total", "agent": "modeled", "status": "passed"},
    ],
}
ACCOUNT = ("--account-id", "42")


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.delenv(plugin.PROJECT_ID_ENV, raising=False)
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, TOKEN)
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", tmp_path / "no-dbt-cloud" / "dbt_cloud.yml")
    monkeypatch.setattr(cli, "_POLL_SECONDS", 0)
    return copy_project("eval_nodes", tmp_path, monkeypatch)


def _dbt_args(project: Path, url: str) -> list[str]:
    # A stand-in's `http://127.0.0.1:...` can't name the Semantic Layer's host, so the var does.
    return [
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        "--vars",
        json.dumps({plugin.PUBLISH_URL_VAR: url}),
    ]


def _run(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    responses: list[Any],
    *args: str,
    host: bool = True,
) -> tuple[int, str, str, list[dict[str, Any]]]:
    """Runs `dbtsl eval-platform ARGS` against a stand-in answering `responses`."""
    with stand_in(responses) as (url, requests):
        account = ["--account-host", url, *ACCOUNT] if host else []
        code = cli.main(["eval-platform", *account, *args, *_dbt_args(project, url)])
    out, err = capsys.readouterr()
    assert TOKEN not in out
    assert TOKEN not in err
    return code, out, err, requests


def test_sends_the_checkouts_eval_files_as_one_and_prints_the_runs_page(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    code, out, _, requests = _run(
        capsys,
        project,
        [STARTED],
        "--env",
        "prod",
        "--eval",
        "order_counts",
        "--eval",
        "revenue",
    )

    assert code == 0
    [request] = requests
    assert request["method"] == "POST"
    assert request["path"] == f"{RUNS}&eval=order_counts&eval=revenue&trigger=person"
    assert request["headers"]["Authorization"] == f"Bearer {TOKEN}"
    sent = request["body"]
    assert set(sent) == {"agents", "evals"}
    # Every properties file's, finance/revenue.yml's included.
    assert {"analyst", "modeled"} <= {agent["name"] for agent in sent["agents"]}
    assert {"order_counts", "revenue"} <= {item["name"] for item in sent["evals"]}
    assert out.splitlines()[0] == "Started eval run 0123456789ab: order_counts, revenue"
    assert out.splitlines()[1].endswith("/context-layer/42/evals/runs/0123456789ab")


def test_the_run_records_what_started_it(
    capsys: pytest.CaptureFixture[str], project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    subprocess.run(["git", "init", "-q", str(project)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(project),
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "c",
        ],
        check=True,
    )
    head = subprocess.run(
        ["git", "-C", str(project), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()
    monkeypatch.setenv("CI", "true")
    pr = "https://github.com/acme/analytics/pull/42"

    _, _, _, [request] = _run(capsys, project, [STARTED], "--env", "prod", "--pull-request", pr)
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(request["path"]).query)
    assert (query["trigger"], query["commit"], query["pull_request"]) == (["ci"], [head], [pr])

    _, _, _, [request] = _run(
        capsys, project, [STARTED], "--env", "prod", "--trigger", "schedule", "--commit", "abc1234"
    )
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(request["path"]).query)
    assert (query["trigger"], query["commit"]) == (["schedule"], ["abc1234"])
    assert "pull_request" not in query


@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--commit", "zzz"),
        ("--commit", "abc12"),
        ("--pull-request", "not-a-url"),
        ("--pull-request", "http://github.com/a/b/pull/1"),
        ("--pull-request", "https://"),
        ("--pull-request", "https://github.com/a b"),
    ],
)
def test_a_bad_commit_or_pull_request_is_refused_before_anything_is_sent(
    capsys: pytest.CaptureFixture[str], project: Path, flag: str, value: str
) -> None:
    with pytest.raises(SystemExit) as exit_:
        _run(capsys, project, [], "--env", "prod", flag, value)
    assert exit_.value.code == 2
    assert f"argument {flag}" in capsys.readouterr().err


def test_an_upper_case_commit_is_sent_in_lower_case(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    _, _, _, [request] = _run(capsys, project, [STARTED], "--env", "prod", "--commit", "ABC1234")
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(request["path"]).query)
    assert query["commit"] == ["abc1234"]


def test_an_edited_eval_file_is_sent_as_it_is_now(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    rubric = project / "models" / "rubric.yml"
    rubric.write_text(
        rubric.read_text().replace("evals:", "evals:\n  - name: just_added\n    cases: []", 1)
    )

    _, _, _, [request] = _run(capsys, project, [STARTED], "--env", "prod")

    assert "just_added" in {item["name"] for item in request["body"]["evals"]}


def test_wait_reads_the_run_until_it_ends_and_prints_its_results(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    code, out, err, requests = _run(
        capsys, project, [STARTED, RUNNING, RUNNING, PASSED], "--env", "prod", "--wait"
    )

    assert code == 0
    assert [(r["method"], r["path"]) for r in requests[1:]] == [
        ("GET", "/api/v1/evals/runs/0123456789ab")
    ] * 3
    assert err == "1/2 cases done\n"
    assert out.splitlines()[2:] == [
        "Eval run 0123456789ab: passed, pass rate 100% (2 passed, 0 failed, 0 errors)",
        "  passed  order_counts / count_orders (analyst)",
        "  passed  revenue / total (modeled)",
    ]


def test_wait_reads_again_after_a_failed_read(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    failed = (502, {"message": "the dbt evals API failed"})

    code, _, _, requests = _run(
        capsys, project, [STARTED, failed, failed, PASSED], "--env", "prod", "--wait"
    )

    assert code == 0
    assert len(requests) == 4


def test_wait_stops_after_three_failed_reads_in_a_row(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    failed = (502, {"message": "the dbt evals API failed"})

    code, _, err, requests = _run(
        capsys, project, [STARTED, failed, failed, failed], "--env", "prod", "--wait"
    )

    assert code == 1
    assert len(requests) == 4
    assert err == "MetricFlow: the dbt evals API failed\n"


def test_wait_reports_an_unexpected_report_without_a_traceback(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    ended = {"run_id": "0123456789ab", "status": "passed", "cases": [{"eval": "e"}]}

    code, _, err, _ = _run(capsys, project, [STARTED, ended], "--env", "prod", "--wait")

    assert code == 1
    assert err.startswith("MetricFlow: unexpected eval run report")


@pytest.mark.parametrize("status", ["failed", "error"])
def test_wait_exits_non_zero_unless_the_run_passed(
    capsys: pytest.CaptureFixture[str], project: Path, status: str
) -> None:
    ended = {"run_id": "0123456789ab", "status": status, "error": "no gateway"}

    code, out, _, _ = _run(capsys, project, [STARTED, ended], "--env", "prod", "--wait")

    assert code == 1
    assert out.splitlines()[2:] == [f"Eval run 0123456789ab: {status}", "error: no gateway"]


def test_wait_gives_up_after_its_timeout_and_leaves_the_run_going(
    capsys: pytest.CaptureFixture[str], project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = iter([0.0, 0.5, 2.0])
    monkeypatch.setattr(cli.time, "monotonic", lambda: next(clock))

    code, _, err, requests = _run(
        capsys,
        project,
        [STARTED, RUNNING, RUNNING],
        "--env",
        "prod",
        "--wait",
        "--timeout",
        "1",
    )

    assert code == 1
    assert len(requests) == 3
    assert err.endswith("Stopped waiting after 1 seconds; the run goes on: see its page above.\n")


def test_the_account_and_token_come_from_dbt_cloud_yml(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(plugin.PUBLISH_TOKEN_ENV)
    path = tmp_path / "dbt_cloud.yml"
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", path)

    with stand_in([STARTED]) as (url, requests):
        # The file's token goes only to its account's own Semantic Layer, never to the var's server.
        monkeypatch.setattr(plugin, "_semantic_layer_url", lambda host: url)
        path.write_text(
            "context:\n  active-project: '7'\nprojects:\n"
            f"  - project-id: '7'\n    account-id: '42'\n"
            f"    account-host: ab123.us1.dbt.com\n    token-value: file_{TOKEN}\n"
        )
        code = cli.main(
            [
                "eval-platform",
                "--env",
                "prod",
                "--project-dir",
                str(project),
                "--profiles-dir",
                str(project),
            ]
        )

    assert code == 0
    [request] = requests
    assert request["path"] == f"{RUNS}&trigger=person"
    assert request["headers"]["Authorization"] == f"Bearer file_{TOKEN}"


def test_the_apis_reason_is_printed_when_it_refuses(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    refused = (422, {"detail": "The file has no evals"})

    code, _, err, _ = _run(capsys, project, [refused], "--env", "prod")

    assert code == 1
    assert err == "MetricFlow: The file has no evals\n"


def test_the_servers_control_characters_are_not_printed(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    started = (201, {"run_id": "run\x1b]8;;https://evil.example\x07", "evals": ["a\x1b[2Jb"]})

    code, out, _, _ = _run(capsys, project, [started], "--env", "prod")

    assert code == 0
    assert "\x1b" not in out
    assert "\x07" not in out
    assert out.splitlines()[0] == "Started eval run run]8;;https://evil.example: a[2Jb"


def test_a_project_without_evals_sends_nothing(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(plugin.PROJECT_ID_ENV, raising=False)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, TOKEN)
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", tmp_path / "no-dbt-cloud" / "dbt_cloud.yml")
    shop = copy_project("shop", tmp_path, monkeypatch)

    code, _, err, requests = _run(capsys, shop, [], "--env", "prod")

    assert code == 1
    assert "the project has no evals" in err
    assert requests == []


def test_the_environment_defaults_to_the_one_the_project_publishes_to(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    code, _, _, [request] = _run(capsys, project, [STARTED])

    assert code == 0
    assert request["path"] == "/api/v1/evals/runs?environment=main&trigger=person"


def test_without_an_environment_nothing_is_sent(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    code, _, err, requests = _run(capsys, project, [], "--env", "")

    assert code == 1
    assert "pass `--env`" in err
    assert requests == []


def test_a_bad_project_id_fails_neither_eval_platform_nor_config(
    capsys: pytest.CaptureFixture[str], project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(plugin.PROJECT_ID_ENV, "abc")

    code, _, _, [request] = _run(capsys, project, [STARTED], "--env", "prod")

    assert code == 0
    assert request["path"] == f"{RUNS}&trigger=person"
    url = "https://ab123.us1.dbt.com"
    config = cli._load_project_config(_dbt_args(project, url))  # noqa: SLF001
    assert plugin.dbt_cloud_account(config, url, "42").account_id == 42


def test_an_unexpected_answer_is_an_error_not_a_traceback(
    capsys: pytest.CaptureFixture[str], project: Path
) -> None:
    code, _, err, _ = _run(capsys, project, [(201, {"status": "ok"})], "--env", "prod")

    assert code == 1
    assert err.startswith("MetricFlow: unexpected answer starting an eval run")


def test_the_vars_server_gets_only_the_environments_token(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(plugin.PUBLISH_TOKEN_ENV)
    path = tmp_path / "dbt_cloud.yml"
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", path)
    path.write_text(
        "context:\n  active-project: '7'\nprojects:\n  - project-id: '7'\n    account-id: '42'\n"
        f"    account-host: ab123.us1.dbt.com\n    token-value: file_{TOKEN}\n"
    )

    code, _, err, requests = _run(capsys, project, [STARTED], host=False)

    assert code == 1
    assert plugin.PUBLISH_TOKEN_ENV in err
    assert requests == []
