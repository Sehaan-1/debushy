"""The ``debussy`` command."""

import argparse
import io
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from debussy import cli
from debussy.cli import find_environment_file, main, parse_datetime, parse_param

REPO_ROOT = Path(__file__).resolve().parents[1]
DEMO = str(REPO_ROOT / "tests/resource/local_pipeline.py") + ":pipeline"
BIGQUERY_INCR = str(
    REPO_ROOT / "examples/data_ingestion/bigquery_ingestion_incr/composition.yaml"
)
DBT_EXAMPLE = str(
    REPO_ROOT / "examples/data_transformation/sakila_transformation/composition.yaml"
)


def run_cli(*argv):
    out = io.StringIO()
    code = main(list(argv), out=out)
    return code, out.getvalue()


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DEBUSSY__PROJECT", "p")
    monkeypatch.delenv("DEBUSSY__DAGS_FOLDER", raising=False)
    # The warehouse a validate reads comes from the pipeline's environment,
    # not from a test that loaded one earlier.
    monkeypatch.delenv("DEBUSSY__WAREHOUSE", raising=False)


def test_validate_a_pipeline_that_runs_locally():
    code, out = run_cli("validate", DEMO)
    assert code == 0
    assert out == "demo: valid, 3 tasks can run locally\n"


def test_plan_prints_the_tasks_in_order():
    code, out = run_cli("plan", DEMO)
    assert code == 0
    lines = out.splitlines()
    assert lines[0] == "Pipeline demo: 3 tasks"
    assert lines[1].startswith("1. Demo.Hello.Greet.greet  [")
    assert lines[1].endswith("greet]")
    assert lines[2].startswith("2. Demo.Hello.Greet.shout  [")
    assert lines[2].endswith("shout]  (after 1)")
    assert lines[3].startswith("3. Demo.Hello.Stamp.path  [")
    assert len(lines) == 4


def test_plan_json():
    code, out = run_cli("plan", DEMO, "--json")
    data = json.loads(out)
    assert code == 0
    assert data["dag_id"] == "demo"
    assert [task["id"] for task in data["tasks"]] == [
        "Demo.Hello.Greet.greet",
        "Demo.Hello.Greet.shout",
        "Demo.Hello.Stamp.path",
    ]
    assert data["problems"] == []


def test_run_writes_a_summary(tmp_path):
    code, out = run_cli(
        "run",
        DEMO,
        "--logical-date",
        "2026-11-26",
        "--param",
        "name=debussy",
        "--param",
        "fail=no",
        "--run-id",
        "r:1",
        "-q",
    )
    assert code == 0, out
    summary_path = tmp_path / ".debussy/local/runs/demo/r-1.json"
    assert (
        f"demo: success (3 success). Summary: {Path('.debussy/local/runs/demo/r-1.json')}"
        in out
    )
    summary = json.loads(summary_path.read_text())
    assert summary["run_id"] == "r:1"
    assert summary["params"] == {"name": "debussy", "fail": "no"}
    assert summary["tasks"][1]["result"] == "HELLO DEBUSSY 2026-11-26"


def test_run_failure(tmp_path):
    summary = tmp_path / "out.json"
    code, out = run_cli(
        "run",
        DEMO,
        "--param",
        "name=x",
        "--param",
        "fail=yes",
        "--summary",
        str(summary),
        "-q",
    )
    assert code == 1
    assert "demo: failed (1 failed, 1 success, 1 upstream_failed)" in out
    assert "Demo.Hello.Greet.shout: RuntimeError: asked to fail" in out
    assert json.loads(summary.read_text())["state"] == "failed"


def test_yaml_pipelines():
    code, out = run_cli("validate", BIGQUERY_INCR, "--root", str(REPO_ROOT))
    assert code == 0
    assert out == "bigquery_ingestion_incr: valid, 7 tasks can run locally\n"

    code, out = run_cli("plan", BIGQUERY_INCR, "--root", str(REPO_ROOT))
    assert code == 0
    assert "Pipeline bigquery_ingestion_incr: 7 tasks" in out
    assert "[warehouse.load]" in out


def test_a_dbt_pipeline_validates_for_airflow(monkeypatch):
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/local/bin/dbt")

    code, out = run_cli("validate", DBT_EXAMPLE, "--root", str(REPO_ROOT))
    assert code == 0
    assert "sakila_transformation: valid, " in out
    assert "run on Airflow only" in out
    assert "no local implementation of action 'dbt.run'" in out

    code, out = run_cli("plan", DBT_EXAMPLE, "--root", str(REPO_ROOT))
    assert code == 0
    assert "Cannot run locally (1 problem(s))" in out

    code, out = run_cli("run", DBT_EXAMPLE, "--root", str(REPO_ROOT), "-q")
    assert code == 1
    assert "cannot run 'sakila_transformation'" in out


def test_validate_names_a_missing_dbt_project(tmp_path, monkeypatch):
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/local/bin/dbt")
    profiles = tmp_path / "dbt_profiles"
    profiles.mkdir()
    (profiles / "profiles.yml").write_text(
        "bigquery_warehouse:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      method: oauth\n"
    )
    pipeline = tmp_path / "dbt_broken.yaml"
    pipeline.write_text(
        "composition_type: dbt_transformation\n"
        "name: dbt_broken\n"
        "pipeline:\n"
        "  id: dbt_broken\n"
        "movements:\n"
        "  - name: m\n"
        "    dbt_run_parameters:\n"
        "      dir: ./no_such_dbt_project\n"
        f"      profiles_dir: {profiles}\n"
    )

    code, out = run_cli(
        "validate", str(pipeline), "--env", str(REPO_ROOT / "examples/environment.yaml")
    )

    assert code == 1
    assert "dbt_broken: 1 problem(s)" in out
    assert "no dbt_project.yml in ./no_such_dbt_project" in out


def test_validate_says_when_dbt_is_not_installed(monkeypatch):
    monkeypatch.setattr(shutil, "which", lambda name: None)

    code, out = run_cli("validate", DBT_EXAMPLE, "--root", str(REPO_ROOT))

    assert code == 1
    assert "sakila_transformation: 1 problem(s)" in out
    assert "'dbt' is not installed" in out


def _write_dbt_pipeline(name: str, flag: str) -> Path:
    pipeline = Path(f"{name}.yaml")
    pipeline.write_text(
        "composition_type: dbt_transformation\n"
        f"name: {name}\n"
        "pipeline:\n"
        f"  id: {name}\n"
        "transformation_parameters:\n"
        "  - name: sakila\n"
        "    dbt_run_parameters:\n"
        "      dir: ./sakila_dbt\n"
        f"      {flag}\n"
    )
    return pipeline


def _plan_dbt(pipeline: Path):
    return run_cli(
        "plan", str(pipeline), "--env", str(REPO_ROOT / "examples/environment.yaml")
    )


def test_dbt_run_parameters_data_fails_to_load(capsys):
    pipeline = _write_dbt_pipeline("dbt_data", "data: true")

    code, _ = _plan_dbt(pipeline)

    assert code == 2
    assert "dbt_run_parameters.data" in capsys.readouterr().err


def test_dbt_run_parameters_models_loads_with_a_warning(capsys):
    pipeline = _write_dbt_pipeline("dbt_models", "models: my_model")

    code, out = _plan_dbt(pipeline)

    assert code == 0
    assert "Cannot run locally" in out
    assert "rename it to select" in capsys.readouterr().err


def test_load_errors_exit_with_2(capsys, tmp_path):
    assert run_cli("plan", "missing.yaml")[0] == 2
    assert "No such file: missing.yaml" in capsys.readouterr().err

    pipeline = tmp_path / "p.yaml"
    pipeline.write_text("composition_type: bigquery_ingestion\n")
    assert run_cli("plan", str(pipeline))[0] == 2
    assert "No environment.yaml found" in capsys.readouterr().err

    assert run_cli("plan", "nomodule_xyz:thing")[0] == 2
    assert run_cli("plan", "missing.py:thing")[0] == 2


def test_find_environment_file(tmp_path):
    (tmp_path / "environment.yaml").write_text("project: p\n")
    nested = tmp_path / "a" / "b"
    nested.mkdir(parents=True)
    pipeline = nested / "p.yaml"
    pipeline.write_text("")

    assert find_environment_file(pipeline) == (tmp_path / "environment.yaml").resolve()


def test_parse_param():
    assert parse_param("n=3") == ("n", 3)
    assert parse_param("flag=true") == ("flag", True)
    assert parse_param("ratio=0.5") == ("ratio", 0.5)
    assert parse_param("answer=no") == ("answer", "no")
    assert parse_param("s=a b") == ("s", "a b")
    assert parse_param("empty=") == ("empty", "")
    assert parse_param("d={a: 1}") == ("d", "{a: 1}")
    with pytest.raises(argparse.ArgumentTypeError):
        parse_param("novalue")


def test_parse_datetime():
    assert parse_datetime("2026-11-26") == datetime(2026, 11, 26, tzinfo=UTC)
    assert (
        parse_datetime("2026-11-26T03:00:00-03:00").utcoffset().total_seconds()
        == -10800
    )
    with pytest.raises(argparse.ArgumentTypeError):
        parse_datetime("yesterday")


def test_version(capsys):
    with pytest.raises(SystemExit) as exit_:
        main(["--version"])
    assert exit_.value.code == 0
    assert capsys.readouterr().out.strip()


def test_resume_reruns_what_failed_with_the_same_run_start(tmp_path):
    """Issue #35: a partial reprocessing keeps run_start, so paths
    built from it point at the files of the original run."""
    first = tmp_path / "first.json"
    code, _ = run_cli(
        "run",
        DEMO,
        "--param",
        "name=x",
        "--param",
        "fail=yes",
        "--summary",
        str(first),
        "-q",
    )
    assert code == 1
    original = json.loads(first.read_text())

    code, out = run_cli(
        "run",
        DEMO,
        "--resume",
        str(first),
        "--param",
        "name=x",
        "--param",
        "fail=no",
        "-q",
    )

    assert code == 0, out
    resumed = json.loads(first.read_text())  # updated in place
    tasks = {task["task_id"]: task for task in resumed["tasks"]}
    assert resumed["state"] == "success"
    assert resumed["run_id"] == original["run_id"]
    assert resumed["run_start"] == original["run_start"]
    assert resumed["params"] == {"name": "x", "fail": "no"}
    # greet kept its earlier result and was not run again.
    assert tasks["Demo.Hello.Greet.greet"] == original["tasks"][0]
    assert tasks["Demo.Hello.Greet.shout"]["result"].startswith("HELLO X ")
    assert tasks["Demo.Hello.Stamp.path"]["result"] == (
        f"landing/_ingestion_ts={datetime.fromisoformat(original['run_start'])}"
    )

    code, out = run_cli("run", DEMO, "--resume", str(first))
    assert code == 0
    assert "nothing to run" in out


def test_only_and_from(tmp_path):
    summary = tmp_path / "s.json"
    code, out = run_cli(
        "run", DEMO, "--only", "*.path", "--summary", str(summary), "-q"
    )
    assert code == 0, out
    states = [task["state"] for task in json.loads(summary.read_text())["tasks"]]
    assert states == ["skipped", "skipped", "success"]

    code, out = run_cli(
        "run",
        DEMO,
        "--from",
        "Demo.Hello.Greet.shout",
        "--param",
        "fail=no",
        "--summary",
        str(summary),
        "-q",
    )
    assert code == 0, out
    states = [task["state"] for task in json.loads(summary.read_text())["tasks"]]
    assert states == ["skipped", "success", "success"]


def test_resume_rejects_new_dates(tmp_path):
    first = tmp_path / "first.json"
    run_cli(
        "run",
        DEMO,
        "--param",
        "name=x",
        "--param",
        "fail=yes",
        "--summary",
        str(first),
        "-q",
    )
    assert (
        run_cli("run", DEMO, "--resume", str(first), "--logical-date", "2026-01-01")[0]
        == 2
    )
    assert run_cli("run", DEMO, "--resume", str(tmp_path / "missing.json"))[0] == 2
    assert run_cli("run", DEMO, "--only", "nothing-matches")[0] == 2


@pytest.mark.parametrize("flag", ["-h", "--help"])
def test_help_flags_show_the_commands(flag, capsys):
    with pytest.raises(SystemExit) as exit_info:
        cli.main([flag])
    assert exit_info.value.code == 0
    out = capsys.readouterr().out
    assert all(name in out for name in ("init", "env", "validate", "plan", "run"))


@pytest.mark.parametrize("flag", ["-v", "--version"])
def test_version_flags_show_the_version(flag, capsys):
    from debussy import __version__

    with pytest.raises(SystemExit) as exit_info:
        cli.main([flag])
    assert exit_info.value.code == 0
    assert capsys.readouterr().out.strip() == f"debussy {__version__}"


def test_no_command_shows_the_commands():
    out = io.StringIO()
    assert cli.main([], out=out) == cli.EXIT_OK
    assert "COMMAND" in out.getvalue()


def test_local_runs_in_the_local_home(tmp_path, monkeypatch):
    """--local points storage and the warehouse at the local home, which
    DEBUSSY__LOCAL__HOME moves; the summary goes to its runs folder."""
    from debussy.provider.cloud import nocloud

    home = tmp_path / "home"
    monkeypatch.setenv("DEBUSSY__LOCAL__HOME", str(home))
    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, "")  # restored after
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, "")
    code, out = run_cli(
        "run",
        DEMO,
        "--local",
        "--param",
        "name=x",
        "--param",
        "fail=no",
        "--run-id",
        "r1",
        "-q",
    )
    assert code == 0, out
    assert nocloud.storage_root() == home / "data/storage"
    assert nocloud.warehouse_path() == home / "data/warehouse.duckdb"
    assert (home / "runs/demo/r1.json").exists()


def test_explicit_paths_win_over_local(tmp_path, monkeypatch):
    from debussy.provider.cloud import nocloud

    monkeypatch.setenv(nocloud.STORAGE_ROOT_VARIABLE, "")
    monkeypatch.setenv(nocloud.WAREHOUSE_VARIABLE, "")
    code, out = run_cli(
        "run",
        DEMO,
        "--local",
        "--warehouse",
        "dw.duckdb",
        "--param",
        "name=x",
        "--param",
        "fail=no",
        "-q",
    )
    assert code == 0, out
    assert nocloud.storage_root() == tmp_path / ".debussy/local/data/storage"
    assert nocloud.warehouse_path() == tmp_path / "dw.duckdb"


def test_plan_tree_nests_the_groups_and_numbers_the_tasks():
    code, out = run_cli("plan", DEMO, "--format", "tree")
    assert code == 0
    lines = out.splitlines()
    assert lines[0] == "Pipeline demo: 3 tasks"
    assert lines[1] == "└── Demo (movement)"
    assert lines[2] == "    └── Hello (phrase)"
    assert lines[3] == "        ├── Greet (motif)"
    assert lines[4].startswith("        │   ├── 1. greet  [")
    # A task that only follows the line above it shows no "after".
    assert lines[5].startswith("        │   └── 2. shout  [")
    assert "after" not in lines[5]
    assert lines[6] == "        └── Stamp (motif)"
    assert lines[7].startswith("            └── 3. path  [")
    assert len(lines) == 8


def test_plan_mermaid_draws_groups_as_subgraphs():
    code, out = run_cli("plan", DEMO, "--format", "mermaid")
    assert code == 0
    lines = out.splitlines()
    assert lines[:5] == [
        "---",
        "config:",
        "  flowchart:",
        "    wrappingWidth: 600",
        "---",
    ]
    assert lines[5] == "flowchart LR"
    assert '  subgraph g1["Demo (movement)"]' in lines
    assert "    direction LR" in lines
    assert any(line.strip().startswith('t1("1. greet<br/>') for line in lines)
    assert "  t1 --> t2" in lines
    assert sum(line.strip().startswith("subgraph") for line in lines) == sum(
        line.strip() == "end" for line in lines
    )


def test_plan_dot_draws_groups_as_clusters():
    code, out = run_cli("plan", DEMO, "--format", "dot")
    assert code == 0
    assert out.startswith('digraph "demo" {\n')
    assert out.rstrip().endswith("}")
    assert "subgraph cluster_1 {" in out
    assert 'label="Demo (movement)";' in out
    assert "t1 -> t2;" in out
    assert out.count("{") == out.count("}")


def test_plan_json_flag_is_the_json_format():
    assert run_cli("plan", DEMO, "--json") == run_cli("plan", DEMO, "--format", "json")


def test_graph_labels_escape_quotes():
    from debussy.cli.graph import render_dot, render_mermaid

    data = {
        "dag_id": 'say "hi"',
        "groups": {"M": {"kind": "movement", "parent": None}},
        "tasks": [
            {
                "id": 'M.a"b',
                "group": "M",
                "action": "x",
                "upstream": [],
                "always_run": False,
            }
        ],
    }
    assert 'digraph "say \\"hi\\""' in render_dot(data)
    assert "a#quot;b" in render_mermaid(data)
