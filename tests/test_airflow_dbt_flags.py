"""The dbt command the Airflow operator builds: only flags `dbt run` accepts.

dbt-core 1.12.8 (the version `uv.lock` pins) gives `dbt run` `--select`,
`--exclude`, `--vars`, `--full-refresh` and the global flags: `--models`
exists only on `dbt list`, and `--data`/`--schema` were removed in dbt 1.0.
An argv with them fails the task with "No such option".
"""

import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytest

pytest.importorskip("airflow")

from airflow.sdk.exceptions import AirflowException

from debussy.core.deprecation import DebussyDeprecationWarning
from debussy.orchestrator.airflow.operators.dbt import (
    DbtRunOperator,
    DebussyDbtRunOperator,
)


def _operator(**kwargs):
    return DbtRunOperator(task_id="dbt_run", **kwargs)


def test_the_command_is_the_flags_dbt_run_accepts():
    operator = _operator(
        profiles_dir="/profiles",
        target="dev",
        vars={"x": 1},
        select="my_model",
        exclude="staging.*",
        full_refresh=True,
        warn_error=True,
    )

    assert operator.dbt_command() == [
        "dbt",
        "--warn-error",
        "run",
        "--profiles-dir",
        "/profiles",
        "--target",
        "dev",
        "--vars",
        '{"x": 1}',
        "--exclude",
        "staging.*",
        "--select",
        "my_model",
        "--full-refresh",
    ]


def test_the_command_never_contains_a_flag_dbt_rejects():
    assert not {"--models", "--data", "--schema"} & set(_operator().dbt_command())


def test_models_is_the_old_name_of_select():
    with pytest.warns(DebussyDeprecationWarning, match="rename it to select"):
        operator = _operator(models="my_model")

    assert operator.select == "my_model"
    assert "--select" in operator.dbt_command()
    assert "--models" not in operator.dbt_command()


def test_models_and_select_together_fail_when_the_dag_builds():
    with pytest.raises(AirflowException, match="not models and select"):
        _operator(models="my_model", select="other")


@pytest.mark.parametrize("name", ["data", "schema"])
def test_data_and_schema_fail_when_the_dag_builds(name):
    with pytest.raises(AirflowException, match=name):
        _operator(**{name: True})


def _executed(operator, **parts):
    """The operator after its execute, with the parent's real run faked."""
    context = {
        "task_instance": SimpleNamespace(
            dag_id="sakila_transformation",
            task_id="TransformationMovement.WarehouseTransformationPhrase.dbt_run",
            run_id="manual__2026-12-22T00:00:00+00:00",
        ),
        **parts,
    }
    with patch("debussy.orchestrator.airflow.operators.dbt.DbtRunOperator.execute"):
        operator.execute(context)
    return operator


def test_the_pipelines_vars_win_over_the_context():
    operator = _executed(
        DebussyDbtRunOperator(
            task_id="dbt_run",
            project_name="sakila",
            connection_id=None,
            vars={"ds": "mine", "n": 3},
        ),
        ds="2026-01-02",
        ts="2026-01-02T00:00:00+00:00",
    )

    assert operator.vars["ds"] == "mine"
    assert operator.vars["n"] == 3
    assert operator.vars["ts"] == "2026-01-02T00:00:00+00:00"


def test_the_contexts_values_keep_their_json_types():
    operator = _executed(
        DebussyDbtRunOperator(
            task_id="dbt_run", project_name="sakila", connection_id=None
        ),
        ds="2026-01-02",
        params={"n": 3},
        logical_date=datetime(2026, 1, 2, tzinfo=UTC),
        flag=True,
        nothing=None,
    )

    assert operator.vars["params"] == {"n": 3}
    assert operator.vars["flag"] is True
    assert operator.vars["nothing"] is None
    assert operator.vars["logical_date"] == "2026-01-02 00:00:00+00:00"
    assert operator.vars["task_instance"].startswith("namespace(")
    assert json.dumps(operator.vars)


def test_select_and_exclude_are_rendered_with_the_run():
    operator = _operator(
        vars={"x": "{{ ds }}"}, select="{{ ds }}", exclude="tag_{{ ds }}"
    )

    operator.render_template_fields({"ds": "2026-01-02"})

    assert operator.vars == {"x": "2026-01-02"}
    assert operator.select == "2026-01-02"
    assert operator.exclude == "tag_2026-01-02"
