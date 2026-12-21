"""The dbt command the Airflow operator builds: only flags `dbt run` accepts.

dbt-core 1.12.8 (the version `uv.lock` pins) gives `dbt run` `--select`,
`--exclude`, `--vars`, `--full-refresh` and the global flags: `--models`
exists only on `dbt list`, and `--data`/`--schema` were removed in dbt 1.0.
An argv with them fails the task with "No such option".
"""

import pytest

pytest.importorskip("airflow")

from airflow.sdk.exceptions import AirflowException

from debussy.core.deprecation import DebussyDeprecationWarning
from debussy.orchestrator.airflow.operators.dbt import DbtRunOperator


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
