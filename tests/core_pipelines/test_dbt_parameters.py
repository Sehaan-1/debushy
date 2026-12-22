"""`dbt_run_parameters` carries only flags the `dbt run` command accepts.

`models` is the old name of `select`: accepted with a deprecation warning and
translated. `data` and `schema` were `dbt test` flags that dbt 1.0 removed, so
a pipeline that sets them fails when it loads instead of failing at run time
with dbt's "No such option".
"""

from types import SimpleNamespace

import inject
import pytest

from debussy.core.config.composition import ConfigComposition
from debussy.core.contracts.workflow import PWorkflowService
from debussy.core.deprecation import DebussyDeprecationWarning
from debussy.pipeline.data_transformation.motif import DbtRunMotif
from debussy.pipeline.data_transformation.movement_parameters import DbtParameters


def test_defaults_are_a_run_of_the_whole_project():
    params = DbtParameters(dir="./dbt")

    assert params.dir == "./dbt"
    assert params.select is None
    assert params.models is None
    assert params.data is False
    assert params.schema is False


def test_models_is_the_old_name_of_select():
    with pytest.warns(DebussyDeprecationWarning, match="rename it to select"):
        params = DbtParameters(dir="./dbt", models="my_model")

    assert params.select == "my_model"
    assert params.models is None


def test_models_and_select_together_fail():
    with pytest.raises(ValueError, match="not models and select"):
        DbtParameters(dir="./dbt", models="my_model", select="other")


@pytest.mark.parametrize("name", ["data", "schema"])
def test_data_and_schema_fail_when_the_pipeline_loads(name):
    with pytest.raises(ValueError, match=f"dbt_run_parameters.{name}"):
        DbtParameters(dir="./dbt", **{name: True})


@pytest.fixture
def dbt_motif():
    """The injection a motif is built with: a config that has a warehouse."""
    config = SimpleNamespace(
        environment=SimpleNamespace(warehouse_connection_id="warehouse_connection")
    )

    def bind(binder):
        binder.bind(ConfigComposition, config)
        binder.bind(PWorkflowService, object())

    inject.clear_and_configure(bind)
    yield
    inject.clear()


def test_the_task_describes_a_run_with_the_accepted_flags_only(dbt_motif):
    parameters = DbtParameters(dir="./dbt", models="my_model")
    motif = DbtRunMotif(dbt_run_parameters=parameters, movement_name="sakila")

    (spec,) = motif.tasks()

    assert spec.action == "dbt.run"
    assert spec.params["select"] == "my_model"
    assert spec.params["project_name"] == "sakila"
    assert spec.params["connection_id"] == "warehouse_connection"
    assert not {"models", "data", "schema"} & set(spec.params)


def test_the_task_templates_its_vars_and_selection(dbt_motif):
    parameters = DbtParameters(dir="./dbt", select="{{ ds }}")
    motif = DbtRunMotif(dbt_run_parameters=parameters, movement_name="sakila")

    (spec,) = motif.tasks()

    assert spec.templated == {"vars", "select", "exclude"}
