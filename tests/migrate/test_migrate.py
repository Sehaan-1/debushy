"""``debussy migrate`` on the 1.x examples of tag v1.2.0 (project and bucket
names replaced), compared with the committed result, plus each rewrite."""

import io
import os
import shutil
import warnings
from pathlib import Path

import pytest

from debussy.cli import main
from debussy.cli.migrate.pipelines import Migrated, migrate_pipeline
from debussy.cli.migrate.templates import rewrite_jinja
from debussy.core.config.loading import composition_type_of, load_yaml_pipeline
from debussy.core.config.pipeline import ConfigPipeline, pipeline_from_config
from debussy.core.deprecation import DebussyDeprecationWarning

FIXTURES = Path(__file__).parent / "fixtures"
V1 = FIXTURES / "v1"
MIGRATED = FIXTURES / "v1_migrated"
UPDATE = os.environ.get("DEBUSSY_UPDATE_SNAPSHOTS") == "1"


def run(*args) -> tuple[int, str]:
    out = io.StringIO()
    code = main(["migrate", *map(str, args)], out=out)
    return code, out.getvalue()


@pytest.fixture
def project(tmp_path):
    root = tmp_path / "dags"
    shutil.copytree(V1, root)
    return root


def _tree(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): path.read_text()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_the_1x_examples_migrate_to_the_committed_result(project):
    code, output = run(project, "--write")
    assert code == 0, output
    if UPDATE:
        shutil.rmtree(MIGRATED, ignore_errors=True)
        shutil.copytree(project, MIGRATED)
    assert _tree(project) == _tree(MIGRATED)


def test_migrating_twice_changes_nothing(project):
    run(project, "--write")
    before = _tree(project)
    code, output = run(project, "--check")
    assert code == 0
    assert "Would change 0 file(s)" in output
    assert _tree(project) == before


def test_without_write_nothing_changes_and_check_fails(project):
    before = _tree(project)
    code, output = run(project, "--check", "--diff")
    assert code == 1
    assert "Run with --write to apply" in output
    assert "+pipeline:" in output
    assert _tree(project) == before
    code, _ = run(project)
    assert code == 0


def test_the_report_lists_what_is_left_by_hand(project):
    _, output = run(project)
    assert "mysql_sakila_ingestion_yamless.py" in output
    assert "import of debussy_concert.core.service.injection" in output
    assert "guessed from the keys: check it" in output
    assert "deleted: debussy_dags.py loads" in output


def test_easy_setup_files_go_and_custom_code_stays(project):
    run(project, "--write")
    ingestion = project / "examples/data_ingestion/mysql_sakila_ingestion"
    assert not (ingestion / "mysql_sakila_ingestion_daily.py").exists()
    assert (ingestion / "mysql_sakila_ingestion_yamless.py").exists()
    assert (ingestion / "mysql_sakila_ingestion_daily_old_setup.py").exists()
    loader = (project / "debussy_dags.py").read_text()
    assert "pipelines_dir='examples'" in loader
    assert "environment_file='examples/environment.yaml'" in loader


def _pipelines(root: Path) -> list[Path]:
    return sorted(
        path
        for path in root.rglob("*.yaml")
        if path.name.startswith("composition") and composition_type_of(path)
    )


def test_every_migrated_pipeline_loads_without_warnings(project, monkeypatch):
    run(project, "--write")
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(project))
    environment = project / "examples/environment.yaml"
    pipelines = _pipelines(project)
    assert len(pipelines) == 10
    for path in pipelines:
        with warnings.catch_warnings():
            warnings.simplefilter("error", DebussyDeprecationWarning)
            config, _ = load_yaml_pipeline(path, environment)
        assert config.pipeline.id


def test_the_dag_ids_do_not_change(project, monkeypatch):
    pytest.importorskip("airflow")
    import yaml

    from debussy.orchestrator.airflow.dag.loader import build_dag

    run(project, "--write")
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(project))
    environment = project / "examples/environment.yaml"
    for path in _pipelines(project):
        old = yaml.safe_load((V1 / path.relative_to(project)).read_text())
        config, composition_cls = load_yaml_pipeline(path, environment)
        dag = build_dag(config, composition_cls)
        assert dag.dag_id == old["dag_parameters"]["dag_id"]
        assert dag.catchup == old["dag_parameters"].get("catchup", False)
        assert dag.max_active_runs == old["dag_parameters"].get("max_active_runs", 16)


# ---------------------------------------------------------------------------
# Rewrites
# ---------------------------------------------------------------------------
def migrate_text(text: str, setup=None) -> Migrated:
    return migrate_pipeline(Path("/p/pipe.yaml"), text, setup, Path("/p"))


def test_dbt_run_parameters_models_becomes_select():
    migrated = migrate_text(
        "composition_type: dbt_transformation\n"
        "name: x\n"
        "transformation_parameters:\n"
        "  - name: m\n"
        "    dbt_run_parameters:\n"
        "      dir: ./dbt\n"
        "      models: my_model\n"
    )
    assert "      select: my_model" in migrated.new
    assert any("models -> select" in change for change in migrated.changes)


def test_dbt_run_parameters_data_and_schema_are_left_by_hand():
    migrated = migrate_text(
        "composition_type: dbt_transformation\n"
        "name: x\n"
        "transformation_parameters:\n"
        "  - name: m\n"
        "    dbt_run_parameters:\n"
        "      dir: ./dbt\n"
        "      data: true\n"
    )
    assert "      data: true" in migrated.new
    assert any("dbt_run_parameters.data" in note for note in migrated.manual)


def test_template_names_change_only_inside_jinja():
    text = (
        "query: SELECT execution_date, '{{ execution_date }}' AS d\n"
        "end: '{{ next_execution_date }}'\n"
        "doubled: x = '{{{{ execution_date }}}}'\n"
        "ts: '{{ dag_run.start_date.strftime(\"%Y\") }}'\n"
        "p: \"{{ macros.ds_format(execution_date, '%Y-%m-%dT%H:%M:%S+00:00', '%Y%m%d%H') }}\"\n"
    )
    new, changes = rewrite_jinja(text)
    assert new == (
        "query: SELECT execution_date, '{{ logical_date }}' AS d\n"
        "end: '{{ data_interval_end }}'\n"
        "doubled: x = '{{{{ logical_date }}}}'\n"
        "ts: '{{ run_start.strftime(\"%Y\") }}'\n"
        "p: \"{{ logical_date.strftime('%Y%m%d%H') }}\"\n"
    )
    assert len(changes) == 4


def test_the_pipeline_section_keeps_comments_and_moves_airflow_keys():
    text = (
        "composition_type: rdbms_ingestion\n"
        "name: n\n"
        "dag_parameters:  # the DAG\n"
        "  dag_id: n\n"
        "  catchup: false  # no backfill\n"
        "  schedule_interval: '@daily'\n"
        "  start_date: {year: 2022, month: 1, day: 1}\n"
        "  dagrun_timeout: 60\n"
        "  default_args:\n"
        "    owner: me\n"
        "    retries: 2\n"
        "ingestion_parameters: []\n"
    )
    migrated = migrate_text(text)
    assert migrated.new == (
        "composition_type: rdbms_ingestion\n"
        "name: n\n"
        "pipeline:  # the DAG\n"
        "  id: n\n"
        "  schedule: '@daily'\n"
        "  start_date: {year: 2022, month: 1, day: 1}\n"
        "  retries: 2\n"
        "  airflow:\n"
        "    catchup: false  # no backfill\n"
        "    dagrun_timeout: 60\n"
        "    default_args:\n"
        "      owner: me\n"
        "movements: []\n"
    )


def test_default_args_with_only_retries_disappears():
    text = "name: n\ndag_parameters:\n  dag_id: n\n  default_args:\n    retries: 1\n"
    migrated = migrate_text(
        text, {"composition_type": "rdbms_ingestion", "source": "x"}
    )
    assert "default_args" not in migrated.new
    assert "  retries: 1\n" in migrated.new
    assert "airflow" not in migrated.new


def test_dataproc_settings_become_the_spark_engine():
    text = (
        "composition_type: rdbms_ingestion\n"
        "secret_manager_uri: projects/p/secrets/s\n"
        "dataproc_serverless_config:\n"
        "  subnet: s\n"
        "  pip_packages: [google-cloud-secret-manager]\n"
        "  spark_jars_packages:\n"
        "    - gs://b/mysql.jar\n"
        "    - org.postgresql:postgresql:42.4.0\n"
        "  pyspark_script: gs://b/jdbc_to_gcs_hash_key_serverless.py\n"
        "pipeline:\n"
        "  id: n\n"
    )
    migrated = migrate_text(text)
    assert migrated.new == (
        "composition_type: rdbms_ingestion\n"
        "source:\n"
        "  connection: projects/p/secrets/s\n"
        "engine:\n"
        "  type: spark\n"
        "  runner: dataproc_serverless\n"
        "  options:\n"
        "    subnet: s\n"
        "  packages:\n"
        "  - org.postgresql:postgresql:42.4.0\n"
        "  jar_file_uris:\n"
        "  - gs://b/mysql.jar\n"
        "pipeline:\n"
        "  id: n\n"
    )


def test_old_reverse_etl_types_and_destinations():
    text = (
        "composition_type: reverse_etl_bigquery_to_mysql\n"
        "pipeline:\n  id: n\n"
        "extraction_movements:\n"
        "  - name: m\n"
        "    destination_type: rdbms\n"
    )
    migrated = migrate_text(text)
    assert "composition_type: reverse_etl_warehouse_to_rdbms\n" in migrated.new
    assert "    destination_type: mysql\n" in migrated.new


def test_variables_of_1x():
    text = (
        "composition_type: rdbms_ingestion\n"
        "pipeline:\n  id: n\n"
        "a: ${DEBUSSY_CONCERT__DAGS_FOLDER}/schemas/t.yaml\n"
        "b: ${DEBUSSY_CONCERT__DAGS_FOLDER}/../other/t.yaml\n"
        "c: ${DEBUSSY_CONCERT__PROJECT}\n"
        "d: gs://${DEBUSSY__ARTIFACT_BUCKET}/x\n"
    )
    migrated = migrate_text(text)
    assert "a: ${DEBUSSY__PIPELINE_FOLDER}/schemas/t.yaml\n" in migrated.new
    assert "b: ${DEBUSSY__DAGS_FOLDER}/../other/t.yaml\n" in migrated.new
    assert "c: ${DEBUSSY__PROJECT}\n" in migrated.new
    assert "d: ${DEBUSSY__ARTIFACT_BUCKET}/x\n" in migrated.new


def test_os_env_prefix_from_the_window_variables():
    text = (
        "name: n\nsource_type: mysql\n"
        "dag_parameters:\n  dag_id: n\n"
        "ingestion_parameters:\n"
        "  - name: t\n"
        "    q: \"'{{ ${SALES_WINDOW_START} }}' and '{{ ${SALES_WINDOW_END} }}'\"\n"
    )
    migrated = migrate_text(text)
    assert migrated.new.startswith(
        "composition_type: rdbms_ingestion\nos_env_prefix: SALES\n"
    )


def test_inline_dag_parameters_is_left_by_hand():
    migrated = migrate_text("composition_type: x\ndag_parameters: {dag_id: n}\n")
    assert "dag_parameters: {dag_id: n}" in migrated.new
    assert any("inline" in step for step in migrated.manual)


# ---------------------------------------------------------------------------
# The pipeline section
# ---------------------------------------------------------------------------
def test_dag_parameters_warns_and_keeps_the_dag_arguments():
    config = {"dag_parameters": {"dag_id": "n", "catchup": True, "schedule": None}}
    with pytest.warns(DebussyDeprecationWarning, match="debussy migrate"):
        pipeline = pipeline_from_config(config, "p.yaml")
    assert pipeline.id == "n"
    assert pipeline.options("airflow") == {"catchup": True}


def test_both_sections_fail():
    with pytest.raises(ValueError, match="Set pipeline only"):
        pipeline_from_config({"pipeline": {"id": "n"}, "dag_parameters": {}}, "p")


def test_an_unknown_pipeline_key_names_the_neutral_keys():
    with pytest.raises(ValueError, match="pipeline.airflow.catchup"):
        ConfigPipeline.from_dict({"id": "n", "catchup": True})


def test_dag_arguments_of_the_neutral_keys():
    pytest.importorskip("airflow")
    import datetime as dt

    from debussy.orchestrator.airflow.dag.arguments import dag_arguments

    pipeline = ConfigPipeline.from_dict(
        {
            "id": "n",
            "tags": ["a:b"],
            "timezone": "America/Sao_Paulo",
            "start_date": {"year": 2022, "month": 1, "day": 1},
            "retries": 2,
            "retry_delay": 30,
            "airflow": {"catchup": False, "default_args": {"owner": "me"}},
        }
    )
    arguments = dag_arguments(pipeline)
    assert arguments["tags"] == ["a:b"]
    assert arguments["start_date"].utcoffset() == dt.timedelta(hours=-3)
    assert arguments["catchup"] is False
    assert arguments["default_args"] == {
        "owner": "me",
        "retries": 2,
        "retry_delay": dt.timedelta(seconds=30),
    }
    clash = ConfigPipeline.from_dict(
        {"id": "n", "schedule": "@daily", "airflow": {"schedule": "@hourly"}}
    )
    with pytest.raises(ValueError, match="not both"):
        dag_arguments(clash)


def test_python_configs_take_the_old_dag_parameters():
    from debussy.core.config.dag_parameters import ConfigDagParameters
    from debussy.pipeline.reverse_etl.config import ConfigReverseEtl

    old = ConfigDagParameters(dag_id="n", catchup=True, schedule="@daily")
    with pytest.warns(DebussyDeprecationWarning, match="pass pipeline="):
        config = ConfigReverseEtl(
            name="n",
            description="d",
            dag_parameters=old,
            extraction_movements=[],
            environment=None,
        )
    assert config.pipeline.id == "n"
    assert config.pipeline.schedule == "@daily"
    assert config.pipeline.options("airflow") == {"catchup": True}
    with pytest.warns(DebussyDeprecationWarning, match="read config.pipeline"):
        assert config.dag_parameters.dag_id == "n"
