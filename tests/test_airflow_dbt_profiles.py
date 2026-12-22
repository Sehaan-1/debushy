"""The dbt operator: a private profiles file, and the connection's keyfile.

The credentials path of every dbt run: the copy of ``profiles.yml`` stays
private (below), and the operator injects the Airflow connection's service
account into it, failing with the connection or the key named instead of a
bare ``KeyError`` or ``TypeError``.
"""

import json
import os
import stat
from types import SimpleNamespace

import pytest
from yaml import safe_load

pytest.importorskip("airflow")

from airflow.sdk.exceptions import AirflowException

from debussy.orchestrator.airflow.operators import dbt
from debussy.orchestrator.airflow.operators.dbt import DebussyDbtRunOperator

PROFILES = "sakila:\n  target: dev\n  outputs:\n    dev:\n      method: oauth\n"


def mode(path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


@pytest.fixture
def operator(tmp_path, monkeypatch):
    profiles = tmp_path / "project"
    profiles.mkdir()
    (profiles / "profiles.yml").write_text(PROFILES)
    monkeypatch.setattr(
        DebussyDbtRunOperator,
        "tmp_folder_template",
        str(tmp_path / "work" / "{project_name}_dbt") + "/",
    )
    return DebussyDbtRunOperator(
        task_id="dbt_run",
        project_name="sakila",
        connection_id=None,
        profiles_dir=str(profiles),
    )


def test_the_profiles_copy_is_private(operator):
    operator.update_profiles()

    copy = operator.base_path / "profiles.yml"
    assert mode(operator.base_path) == 0o700
    assert mode(copy) == 0o600
    assert copy.read_text().startswith("sakila:")


def test_a_folder_and_file_left_open_by_an_earlier_version_are_closed(operator):
    operator.base_path.mkdir(parents=True, mode=0o755)
    os.chmod(operator.base_path, 0o755)  # noqa: S103 - what an earlier version left
    copy = operator.base_path / "profiles.yml"
    copy.write_text("old")
    os.chmod(copy, 0o644)

    operator.update_profiles()

    assert mode(operator.base_path) == 0o700
    assert mode(copy) == 0o600
    assert "old" not in copy.read_text()


def test_a_linked_folder_is_refused(operator, tmp_path):
    other = tmp_path / "other"
    other.mkdir()
    operator.base_path.parent.mkdir(parents=True)
    os.symlink(other, str(operator.base_path).rstrip("/"))

    with pytest.raises(AirflowException, match="not a directory of this user"):
        operator.update_profiles()

    assert list(other.iterdir()) == []


@pytest.mark.parametrize("fails", [False, True])
def test_the_run_folder_is_removed_when_dbt_ends(operator, monkeypatch, fails):
    seen = []

    def run(self, context):
        seen.append(
            self.base_path.exists() and (self.base_path / "profiles.yml").exists()
        )
        if fails:
            raise AirflowException("dbt command failed")

    monkeypatch.setattr(dbt.DbtRunOperator, "execute", run)

    if fails:
        with pytest.raises(AirflowException, match="dbt command failed"):
            operator.execute(context())
    else:
        operator.execute(context())

    assert seen == [True]
    # The whole folder, not only the copy: a per-run folder left behind
    # would fill /tmp with every run.
    assert not operator.base_path.exists()


# ---------------------------------------------------------------------------
# One folder per task instance: nothing shared, nothing outside the template
# ---------------------------------------------------------------------------


def context(
    dag_id="sakila_transformation",
    run_id="manual__2026-12-22T00:00:00+00:00",
):
    """The parts of an execute context the run's folder is built from."""
    return {
        "task_instance": SimpleNamespace(
            dag_id=dag_id,
            task_id="TransformationMovement.WarehouseTransformationPhrase.dbt_run",
            run_id=run_id,
        )
    }


def test_the_run_folder_belongs_to_one_task_instance(monkeypatch, tmp_path):
    """Pipelines sharing a movement name never share a folder."""
    first = connected_operator(tmp_path, monkeypatch)
    second = connected_operator(tmp_path, monkeypatch)
    mock_connection(
        monkeypatch, {"keyfile_dict": json.dumps({"type": "service_account"})}
    )
    seen = []

    def run(self, context):
        seen.append((self.base_path, (self.base_path / "profiles.yml").exists()))

    monkeypatch.setattr(dbt.DbtRunOperator, "execute", run)

    first.execute(context(dag_id="one", run_id="run-a"))
    first.execute(context(dag_id="one", run_id="run-b"))
    second.execute(context(dag_id="two", run_id="run-a"))

    paths = [path for path, _ in seen]
    assert len(set(paths)) == 3
    assert all(copied for _, copied in seen)
    assert all(path.is_relative_to(tmp_path / "work") for path in paths)
    # Removed with the task, so a run cannot leave its credentials in /tmp.
    assert not any(path.exists() for path in paths)


@pytest.mark.parametrize("project_name", ["../../escape5x", "a/b/c", ".."])
def test_a_project_name_cannot_leave_the_template_folder(
    monkeypatch, tmp_path, project_name
):
    profiles = tmp_path / "project"
    profiles.mkdir()
    (profiles / "profiles.yml").write_text(PROFILES)
    monkeypatch.setattr(
        DebussyDbtRunOperator,
        "tmp_folder_template",
        str(tmp_path / "work" / "{project_name}_dbt") + "/",
    )
    operator = DebussyDbtRunOperator(
        task_id="dbt_run",
        project_name=project_name,
        connection_id=None,
        profiles_dir=str(profiles),
    )
    monkeypatch.setattr(dbt.DbtRunOperator, "execute", lambda self, context: None)

    operator.execute(context())

    assert operator.base_path.is_relative_to(tmp_path / "work")
    assert ".." not in operator.base_path.relative_to(tmp_path / "work").parts
    # The name the escape would have created, outside the template folder.
    assert not (tmp_path.parent / "escape5x_dbt").exists()


def test_execute_without_a_task_instance_says_what_the_folder_needs(
    operator, monkeypatch
):
    monkeypatch.setattr(dbt.DbtRunOperator, "execute", lambda self, context: None)

    with pytest.raises(AirflowException, match="task instance"):
        operator.execute({})


# ---------------------------------------------------------------------------
# The keyfile the operator injects from the Airflow connection
# ---------------------------------------------------------------------------

PROFILES_SA = (
    "sakila:\n"
    "  target: dev\n"
    "  outputs:\n"
    "    dev:\n"
    "      method: service-account-json\n"
    "      project: my-project\n"
    "    ci:\n"
    "      method: oauth\n"
)


def connected_operator(tmp_path, monkeypatch, profiles=PROFILES_SA):
    profiles_dir = tmp_path / "project"
    profiles_dir.mkdir(exist_ok=True)
    (profiles_dir / "profiles.yml").write_text(profiles)
    monkeypatch.setattr(
        DebussyDbtRunOperator,
        "tmp_folder_template",
        str(tmp_path / "work" / "{project_name}_dbt") + "/",
    )
    return DebussyDbtRunOperator(
        task_id="dbt_run",
        project_name="sakila",
        connection_id="gcp",
        profiles_dir=str(profiles_dir),
    )


def mock_connection(monkeypatch, extra_dejson):
    """The operator's ``BaseHook``, with one connection, and the ids asked for."""
    seen = []

    def get_connection(connection_id):
        seen.append(connection_id)
        return SimpleNamespace(extra_dejson=extra_dejson)

    monkeypatch.setattr(dbt, "BaseHook", SimpleNamespace(get_connection=get_connection))
    return seen


def test_the_keyfile_is_injected_into_service_account_targets_only(
    monkeypatch, tmp_path
):
    operator = connected_operator(tmp_path, monkeypatch)
    seen = mock_connection(
        monkeypatch, {"keyfile_dict": json.dumps({"type": "service_account"})}
    )

    content = safe_load(PROFILES_SA)
    operator.fill_bigquery_credentials(content)

    outputs = content["sakila"]["outputs"]
    assert outputs["dev"]["keyfile_json"] == {"type": "service_account"}
    assert "keyfile_json" not in outputs["ci"]
    assert seen == ["gcp"]


@pytest.mark.parametrize(
    "key", ["keyfile_dict", "extra__google_cloud_platform__keyfile_dict"]
)
def test_the_keyfile_is_read_from_either_connection_spelling(
    monkeypatch, tmp_path, key
):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, {key: json.dumps({"type": "service_account"})})

    content = safe_load(PROFILES_SA)
    operator.fill_bigquery_credentials(content)

    assert content["sakila"]["outputs"]["dev"]["keyfile_json"] == {
        "type": "service_account"
    }


@pytest.mark.parametrize(
    "extra", [{}, {"keyfile_dict": None}, {"project": "my-project"}]
)
def test_a_connection_without_a_keyfile_names_the_connection(
    monkeypatch, tmp_path, extra
):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, extra)

    with pytest.raises(AirflowException, match="connection 'gcp' has no keyfile_dict"):
        operator.fill_bigquery_credentials(safe_load(PROFILES_SA))


def test_a_keyfile_that_is_not_json_names_the_connection(monkeypatch, tmp_path):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, {"keyfile_dict": "{oops"})

    with pytest.raises(
        AirflowException, match="keyfile_dict of connection 'gcp' is not valid JSON"
    ):
        operator.fill_bigquery_credentials(safe_load(PROFILES_SA))


def test_a_keyfile_that_is_not_an_object_is_refused(monkeypatch, tmp_path):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, {"keyfile_dict": '"not an object"'})

    with pytest.raises(
        AirflowException, match="keyfile_dict of connection 'gcp' must be a JSON object"
    ):
        operator.fill_bigquery_credentials(safe_load(PROFILES_SA))


def test_a_keyfile_that_is_already_an_object_is_used(monkeypatch, tmp_path):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, {"keyfile_dict": {"type": "service_account"}})

    content = safe_load(PROFILES_SA)
    operator.fill_bigquery_credentials(content)

    assert content["sakila"]["outputs"]["dev"]["keyfile_json"] == {
        "type": "service_account"
    }


@pytest.mark.parametrize(
    ("content", "key"),
    [
        ({"stray": "not a profile"}, "stray"),
        ({"stray": {"target": "dev"}}, "stray"),
        ({"sakila": None}, "sakila"),
    ],
)
def test_a_profile_without_outputs_names_the_key(monkeypatch, tmp_path, content, key):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, {"keyfile_dict": "{}"})

    with pytest.raises(AirflowException, match=f"{key}.*outputs"):
        operator.fill_bigquery_credentials(content)


def test_a_profiles_file_that_is_not_a_mapping_is_refused(monkeypatch, tmp_path):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, {"keyfile_dict": "{}"})

    with pytest.raises(AirflowException, match="not a mapping of profiles"):
        operator.fill_bigquery_credentials(["sakila"])


def test_a_target_that_is_not_a_mapping_names_it(monkeypatch, tmp_path):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, {"keyfile_dict": "{}"})

    with pytest.raises(
        AirflowException, match="target 'dev' of profile 'sakila' is not a mapping"
    ):
        operator.fill_bigquery_credentials({"sakila": {"outputs": {"dev": "nope"}}})


def test_a_target_without_a_method_is_left_alone(monkeypatch, tmp_path):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(monkeypatch, {"keyfile_dict": "{}"})

    content = {"sakila": {"outputs": {"dev": {"project": "my-project"}}}}
    operator.fill_bigquery_credentials(content)

    assert "keyfile_json" not in content["sakila"]["outputs"]["dev"]


def test_no_target_needs_the_connection_and_it_is_logged(monkeypatch, tmp_path, capsys):
    operator = connected_operator(tmp_path, monkeypatch, profiles=PROFILES)
    mock_connection(monkeypatch, {})

    operator.fill_bigquery_credentials(safe_load(PROFILES))

    # The operator's log goes to stdout, like an Airflow task log.
    assert "no target with method service-account-json" in capsys.readouterr().out


def test_connection_id_without_profiles_dir_fails_when_the_dag_builds():
    with pytest.raises(
        AirflowException, match="connection_id='gcp' needs profiles_dir"
    ):
        DebussyDbtRunOperator(
            task_id="dbt_run", project_name="sakila", connection_id="gcp"
        )


def test_without_connection_id_profiles_dir_is_optional():
    DebussyDbtRunOperator(task_id="dbt_run", project_name="sakila", connection_id=None)


def test_the_profiles_copy_holds_the_injected_keyfile(monkeypatch, tmp_path):
    operator = connected_operator(tmp_path, monkeypatch)
    mock_connection(
        monkeypatch,
        {"keyfile_dict": json.dumps({"type": "service_account", "project_id": "p"})},
    )

    operator.update_profiles()

    written = safe_load((operator.base_path / "profiles.yml").read_text())
    outputs = written["sakila"]["outputs"]
    assert outputs["dev"]["keyfile_json"]["project_id"] == "p"
    assert "keyfile_json" not in outputs["ci"]
