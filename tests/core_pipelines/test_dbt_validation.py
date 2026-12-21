"""What ``debussy validate`` checks of a dbt pipeline's structure.

The checks catch a typo in the dbt project or profiles before Airflow builds
the DAG: a pipeline that fails to build is logged and skipped by
``load_dags``, and without these the typo surfaced only at task runtime.
"""

from pathlib import Path

import pytest

from debussy.pipeline.data_transformation import validate as dbt_validate
from debussy.pipeline.data_transformation.validate import dbt_problems

PROJECT = "name: demo\nprofile: warehouse_a\n"
PROFILES = (
    "config:\n"
    "  use_colors: false\n"
    "warehouse_a:\n"
    "  target: dev\n"
    "  outputs:\n"
    "    dev:\n"
    "      method: oauth\n"
)


@pytest.fixture(autouse=True)
def a_working_machine(monkeypatch):
    """dbt installed, the environment on BigQuery: what a valid run needs."""
    monkeypatch.setattr(dbt_validate.shutil, "which", lambda name: "/usr/bin/dbt")
    monkeypatch.setenv("DEBUSSY__WAREHOUSE", "bigquery")


@pytest.fixture
def project(tmp_path) -> Path:
    folder = tmp_path / "dbt_project"
    folder.mkdir()
    (folder / "dbt_project.yml").write_text(PROJECT)
    return folder


@pytest.fixture
def profiles(tmp_path) -> Path:
    folder = tmp_path / "dbt_profiles"
    folder.mkdir()
    (folder / "profiles.yml").write_text(PROFILES)
    return folder


def params(**overrides) -> dict:
    base = {
        "dir": "unset",
        "profiles_dir": "unset",
        "connection_id": "gcp",
        "dbt_bin": "dbt",
    }
    base.update(overrides)
    return base


def test_a_complete_dbt_pipeline_has_no_problems(project, profiles):
    assert dbt_problems(params(dir=str(project), profiles_dir=str(profiles))) == []


def test_the_dbt_binary_of_the_task_is_the_one_checked(project, profiles, monkeypatch):
    seen = []
    monkeypatch.setattr(
        dbt_validate.shutil, "which", lambda name: seen.append(name) or "/bin/dbtx"
    )

    assert (
        dbt_problems(
            params(dir=str(project), profiles_dir=str(profiles), dbt_bin="dbtx")
        )
        == []
    )
    assert seen == ["dbtx"]


def test_a_missing_dbt_project_is_named(tmp_path, profiles):
    nowhere = tmp_path / "nowhere"

    assert dbt_problems(params(dir=str(nowhere), profiles_dir=str(profiles))) == [
        f"no dbt_project.yml in {nowhere}"
    ]


def test_dir_is_required(profiles):
    problems = dbt_problems(
        {"profiles_dir": str(profiles), "connection_id": "gcp", "dbt_bin": "dbt"}
    )

    assert problems == ["dir is not set: dbt runs in the folder of dbt_project.yml"]


def test_a_missing_profiles_file_is_named(project, tmp_path):
    nowhere = tmp_path / "nowhere"
    nowhere.mkdir()

    assert dbt_problems(params(dir=str(project), profiles_dir=str(nowhere))) == [
        f"no profiles.yml in {nowhere}"
    ]


def test_a_connection_without_profiles_dir_is_named(project):
    problems = dbt_problems(params(dir=str(project), profiles_dir=None))

    assert problems == [
        "connection_id 'gcp' needs profiles_dir: without it dbt would read "
        "~/.dbt on the worker"
    ]


def test_a_profile_name_that_is_not_in_the_profiles_file_is_named(project, profiles):
    (profiles / "profiles.yml").write_text(
        "warehouse_b:\n  target: dev\n  outputs:\n    dev:\n      method: oauth\n"
    )

    problems = dbt_problems(params(dir=str(project), profiles_dir=str(profiles)))

    assert len(problems) == 1
    assert "warehouse_a" in problems[0]
    assert "warehouse_b" in problems[0]
    assert "profiles.yml" in problems[0]


def test_a_dbt_project_without_a_profile_key_is_named(project):
    (project / "dbt_project.yml").write_text("name: demo\n")
    (project / "profiles.yml").write_text(PROFILES)

    problems = dbt_problems(params(dir=str(project), profiles_dir=str(project)))

    assert len(problems) == 1
    assert "has no profile key" in problems[0]


def test_a_dbt_project_that_does_not_parse_is_a_problem(project):
    (project / "dbt_project.yml").write_text("{{{ not yaml")
    (project / "profiles.yml").write_text(PROFILES)

    problems = dbt_problems(params(dir=str(project), profiles_dir=str(project)))

    assert len(problems) == 1
    assert "cannot be read" in problems[0]


def test_the_warehouse_must_be_bigquery(project, profiles, monkeypatch):
    monkeypatch.setenv("DEBUSSY__WAREHOUSE", "actian")

    assert dbt_problems(params(dir=str(project), profiles_dir=str(profiles))) == [
        "dbt runs on the BigQuery warehouse, this environment uses 'actian'"
    ]


def test_an_environment_without_a_warehouse_is_left_to_dbt(
    project, profiles, monkeypatch
):
    monkeypatch.delenv("DEBUSSY__WAREHOUSE", raising=False)

    assert dbt_problems(params(dir=str(project), profiles_dir=str(profiles))) == []


def test_dbt_must_be_installed(project, profiles, monkeypatch):
    monkeypatch.setattr(dbt_validate.shutil, "which", lambda name: None)

    assert dbt_problems(params(dir=str(project), profiles_dir=str(profiles))) == [
        "'dbt' is not installed: the dbt extra installs it (pip install 'debussy[dbt]')"
    ]
