"""What a dbt pipeline needs to be valid, beyond loading.

``debussy validate`` runs these for every ``dbt.run`` task: the dbt project
and the profiles file exist, the profile name matches, the environment's
warehouse is BigQuery and ``dbt`` is installed. They catch a typo before
Airflow builds the DAG: a pipeline that fails to build is logged and
skipped by ``load_dags``, and without these the typo surfaced only at task
runtime.
"""

import shutil
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from yaml import YAMLError
from yaml_env_var_parser import load as yaml_load

from debussy.core.contracts.actions.warehouse import configured_warehouse


def _read(path: Path) -> dict | str:
    """The mapping in ``path``, or the reason it cannot be read, as a string."""
    try:
        with open(path) as handle:
            content = yaml_load(handle)
    except (OSError, YAMLError) as error:
        return f"{path} cannot be read: {error}"
    if not isinstance(content, dict):
        return f"{path} is not a mapping"
    return content


def dbt_problems(params: Mapping[str, Any]) -> list[str]:
    """Every reason the ``dbt.run`` task with ``params`` cannot run as it is.

    Each problem names what is wrong: the file that is missing, the profile
    name that does not match, the warehouse that is not BigQuery or the
    ``dbt`` binary that is not installed.
    """
    problems = []
    directory = params.get("dir")
    project_file = None
    if not directory:
        problems.append("dir is not set: dbt runs in the folder of dbt_project.yml")
    else:
        project_file = Path(directory) / "dbt_project.yml"
        if not project_file.is_file():
            problems.append(f"no dbt_project.yml in {directory}")
            project_file = None
    profiles_dir = params.get("profiles_dir")
    connection_id = params.get("connection_id")
    if connection_id and not profiles_dir:
        problems.append(
            f"connection_id {connection_id!r} needs profiles_dir: without it "
            "dbt would read ~/.dbt on the worker"
        )
    profiles_file = None
    if profiles_dir:
        profiles_file = Path(profiles_dir) / "profiles.yml"
        if not profiles_file.is_file():
            problems.append(f"no profiles.yml in {profiles_dir}")
            profiles_file = None
    if project_file is not None and profiles_file is not None:
        project = _read(project_file)
        if isinstance(project, str):
            problems.append(project)
        elif "profile" not in project:
            problems.append(f"{project_file} has no profile key")
        else:
            profiles = _read(profiles_file)
            if isinstance(profiles, str):
                problems.append(profiles)
            else:
                names = sorted(name for name in profiles if name != "config")
                profile_name = project["profile"]
                if profile_name not in names:
                    listed = ", ".join(str(name) for name in names) or "none"
                    problems.append(
                        f"profile {profile_name!r} of {project_file} is not in "
                        f"{profiles_file} (its profiles: {listed})"
                    )
    warehouse = configured_warehouse()
    if warehouse and warehouse != "bigquery":
        problems.append(
            f"dbt runs on the BigQuery warehouse, this environment uses {warehouse!r}"
        )
    dbt_bin = params.get("dbt_bin") or "dbt"
    if shutil.which(dbt_bin) is None:
        problems.append(
            f"{dbt_bin!r} is not installed: the dbt extra installs it "
            "(pip install 'debussy[dbt]')"
        )
    return problems
