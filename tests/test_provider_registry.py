"""The core, the orchestrators and the neutral provider packages
(``debussy.provider.routing`` and ``connections``) read what each provider
declares: none of them, nor the shipped pipelines, imports a provider package,
and the core and the neutral packages name no provider, cloud or warehouse."""

import ast
import re
from pathlib import Path

import pytest

from debussy import provider

PACKAGE = Path(__file__).resolve().parents[1] / "debussy"
#: An import of a provider package, through its kind (``debussy.provider.cloud``...).
PROVIDER_IMPORT = re.compile(
    r"^\s*(from|import)\s+debussy\.provider\.(cloud|platform|transfer)\b",
    re.MULTILINE,
)
#: The packages that route to providers by their declarations.
NEUTRAL = ["provider/routing", "provider/connections"]


@pytest.mark.parametrize(
    "folder", ["core", "orchestrator", "pipeline", "cli", *NEUTRAL]
)
def test_no_provider_package_is_imported(folder):
    offenders = [
        str(path.relative_to(PACKAGE))
        for path in (PACKAGE / folder).rglob("*.py")
        if PROVIDER_IMPORT.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []


#: Names of providers, clouds and warehouses.
PROVIDER_NAME = re.compile(
    r"\bgcp\b|\bgs\b|gs://|google|bigquery|dataproc|duckdb|nocloud|\baws\b|"
    r"\bs3\b|azure|snowflake|databricks|redshift|actian|ingres|sftp",
    re.IGNORECASE,
)


def _code_strings(tree):
    """The string constants of a module, without its docstrings."""
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(
            node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef
        )
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstrings
        ):
            yield node


def test_the_kinds_cover_every_provider():
    """A provider package sits under a kind, so the import check above sees
    every one of them."""
    kinds = {package.split(".")[2] for package in provider.PROVIDER_PACKAGES}
    assert kinds <= {"cloud", "platform", "transfer"}


@pytest.mark.parametrize("folder", ["core", *NEUTRAL])
def test_names_no_provider(folder):
    offenders = []
    for path in sorted((PACKAGE / folder).rglob("*.py")):
        name = str(path.relative_to(PACKAGE))
        tree = ast.parse(path.read_text(encoding="utf-8"))
        offenders += [
            f"{name}:{node.lineno}: {node.value!r}"
            for node in _code_strings(tree)
            if PROVIDER_NAME.search(node.value)
        ]
    assert offenders == []


def test_the_local_orchestrator_registers_the_declared_actions():
    from debussy.orchestrator.local.actions import actions

    declared = provider.declared("LOCAL_ACTIONS")
    assert "dataproc.create_cluster" in declared
    for name in declared:
        assert actions.resolve(name)


def test_only_provider_airflow_modules_import_airflow():
    violations = []
    for path in (PACKAGE / "provider").rglob("*.py"):
        if path.name == "airflow.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
                modules = [node.module]
            else:
                continue
            if any(module.split(".")[0] == "airflow" for module in modules):
                violations.append(f"{path.relative_to(PACKAGE)}:{node.lineno}")
    assert not violations, violations


def test_the_airflow_modules_come_from_the_providers():
    assert provider.airflow_modules() == (
        "debussy.provider.cloud.gcp.airflow",
        "debussy.provider.cloud.aws.airflow",
        "debussy.provider.cloud.azure.airflow",
        "debussy.provider.transfer.sftp.airflow",
        "debussy.provider.platform.actian.airflow",
    )


#: Names of engines.
ENGINE_NAME = re.compile(r"spark|pandas|polars|beam", re.IGNORECASE)
#: The contract of the spark.* actions names its engine by design.
ENGINE_CONTRACTS = {"core/contracts/actions/spark.py"}


def test_the_core_names_no_engine():
    """The engine packages declare their environment section and init
    questions (``debussy.engine``), so the core reads them and names none."""
    offenders = []
    for path in sorted((PACKAGE / "core").rglob("*.py")):
        name = str(path.relative_to(PACKAGE))
        if name in ENGINE_CONTRACTS:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        offenders += [
            f"{name}:{node.lineno}: {node.value!r}"
            for node in _code_strings(tree)
            if ENGINE_NAME.search(node.value)
        ]
    assert offenders == []
