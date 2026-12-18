"""Everything but the Airflow orchestrator must import without Airflow, a cloud SDK
or dbt.

Airflow-specific code lives in debussy.orchestrator.airflow and in the Airflow
side of each provider (debussy.provider.<name>.airflow). The local orchestrator
(debussy.orchestrator.local), CLI and shipped pipelines import without Airflow.
Motifs describe their work with the orchestrator-neutral task contract
(debussy.core.contracts.tasks). Every other module has to import with Airflow
and the Google Cloud libraries blocked, even when they are installed: the base
install has neither. Modules that call Google Cloud import its client libraries
inside the functions that need them.
"""

import subprocess
import sys
from pathlib import Path

PACKAGE_ROOT = Path(__file__).resolve().parents[1] / "debussy"

# Modules that need Airflow: the Airflow orchestrator and its provider adapters.
AIRFLOW_ONLY_DIR = PACKAGE_ROOT / "orchestrator" / "airflow"

# The Airflow side of each provider: debussy/provider/<name>/airflow.py.
PROVIDER_DIR = PACKAGE_ROOT / "provider"


def _is_airflow_only(path: Path) -> bool:
    return AIRFLOW_ONLY_DIR in path.parents or (
        PROVIDER_DIR in path.parents and path.name == "airflow.py"
    )


def _module_names():
    for path in sorted(PACKAGE_ROOT.rglob("*.py")):
        if path.name == "__main__.py" or _is_airflow_only(path):
            continue
        relative = path.relative_to(PACKAGE_ROOT.parent).with_suffix("")
        if path.name == "__init__.py":  # the package itself
            relative = relative.parent
        yield ".".join(relative.parts)


def test_core_modules_import_without_airflow_or_google_cloud():
    modules = list(_module_names())
    assert "debussy.core.model.composition" in modules
    assert "debussy.pipeline.reverse_etl.config" in modules
    assert "debussy.core.contracts.tasks.context" in modules
    assert "debussy.core.config.loading" in modules
    assert "debussy.cli" in modules
    assert "debussy.orchestrator.local.service" in modules
    assert "debussy.orchestrator.airflow.dag.service" not in modules
    assert "debussy.provider.cloud.gcp.airflow" not in modules
    assert "debussy.provider.cloud.gcp.bigquery.jobs" in modules
    assert "debussy.pipeline.data_ingestion.composition.rdbms_ingestion" in modules
    assert "debussy.pipeline.reverse_etl.motif.warehouse_query" in modules
    assert "debussy.pipeline.data_ingestion.motif.export_table" in modules

    script = (
        "import importlib, sys\n"
        "# Namespace package .pth files may load google.* at startup.\n"
        "before = set(sys.modules)\n"
        "# Imports of airflow and google raise ImportError.\n"
        "sys.modules['airflow'] = sys.modules['google'] = None\n"
        f"for name in {modules!r}:\n"
        "    importlib.import_module(name)\n"
        "leaked = sorted(m for m in set(sys.modules) - before "
        "if m.split('.')[0] in ('airflow', 'google') and sys.modules[m] is not None)\n"
        "assert not leaked, leaked\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
