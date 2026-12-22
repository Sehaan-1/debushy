"""What the local orchestrator can run: its capabilities and named actions."""

import inspect
import logging
from datetime import UTC, datetime

from debussy.core import lifecycle
from debussy.core.config.loading import import_object
from debussy.core.contracts.actions import credentials, rdbms, storage, warehouse
from debussy.core.contracts.actions import spark as spark_actions
from debussy.core.contracts.tasks import ActionRegistry, Capability, RunContext
from debussy.engine.pandas.rdbms import rdbms_to_storage
from debussy.engine.pandas.reverse_etl import storage_to_rdbms
from debussy.engine.pandas.staging import drop_table, merge_table
from debussy.provider import declared
from debussy.provider.connections import staged
from debussy.provider.routing import spark
from debussy.provider.routing import warehouse as warehouses
from debussy.provider.routing.storage import copy_file

log = logging.getLogger(__name__)


def wants_run_context(implementation) -> bool:
    """Whether a callable takes a ``run_context`` parameter.

    The executors (the local runner, the Airflow fallback) give the task's
    ``RunContext`` to exactly those callables.
    """
    try:
        return "run_context" in inspect.signature(implementation).parameters
    except (TypeError, ValueError):  # some builtins have no signature
        return False


def _accepts_run_context(implementation) -> bool:
    """Whether a callable can take ``run_context``: named, or via ``**kwargs``."""
    try:
        parameters = inspect.signature(implementation).parameters
    except (TypeError, ValueError):
        return False
    if "run_context" in parameters:
        return True
    return any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    )


#: The local orchestrator runs Python in-process, one task after the other. It has
#: no scheduler and no orchestrator-specific operators.
LOCAL_CAPABILITIES = frozenset(
    {Capability.TEMPLATING, Capability.XCOM, Capability.RETRIES}
)

#: Named actions, as Python callables called with the task's rendered params.
#: An action with a ``run_context`` parameter also gets the task's
#: ``RunContext``.
actions: ActionRegistry = ActionRegistry("local")


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


@actions.register(lifecycle.BEGIN)
def begin(phase: str = "dag", run_context: RunContext | None = None) -> dict:
    """Mark the start of a pipeline or phase and return the run's dates.

    It is like the Airflow orchestrator's ``StartOperator``.
    """
    log.info("Debussy %s begins", phase)
    dates = {"current_date": datetime.now(UTC).isoformat()}
    if run_context is not None:
        dates = {
            "logical_date": _iso(run_context.logical_date),
            "data_interval_start": _iso(run_context.data_interval_start),
            "data_interval_end": _iso(run_context.data_interval_end),
            **dates,
        }
    return dates


@actions.register(lifecycle.NOOP)
def noop(**_) -> None:
    """Does nothing; marks a point in the pipeline."""


def _warehouse(name: str):
    """The ``warehouse.<name>`` action, run by the configured warehouse's provider.

    See ``debussy.core.contracts.actions.warehouse`` and
    ``debussy.provider.routing.warehouse``.
    """

    def action(run_context: RunContext | None = None, **params):
        implementation = warehouses.implementation(warehouses.local_warehouse())
        target = getattr(implementation, name)
        if run_context is not None and _accepts_run_context(target):
            params["run_context"] = run_context
        return target(**params)

    action.__name__ = name
    action.__doc__ = f"warehouse.{name} on the configured warehouse."
    return action


# The warehouse actions and the pandas engine. The client libraries and DuckDB
# are imported only when an action runs, so registering them needs no extra.
for _name, _action in (
    (warehouse.CREATE_TABLE, _warehouse("create_table")),
    (warehouse.UPDATE_TABLE, _warehouse("update_table")),
    (warehouse.LOAD, _warehouse("load")),
    (warehouse.QUERY, _warehouse("query")),
    (warehouse.EXTRACT, _warehouse("extract")),
    (rdbms.TO_STORAGE, rdbms_to_storage),
    (rdbms.MERGE, merge_table),
    (rdbms.DROP_TABLE, drop_table),
    (storage.TO_RDBMS, storage_to_rdbms),
    (storage.TO_STORAGE, copy_file),
    (credentials.STAGE, staged.stage),
    (credentials.DELETE, staged.delete),
):
    actions.register(_name, _action)


def _spark(name: str):
    """The ``spark.*`` action ``name``, run by the runner its params name.

    See ``debussy.core.contracts.actions.spark`` and ``debussy.provider.routing.spark``.
    """

    def action(runner: str, **params):
        return spark.run(name, runner, **params)

    action.__name__ = name.rpartition(".")[2]
    action.__doc__ = f"{name} on the runner the params name."
    return action


for _name in spark_actions.ACTIONS:
    actions.register(_name, _spark(_name))

# The actions each provider declares (``debussy.provider``).
for _name, _path in declared("LOCAL_ACTIONS").items():
    actions.register(_name, import_object(_path))
