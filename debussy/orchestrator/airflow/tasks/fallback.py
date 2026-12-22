"""The fallback of a named action whose provider operator cannot be used.

A cloud action (``bigquery.insert_job``, ``dataproc.create_batch``,
``storage.to_storage``...) runs on Airflow with its provider's operator
(``debussy.provider.<kind>.<name>.airflow``). When that operator cannot be imported,
because the provider package is not installed, or when
``DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS=false`` forces it, the DAG gets a
``DebussyActionOperator`` instead: it runs the action's local implementation
(the function the local orchestrator registers, from
``debussy.orchestrator.local.actions``) inside the task. The local functions
read the credentials of the task's Airflow connection
(``debussy.provider.cloud.gcp.credentials.connection_credentials``), and need the
cloud's client libraries (``debussy[gcp]``).

The fallback loses what only the provider operators bring: deferrable mode,
job links in the Airflow UI, cancelling the job when the task is killed, and
OpenLineage. The provider operators stay the default.
"""

import logging
import os

from airflow.sdk import BaseOperator

from debussy.core.contracts.tasks import RunContext
from debussy.provider import missing_extra

log = logging.getLogger(__name__)


def _run_context(context) -> RunContext | None:
    """The task's ``RunContext`` from an Airflow context, when it has one.

    Without a task instance or a logical date there is no identity to
    build (the fallback then runs the action as it always did).
    """
    task_instance = context.get("task_instance") or context.get("ti")
    logical_date = context.get("logical_date")
    if task_instance is None or logical_date is None:
        return None
    return RunContext(
        logical_date=logical_date,
        data_interval_start=context.get("data_interval_start"),
        data_interval_end=context.get("data_interval_end"),
        run_id=context.get("run_id") or getattr(task_instance, "run_id", "") or "",
        dag_id=getattr(task_instance, "dag_id", "") or "",
        task_id=getattr(task_instance, "task_id", "") or "",
    )


#: Set to ``false`` to run every cloud action with ``DebussyActionOperator``,
#: even when the provider operators are installed.
USE_PROVIDER_OPERATORS_VARIABLE = "DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS"


def use_provider_operators() -> bool:
    """Whether cloud actions use their provider operators (the default)."""
    value = os.environ.get(USE_PROVIDER_OPERATORS_VARIABLE, "true")
    return value.strip().lower() not in ("false", "0", "no", "off")


class DebussyActionOperator(BaseOperator):
    """Run a named action's local implementation inside the task.

    ``action`` is the action name, and ``action_params`` its params. The
    params named in ``templated`` are rendered by Airflow, the others are
    passed as they are. The return value goes to XCom, as the provider
    operators' does (a job id, a cluster name...).
    """

    template_fields = ("templated_params",)

    def __init__(
        self,
        *,
        action: str,
        action_params: dict,
        templated: frozenset | set = frozenset(),
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.action = action
        self.templated_params = {
            key: value for key, value in action_params.items() if key in templated
        }
        self.fixed_params = {
            key: value for key, value in action_params.items() if key not in templated
        }
        # Fail when the DAG is built, not when the task runs.
        self._implementation()

    def _implementation(self):
        from debussy.orchestrator.local.actions import actions

        return actions.resolve(self.action)

    def execute(self, context):
        from debussy.orchestrator.local.actions import wants_run_context

        implementation = self._implementation()
        params = {**self.fixed_params, **self.templated_params}
        if wants_run_context(implementation):
            run_context = _run_context(context)
            if run_context is not None:
                params["run_context"] = run_context
        self.log.info("Running %s with its local implementation", self.action)
        try:
            return implementation(**params)
        except ModuleNotFoundError as error:
            message = missing_extra(error)
            if message is None:
                raise
            raise ModuleNotFoundError(message, name=error.name) from error


def fallback_operator(spec, *, dag, task_group, reason: str, **operator_kwargs):
    """A ``DebussyActionOperator`` for ``spec``.

    It comes after a warning that says why (``reason``).
    """
    log.warning(
        "Task %s (%s): %s. Running the action's local implementation with "
        "DebussyActionOperator instead (no deferrable mode, job links, job "
        "cancellation on kill or OpenLineage).",
        spec.name,
        spec.action,
        reason,
    )
    return DebussyActionOperator(
        task_id=spec.name,
        action=spec.action,
        action_params=dict(spec.params),
        templated=frozenset(spec.templated),
        dag=dag,
        task_group=task_group,
        **operator_kwargs,
    )
