"""Run a ``Plan`` in-process.

It runs one task after the other, stopping at the first failure.
"""

import json
import logging
import time
import traceback
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from debussy.core.contracts.tasks import ActionRegistry, RunContext
from debussy.orchestrator.local.actions import actions, wants_run_context
from debussy.orchestrator.local.plan import Plan, PlannedTask
from debussy.orchestrator.local.validate import Problem, validate_plan
from debussy.provider import missing_extra

log = logging.getLogger("debussy.run")


class TaskState(StrEnum):
    SUCCESS = "success"
    FAILED = "failed"
    #: Not run, because an upstream task failed.
    UPSTREAM_FAILED = "upstream_failed"
    #: Not run, because the run stopped after a failure elsewhere.
    NOT_RUN = "not_run"
    #: Not selected by a partial run.
    SKIPPED = "skipped"


#: States that let downstream tasks run.
_DONE = (TaskState.SUCCESS, TaskState.SKIPPED)


class PlanNotRunnable(Exception):
    """The local orchestrator cannot run the plan; ``problems`` says why."""

    def __init__(self, dag_id: str, problems: list[Problem]) -> None:
        self.problems = problems
        lines = "\n".join(f"  {problem}" for problem in problems)
        super().__init__(f"The local orchestrator cannot run {dag_id!r}:\n{lines}")


@dataclass
class TaskRun:
    """What happened to one task."""

    task_id: str
    state: TaskState
    attempts: int = 0
    started_at: datetime | None = None
    ended_at: datetime | None = None
    #: The task's return value, when it succeeded.
    result: Any = None
    error: str | None = None

    @property
    def duration(self) -> float | None:
        if self.started_at is None or self.ended_at is None:
            return None
        return (self.ended_at - self.started_at).total_seconds()

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "state": self.state.value,
            "attempts": self.attempts,
            "started_at": _iso(self.started_at),
            "ended_at": _iso(self.ended_at),
            "duration_seconds": self.duration,
            "result": _json_safe(self.result),
            "error": self.error,
        }


@dataclass
class RunResult:
    """The outcome of a run, written as the JSON run summary."""

    dag_id: str
    run_id: str
    context: RunContext
    tasks: list[TaskRun] = field(default_factory=list)
    started_at: datetime | None = None
    ended_at: datetime | None = None

    @property
    def succeeded(self) -> bool:
        """No task failed or was left out by a failure.

        Tasks a partial run did not select do not count.
        """
        return all(task.state in _DONE for task in self.tasks)

    @property
    def state(self) -> str:
        return "success" if self.succeeded else "failed"

    def task(self, task_id: str) -> TaskRun:
        for task in self.tasks:
            if task.task_id == task_id:
                return task
        raise KeyError(task_id)

    def to_dict(self) -> dict:
        context = self.context
        return {
            "dag_id": self.dag_id,
            "run_id": self.run_id,
            "state": self.state,
            "logical_date": _iso(context.logical_date),
            "data_interval_start": _iso(context.data_interval_start),
            "data_interval_end": _iso(context.data_interval_end),
            "run_start": _iso(context.run_start),
            "params": _json_safe(dict(context.params)),
            "started_at": _iso(self.started_at),
            "ended_at": _iso(self.ended_at),
            "tasks": [task.to_dict() for task in self.tasks],
        }

    @classmethod
    def from_dict(cls, data: dict) -> "RunResult":
        """Read back what ``to_dict`` wrote."""
        context = RunContext(
            logical_date=_parse(data["logical_date"]),
            data_interval_start=_parse(data.get("data_interval_start")),
            data_interval_end=_parse(data.get("data_interval_end")),
            run_start=_parse(data.get("run_start")),
            run_id=data["run_id"],
            dag_id=data["dag_id"],
            params=data.get("params") or {},
        )
        tasks = [
            TaskRun(
                task_id=task["task_id"],
                state=TaskState(task["state"]),
                attempts=task.get("attempts", 0),
                started_at=_parse(task.get("started_at")),
                ended_at=_parse(task.get("ended_at")),
                result=task.get("result"),
                error=task.get("error"),
            )
            for task in data.get("tasks", [])
        ]
        return cls(
            data["dag_id"],
            data["run_id"],
            context,
            tasks,
            started_at=_parse(data.get("started_at")),
            ended_at=_parse(data.get("ended_at")),
        )

    @classmethod
    def read(cls, path: str | Path) -> "RunResult":
        """Read a run summary written by ``write``."""
        return cls.from_dict(json.loads(Path(path).read_text(encoding="utf-8")))

    def write(self, path: str | Path) -> Path:
        """Write the run summary as JSON to ``path`` and return it."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(self.to_dict(), indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return path


def run_plan(
    plan: Plan,
    context: RunContext,
    *,
    registry: ActionRegistry | None = None,
    retry_delay: float = 0.0,
    select: Iterable[str] | None = None,
    previous: RunResult | None = None,
) -> RunResult:
    """Run every task of ``plan`` in topological order and return what happened.

    A task is called with its params, the templated ones rendered with
    ``context``, plus ``run_context`` if its callable has that parameter. Its return value is passed on to later tasks:
    ``ti.xcom_pull(task_ids="<task id>")`` reads it by task id, and
    ``task_result('<name>')`` (see ``result_of``) by its name within the motif.
    A failed task is run again ``retries`` times (its own, else the pipeline's
    ``pipeline.retries``). After the first failure no
    other task runs, except the ``always_run`` ones (for example, cleanup).

    A partial run (``select``, task ids) runs only those tasks. The others
    are ``skipped`` and do not hold back the selected ones. With ``previous``,
    an earlier run of the same pipeline, the tasks not selected keep their
    earlier state and result, so the selected ones read the results they
    produced. Pass the earlier run's context too, so templates see the same
    dates, including ``dag_run.start_date``.

    Raises ``PlanNotRunnable`` before running anything if the local orchestrator
    cannot run some selected task (see ``validate_plan``).
    """
    registry = actions if registry is None else registry
    selected = set(plan.tasks) if select is None else set(select)
    unknown = selected - plan.tasks.keys()
    if unknown:
        raise ValueError(f"Unknown task ids for {plan.dag_id!r}: {sorted(unknown)}")
    earlier = {task.task_id: task for task in previous.tasks} if previous else {}
    problems = validate_plan(plan, registry, task_ids=selected)
    if problems:
        raise PlanNotRunnable(plan.dag_id, problems)

    context = replace(context, dag_id=context.dag_id or plan.dag_id)
    run_id = context.run_id or f"local__{context.run_start.isoformat()}"
    context = replace(context, run_id=run_id)
    run = RunResult(plan.dag_id, run_id, context, started_at=_now())
    states: dict[str, TaskState] = {}
    results: dict[str, Any] = dict(context.results)
    failed = False

    log.info("run started dag_id=%s run_id=%s", plan.dag_id, run_id)
    for task in plan.topological_order():
        if task.id not in selected:
            kept = earlier.get(task.id) or TaskRun(task.id, TaskState.SKIPPED)
            states[task.id] = kept.state
            run.tasks.append(kept)
            if kept.state is TaskState.SUCCESS:
                results[task.id] = kept.result
            continue
        upstream_failed = any(states[up] not in _DONE for up in task.upstream)
        if not task.spec.always_run and (failed or upstream_failed):
            state = TaskState.UPSTREAM_FAILED if upstream_failed else TaskState.NOT_RUN
            states[task.id] = state
            run.tasks.append(TaskRun(task.id, state))
            log.info("task skipped task_id=%s state=%s", task.id, state.value)
            continue

        task_run = _run_task(
            task,
            context,
            results,
            registry,
            retry_delay,
            plan.dag_kwargs.get("retries"),
        )
        states[task.id] = task_run.state
        run.tasks.append(task_run)
        if task_run.state is TaskState.SUCCESS:
            results[task.id] = task_run.result
        else:
            failed = True

    run.ended_at = _now()
    log.info(
        "run finished dag_id=%s run_id=%s state=%s", plan.dag_id, run_id, run.state
    )
    return run


def _task_context(
    task: PlannedTask, context: RunContext, results: dict[str, Any]
) -> RunContext:
    # Results by task id for ti.xcom_pull, and by name within the motif for
    # task_result(), which wins for the motif's own names.
    scoped = dict(results)
    for name, task_id in task.motif_tasks.items():
        if task_id in results:
            scoped[name] = results[task_id]
    return replace(context, results=scoped, task_id=task.id)


def _run_task(
    task: PlannedTask,
    context: RunContext,
    results: dict[str, Any],
    registry: ActionRegistry,
    retry_delay: float,
    default_retries: int | None = None,
) -> TaskRun:
    spec = task.spec
    implementation = registry.resolve_spec(spec)
    task_run = TaskRun(task.id, TaskState.FAILED, started_at=_now())
    retries = spec.retries if spec.retries is not None else default_retries
    max_attempts = 1 + (retries or 0)
    while task_run.attempts < max_attempts:
        task_run.attempts += 1
        log.info("task started task_id=%s attempt=%d", task.id, task_run.attempts)
        try:
            task_context = _task_context(task, context, results)
            params = spec.render_params(task_context)
            if wants_run_context(implementation):
                params["run_context"] = task_context
            task_run.result = implementation(**params)
        except Exception as error:  # a task may raise anything
            task_run.error = (
                missing_extra(error)
                or "".join(traceback.format_exception_only(type(error), error)).strip()
            )
            log.error(
                "task failed task_id=%s attempt=%d error=%s",
                task.id,
                task_run.attempts,
                task_run.error,
                exc_info=True,
            )
            if task_run.attempts < max_attempts and retry_delay:
                time.sleep(retry_delay)
            continue
        task_run.state = TaskState.SUCCESS
        task_run.error = None
        break
    task_run.ended_at = _now()
    log.info(
        "task finished task_id=%s state=%s attempts=%d duration=%.3fs",
        task.id,
        task_run.state.value,
        task_run.attempts,
        task_run.duration,
    )
    return task_run


def _now() -> datetime:
    return datetime.now(UTC)


def _parse(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _json_safe(value: Any) -> Any:
    """``value`` if JSON can hold it, else its ``repr``."""
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        if isinstance(value, dict):
            return {str(key): _json_safe(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [_json_safe(item) for item in value]
        if isinstance(value, datetime):
            return value.isoformat()
        return repr(value)
