"""``debussy validate``, ``debussy plan`` and ``debussy run``.

They load a pipeline, build its local plan, and check, show or run it.
"""

import argparse
import json
import logging
import os
import re
import runpy
import sys
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

from debussy import provider
from debussy.cli.environment import (
    ENVIRONMENT_FILE_VARIABLE,
    environment_file_given,
    find_environment_file,
)
from debussy.cli.errors import EXIT_FAILED, EXIT_OK, CliError
from debussy.cli.graph import RENDERERS, render_graph
from debussy.core.config.loading import (
    YAML_SUFFIXES,
    import_object,
    load_yaml_pipeline,
    python_pipeline,
)
from debussy.core.contracts.actions.dbt import RUN as DBT_RUN
from debussy.core.contracts.tasks import RunContext
from debussy.core.contracts.workflow import build_workflow
from debussy.core.local import local_runs, local_storage
from debussy.orchestrator.local import (
    LocalWorkflowService,
    Plan,
    PlanNotRunnable,
    Problem,
    RunResult,
    TaskState,
    run_plan,
    validate_plan,
)
from debussy.pipeline.data_transformation.validate import dbt_problems
from debussy.provider.routing import warehouse as warehouses


def _is_yaml(target: str) -> bool:
    return target.lower().endswith(YAML_SUFFIXES)


def load_python_target(target: str):
    """The object a ``file.py:name`` or ``module:name`` target names."""
    location, _, name = target.rpartition(":")
    if not location or not name:
        raise CliError(f"Expected a YAML file, file.py:name or module:name: {target}")
    if location.endswith(".py"):
        path = Path(location)
        if not path.is_file():
            raise CliError(f"No such file: {location}")
        namespace = runpy.run_path(str(path))
        try:
            return namespace[name]
        except KeyError:
            raise CliError(f"{location} defines no {name!r}") from None
    return import_object(target)


def build_plans(
    target: str, environment_file: str | None, movement: str | None = None
) -> list[Plan]:
    """Load a pipeline and build its local plans.

    One plan, or one per movement for a pipeline with
    ``pipeline.split_by_movement: true``. ``movement`` keeps only the plan of
    that movement (its name, or the plan's id ``<pipeline id>.<movement>``).
    """
    if _is_yaml(target):
        path = Path(target)
        if not path.is_file():
            raise CliError(f"No such file: {target}")
        environment = environment_file_given(environment_file) or find_environment_file(
            path
        )
        if environment is None:
            raise CliError(
                f"No environment.yaml found next to {target} or in its parent "
                f"folders; pass --env or set {ENVIRONMENT_FILE_VARIABLE}"
            )
        config, composition_cls = load_yaml_pipeline(path, environment)
    else:
        config, composition_cls = python_pipeline(load_python_target(target))
    built = build_workflow(config, composition_cls, LocalWorkflowService())
    plans = built if isinstance(built, list) else [built]
    if not plans or not all(isinstance(plan, Plan) for plan in plans):
        raise CliError(f"{target} did not build a pipeline")
    if movement is None:
        return plans
    if not config.pipeline.split_by_movement:
        raise CliError(
            f"--movement applies to a pipeline built per movement "
            f"(pipeline.split_by_movement: true); {config.pipeline.id} is one "
            "workflow"
        )
    chosen = [
        plan
        for plan in plans
        if plan.dag_id in (movement, f"{config.pipeline.id}.{movement}")
    ]
    if not chosen:
        names = ", ".join(
            plan.dag_id.removeprefix(f"{config.pipeline.id}.") for plan in plans
        )
        raise CliError(f"No movement {movement!r} in {target}; its movements: {names}")
    return chosen


def build_plan(target: str, environment_file: str | None) -> Plan:
    """Load a pipeline and build its local plan: a pipeline built as one workflow."""
    plans = build_plans(target, environment_file)
    if len(plans) != 1:
        raise CliError(
            f"{target} builds one workflow per movement; pick one with --movement"
        )
    return plans[0]


def parse_datetime(value: str) -> datetime:
    """An ISO date or datetime. Naive values are taken as UTC."""
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"not an ISO date or datetime: {value!r}"
        ) from None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def parse_setting(value: str) -> tuple[str, str]:
    """``key=value``, both strings."""
    key, sep, raw = value.partition("=")
    if not sep or not key:
        raise argparse.ArgumentTypeError(f"expected key=value, got {value!r}")
    return key, raw


def parse_param(value: str) -> tuple[str, object]:
    """Parse a ``key=value`` parameter.

    An integer, a decimal number, ``true`` or ``false`` becomes that type; anything else
    stays a string.
    """
    key, sep, raw = value.partition("=")
    if not sep or not key:
        raise argparse.ArgumentTypeError(f"expected key=value, got {value!r}")
    if raw.lower() in ("true", "false"):
        return key, raw.lower() == "true"
    for convert in (int, float):
        try:
            return key, convert(raw)
        except ValueError:
            pass
    return key, raw


PLAN_FORMATS = ("text", "json", *RENDERERS)


def render_plan(plan: Plan) -> str:
    """The tasks in run order, numbered.

    Each has its action and the numbers of the tasks it waits for.
    """
    tasks = plan.to_dict()["tasks"]
    numbers = {task["id"]: index for index, task in enumerate(tasks, start=1)}
    width = len(str(len(tasks)))
    lines = [f"Pipeline {plan.dag_id}: {len(tasks)} tasks"]
    for task in tasks:
        line = f"{numbers[task['id']]:>{width}}. {task['id']}  [{task['action']}]"
        notes = []
        if task["upstream"]:
            after = ", ".join(str(numbers[up]) for up in task["upstream"])
            notes.append(f"after {after}")
        if task["retries"]:
            notes.append(f"retries {task['retries']}")
        if task["always_run"]:
            notes.append("always runs")
        if notes:
            line += f"  ({'; '.join(notes)})"
        lines.append(line)
    return "\n".join(lines)


def cmd_validate(args, out) -> int:
    """Check the pipeline's structure, and say what runs only on Airflow.

    A structural problem (a dbt project or profiles file out of place, the
    wrong warehouse, no ``dbt``) fails the command: it would fail the run or
    vanish from Airflow, which logs and skips a DAG that does not build. A
    task the local orchestrator has no implementation for is not a defect of
    the pipeline, so it is reported and the command still passes.
    """
    code = EXIT_OK
    for plan in build_plans(args.pipeline, args.env, args.movement):
        structural = [
            Problem(task.id, message)
            for task in plan.tasks.values()
            if task.spec.is_named_action and task.spec.action == DBT_RUN
            for message in dbt_problems(task.spec.params)
        ]
        local = validate_plan(plan)
        if structural:
            print(f"{plan.dag_id}: {len(structural)} problem(s)", file=out)
            for problem in structural:
                print(f"  {problem}", file=out)
            code = EXIT_FAILED
            continue
        if local:
            print(
                f"{plan.dag_id}: valid, {len(plan.tasks)} task(s); "
                f"{len(local)} run on Airflow only",
                file=out,
            )
            for problem in local:
                print(f"  {problem}", file=out)
            continue
        print(
            f"{plan.dag_id}: valid, {len(plan.tasks)} tasks can run locally", file=out
        )
    return code


def cmd_plan(args, out) -> int:
    plans = build_plans(args.pipeline, args.env, args.movement)
    if args.format == "json":
        data = [_plan_json(plan) for plan in plans]
        print(json.dumps(data[0] if len(data) == 1 else data, indent=2), file=out)
        return EXIT_OK
    for index, plan in enumerate(plans):
        if index:
            print(file=out)
        if args.format in RENDERERS:
            print(render_graph(plan, args.format), file=out)
            if args.format == "tree":
                _print_problems(plan, out)
        else:
            print(render_plan(plan), file=out)
            _print_problems(plan, out)
    return EXIT_OK


def _plan_json(plan: Plan) -> dict:
    data = plan.to_dict()
    data["problems"] = [
        {"task_id": problem.task_id, "message": problem.message}
        for problem in validate_plan(plan)
    ]
    return data


def _print_problems(plan: Plan, out) -> None:
    problems = validate_plan(plan)
    if problems:
        print(f"\nCannot run locally ({len(problems)} problem(s)):", file=out)
        for problem in problems:
            print(f"  {problem}", file=out)


def _summary_path(args, dag_id: str, run_id: str) -> Path:
    if args.summary:
        return Path(args.summary)
    safe_run_id = re.sub(r"[^A-Za-z0-9_.-]+", "-", run_id)
    return local_runs() / dag_id / f"{safe_run_id}.json"


def _selection(args, plan: Plan, previous) -> set | None:
    """The task ids a partial run selects, or None for every task."""
    if not (args.only or args.from_tasks):
        if previous is None:
            return None
        succeeded = {
            task.task_id for task in previous.tasks if task.state is TaskState.SUCCESS
        }
        return set(plan.tasks) - succeeded
    selected = plan.select(args.only) if args.only else set()
    if args.from_tasks:
        selected |= plan.downstream_of(plan.select(args.from_tasks))
    return selected


def _run_context(args, plan: Plan, previous) -> RunContext:
    if previous is None:
        return RunContext(
            logical_date=args.logical_date or datetime.now(UTC),
            data_interval_start=args.data_interval_start,
            data_interval_end=args.data_interval_end,
            run_id=args.run_id or "",
            dag_id=plan.dag_id,
            params=dict(args.param),
        )
    if args.logical_date or args.data_interval_start or args.data_interval_end:
        raise CliError("--resume reuses the earlier run's dates; drop the date options")
    if args.run_id and args.run_id != previous.run_id:
        raise CliError("--resume reuses the earlier run's run id; drop --run-id")
    if previous.dag_id != plan.dag_id:
        raise CliError(
            f"{args.resume} is a run of {previous.dag_id!r}, not {plan.dag_id!r}"
        )
    context = previous.context
    return replace(context, params={**context.params, **dict(args.param)})


def cmd_run(args, out) -> int:
    logging.basicConfig(
        level=logging.WARNING if args.quiet else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stderr,
    )
    storage_root, warehouse = args.storage_root, args.warehouse
    if args.local:
        storage_root = storage_root or local_storage()
        warehouse = warehouse or provider.local().default_warehouse_path()
    if storage_root:
        os.environ[provider.local().STORAGE_ROOT_VARIABLE] = str(
            Path(storage_root).resolve()
        )
    if warehouse:
        os.environ[provider.local().WAREHOUSE_VARIABLE] = str(Path(warehouse).resolve())
    plans = build_plans(args.pipeline, args.env, args.movement)
    # Before any task writes a file: without a warehouse, the run uses DuckDB
    # and, unless one is set, the local storage folder.
    warehouses.use_local_defaults()
    try:
        previous = RunResult.read(args.resume) if args.resume else None
    except (OSError, ValueError, KeyError) as error:
        raise CliError(f"Cannot read the run summary {args.resume}: {error}") from None
    if previous is not None and len(plans) > 1:
        # A summary belongs to one movement's plan: resume that one.
        plans = [plan for plan in plans if plan.dag_id == previous.dag_id] or plans
    if len(plans) > 1 and (args.only or args.from_tasks or args.summary):
        raise CliError(
            "This pipeline builds one workflow per movement "
            "(pipeline.split_by_movement: true): with --only, --from or --summary, "
            "pick one with --movement NAME"
        )
    code = EXIT_OK
    for plan in plans:
        if _run_one(args, plan, previous, out) != EXIT_OK:
            code = EXIT_FAILED
    return code


def _run_one(args, plan: Plan, previous, out) -> int:
    """Run one plan: the whole pipeline, or one movement of a split one."""
    context = _run_context(args, plan, previous)
    selected = _selection(args, plan, previous)
    if selected is not None and not selected:
        print(f"{plan.dag_id}: nothing to run, every task already succeeded", file=out)
        return EXIT_OK
    try:
        result = run_plan(
            plan,
            context,
            retry_delay=args.retry_delay,
            select=selected,
            previous=previous,
        )
    except PlanNotRunnable as error:
        print(str(error), file=out)
        return EXIT_FAILED
    if args.summary or not args.resume:
        summary_path = _summary_path(args, plan.dag_id, result.run_id)
    else:
        summary_path = Path(args.resume)
    path = result.write(summary_path)
    counts = {}
    for task in result.tasks:
        counts[task.state.value] = counts.get(task.state.value, 0) + 1
    detail = ", ".join(f"{count} {state}" for state, count in sorted(counts.items()))
    print(f"{plan.dag_id}: {result.state} ({detail}). Summary: {path}", file=out)
    for task in result.tasks:
        if task.error and (selected is None or task.task_id in selected):
            print(f"  {task.task_id}: {task.error}", file=out)
    return EXIT_OK if result.succeeded else EXIT_FAILED
