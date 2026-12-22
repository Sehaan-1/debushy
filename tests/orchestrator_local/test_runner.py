"""``run_plan``: sequential, fail-fast, results passed on, JSON summary."""

import json
import logging
from datetime import datetime

import pytest

from debussy.core.contracts.tasks import ActionRegistry, RunContext, TaskSpec, result_of
from debussy.orchestrator.local import (
    LocalWorkflowService,
    PlanNotRunnable,
    TaskState,
    run_plan,
)

LOGICAL_DATE = datetime(2026, 11, 26)


def context(**kwargs):
    return RunContext(logical_date=LOGICAL_DATE, **kwargs)


@pytest.fixture
def build():
    """Build a plan from motifs: ``build([("Motif", [specs]), ...])`` chains
    the motifs in order inside one phrase."""

    def _build(motifs, service=None):
        service = service or LocalWorkflowService()
        plan = service.workflow_dag("pipe")
        phrase = service.phrase_group("P", plan, service.movement_group("M", plan))
        groups = [
            service.build_tasks(name, specs, plan, phrase) for name, specs in motifs
        ]
        service.chain_tasks(*groups)
        return plan

    return _build


def test_tasks_run_in_order_and_pass_results(build):
    calls = []

    def produce(value):
        calls.append(("produce", value))
        return value * 2

    def consume(by_name, by_id):
        calls.append(("consume", by_name, by_id))
        return f"{by_name}/{by_id}"

    plan = build(
        [
            ("A", [TaskSpec(name="produce", action=produce, params={"value": 21})]),
            (
                "B",
                [
                    TaskSpec(name="first", action=lambda: "x"),
                    TaskSpec(
                        name="consume",
                        action=consume,
                        params={
                            "by_name": result_of("first"),
                            "by_id": "{{ ti.xcom_pull(task_ids='M.P.A.produce') }}",
                        },
                        templated={"by_name", "by_id"},
                    ),
                ],
            ),
        ]
    )

    run = run_plan(plan, context())

    assert run.succeeded
    assert run.state == "success"
    assert calls == [("produce", 21), ("consume", "x", "42")]
    assert run.task("M.P.B.consume").result == "x/42"
    assert [task.task_id for task in run.tasks] == [
        "M.P.A.produce",
        "M.P.B.first",
        "M.P.B.consume",
    ]


def test_templates_use_the_run_dates_and_params(build):
    plan = build(
        [
            (
                "A",
                [
                    TaskSpec(
                        name="t",
                        action=lambda q: q,
                        params={"q": "{{ ds }} {{ params.table }} {{ dag.dag_id }}"},
                        templated={"q"},
                    )
                ],
            )
        ]
    )
    run = run_plan(plan, context(params={"table": "film"}))

    assert run.task("M.P.A.t").result == "2026-11-26 film pipe"
    assert run.run_id.startswith("local__")


def test_the_run_stops_at_the_first_failure_but_always_run_tasks_run(build):
    ran = []

    def fail():
        ran.append("fail")
        raise RuntimeError("boom")

    def record(name):
        ran.append(name)

    plan = build(
        [
            (
                "A",
                [
                    TaskSpec(name="create", action=record, params={"name": "create"}),
                    TaskSpec(name="work", action=fail),
                    TaskSpec(name="after", action=record, params={"name": "after"}),
                    TaskSpec(
                        name="cleanup",
                        action=record,
                        params={"name": "cleanup"},
                        always_run=True,
                    ),
                ],
            ),
            ("B", [TaskSpec(name="next", action=record, params={"name": "next"})]),
        ]
    )

    run = run_plan(plan, context())

    assert ran == ["create", "fail", "cleanup"]
    assert not run.succeeded
    assert run.state == "failed"
    states = {task.task_id: task.state for task in run.tasks}
    assert states == {
        "M.P.A.create": TaskState.SUCCESS,
        "M.P.A.work": TaskState.FAILED,
        "M.P.A.after": TaskState.UPSTREAM_FAILED,
        "M.P.A.cleanup": TaskState.SUCCESS,
        # Its upstream is the cleanup task, which succeeded: it does not run
        # because the run stops at the first failure.
        "M.P.B.next": TaskState.NOT_RUN,
    }
    assert run.task("M.P.A.work").error == "RuntimeError: boom"


def test_independent_tasks_do_not_run_after_a_failure():
    service = LocalWorkflowService()
    plan = service.workflow_dag("pipe")
    phrase = service.phrase_group("P", plan, service.movement_group("M", plan))
    service.build_tasks("A", [TaskSpec(name="t", action=lambda: 1 / 0)], plan, phrase)
    service.build_tasks("B", [TaskSpec(name="t", action=lambda: 1)], plan, phrase)

    run = run_plan(plan, context())

    assert run.task("M.P.B.t").state is TaskState.NOT_RUN


def test_retries(build):
    attempts = []

    def flaky():
        attempts.append(1)
        if len(attempts) < 3:
            raise ValueError("not yet")
        return "ok"

    plan = build([("A", [TaskSpec(name="t", action=flaky, retries=2)])])
    run = run_plan(plan, context())

    task = run.task("M.P.A.t")
    assert task.state is TaskState.SUCCESS
    assert task.attempts == 3
    assert task.error is None


def test_retries_run_out(build):
    plan = build([("A", [TaskSpec(name="t", action=lambda: 1 / 0, retries=1)])])
    task = run_plan(plan, context()).task("M.P.A.t")

    assert task.state is TaskState.FAILED
    assert task.attempts == 2
    assert task.error.startswith("ZeroDivisionError")


def test_named_actions_use_the_registry(build):
    registry = ActionRegistry("local")
    registry.register("demo.echo", lambda text: text.upper())
    plan = build(
        [("A", [TaskSpec(name="t", action="demo.echo", params={"text": "hi"})])]
    )

    assert run_plan(plan, context(), registry=registry).task("M.P.A.t").result == "HI"


def test_a_plan_the_orchestrator_cannot_run_is_refused_before_anything_runs(build):
    ran = []
    plan = build(
        [
            ("A", [TaskSpec(name="ok", action=lambda: ran.append(1))]),
            ("B", [TaskSpec(name="q", action="dbt.run")]),
        ]
    )

    with pytest.raises(PlanNotRunnable, match="dbt.run") as error:
        run_plan(plan, context())
    assert ran == []
    assert error.value.problems[0].task_id == "M.P.B.q"


def test_summary(build, tmp_path):
    plan = build(
        [
            (
                "A",
                [
                    TaskSpec(name="data", action=lambda: {"rows": 3}),
                    TaskSpec(name="obj", action=lambda: object()),
                ],
            )
        ]
    )
    run = run_plan(plan, context(params={"k": "v"}, run_id="r1"))

    path = run.write(tmp_path / "runs" / "pipe" / "r1.json")
    summary = json.loads(path.read_text())

    assert summary["dag_id"] == "pipe"
    assert summary["run_id"] == "r1"
    assert summary["state"] == "success"
    assert summary["logical_date"] == "2026-11-26T00:00:00+00:00"
    assert summary["params"] == {"k": "v"}
    first, second = summary["tasks"]
    assert first["task_id"] == "M.P.A.data"
    assert first["result"] == {"rows": 3}
    assert first["attempts"] == 1
    assert first["duration_seconds"] >= 0
    assert second["result"].startswith("<object object")


def test_logs(build, caplog):
    plan = build([("A", [TaskSpec(name="t", action=lambda: None)])])
    with caplog.at_level(logging.INFO, logger="debussy.run"):
        run_plan(plan, context(run_id="r1"))

    assert "run started dag_id=pipe run_id=r1" in caplog.text
    assert "task finished task_id=M.P.A.t state=success attempts=1" in caplog.text
    assert "run finished dag_id=pipe run_id=r1 state=success" in caplog.text


def test_a_partial_run_skips_the_tasks_it_does_not_select(build):
    ran = []
    plan = build(
        [
            ("A", [TaskSpec(name="t", action=lambda: ran.append("A"))]),
            ("B", [TaskSpec(name="q", action="dbt.run")]),
            ("C", [TaskSpec(name="t", action=lambda: ran.append("C"))]),
        ]
    )

    # B cannot run locally, but it is not selected.
    run = run_plan(plan, context(), select={"M.P.C.t"})

    assert ran == ["C"]
    assert run.succeeded
    assert [task.state for task in run.tasks] == [
        TaskState.SKIPPED,
        TaskState.SKIPPED,
        TaskState.SUCCESS,
    ]
    with pytest.raises(ValueError, match="Unknown task ids"):
        run_plan(plan, context(), select={"nope"})


def test_a_resumed_run_keeps_earlier_results_and_states(build, tmp_path):
    attempts = []

    def flaky(value):
        attempts.append(value)
        if len(attempts) == 1:
            raise RuntimeError("first time")
        return value + "1"

    plan = build(
        [
            ("A", [TaskSpec(name="t", action=lambda: 41)]),
            (
                "B",
                [
                    TaskSpec(
                        name="t",
                        action=flaky,
                        params={"value": "{{ ti.xcom_pull(task_ids='M.P.A.t') }}"},
                        templated={"value"},
                    )
                ],
            ),
        ]
    )
    first = run_plan(plan, context(run_id="r1"))
    assert first.task("M.P.B.t").state is TaskState.FAILED
    first.write(tmp_path / "r1.json")
    previous = type(first).read(tmp_path / "r1.json")

    resumed = run_plan(plan, previous.context, select={"M.P.B.t"}, previous=previous)

    assert resumed.succeeded
    assert resumed.run_id == "r1"
    assert resumed.context.run_start == first.context.run_start
    assert resumed.task("M.P.A.t").result == 41
    assert resumed.task("M.P.A.t").attempts == 1  # kept, not run again
    assert resumed.task("M.P.B.t").result == "411"  # rendered templates are strings


def test_an_unselected_task_that_failed_earlier_holds_back_its_downstream(build):
    plan = build(
        [
            ("A", [TaskSpec(name="t", action=lambda: 1 / 0)]),
            ("B", [TaskSpec(name="t", action=lambda: 1)]),
        ]
    )
    first = run_plan(plan, context())

    again = run_plan(plan, first.context, select={"M.P.B.t"}, previous=first)

    assert again.task("M.P.A.t").state is TaskState.FAILED
    assert again.task("M.P.B.t").state is TaskState.UPSTREAM_FAILED


def test_task_states_print_as_their_value():
    from debussy.orchestrator.local import TaskState

    assert str(TaskState.UPSTREAM_FAILED) == "upstream_failed"
    assert f"{TaskState.SUCCESS}" == "success" == TaskState.SUCCESS


def test_a_task_gets_a_run_context_with_its_own_id(build):
    seen = {}

    def spy(run_context=None):
        seen["context"] = run_context
        return "ok"

    plan = build([("A", [TaskSpec(name="spy", action=spy)])])

    run_plan(plan, context(run_id="manual__1"))

    assert seen["context"].run_id == "manual__1"
    assert seen["context"].dag_id == "pipe"
    assert seen["context"].task_id == "M.P.A.spy"
