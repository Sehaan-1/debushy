# ADR 0007: BigQuery jobs wait with a timeout and reuse their id

- **Status**: Accepted
- **Date**: 2026-12-22

**Context and constraints.** `insert_job`
(`debussy/provider/cloud/gcp/bigquery/client.py`) is the local and
fallback implementation of every BigQuery job — `warehouse.load`,
`warehouse.query`, `warehouse.extract` and raw `bigquery.insert_job`. Two
gaps:

- `job.result()` has **no timeout**: a stuck job hangs the task until an
  *optional* Airflow `execution_timeout` (usually unset) — and a local
  run has no ceiling at all, holding a worker slot forever.
- The job id is whatever BigQuery generates, so every task retry inserts
  a **new** job. With `write_mode: append` (and queries writing results
  to a table) a retry that follows a job which actually completed — or a
  timeout that raced completion — loads the rows twice, against the
  README's *"reruns never duplicate data"*.

Constraints: `google.cloud.bigquery`'s `Client.create_job` takes no
`job_id` (only the per-kind methods do); the identity of a task (pipeline,
run, task) is known to the executors, not to the provider — the local
runner already injects a `RunContext` into callables that declare a
`run_context` parameter, and the Airflow fallback operator has the task
instance in its context; retries may follow a job that *failed* in
BigQuery (the common case — it must re-run), a job still *running*
(must not be duplicated) or a job that *succeeded* while the task was
marked failed (must not run again); CI has no BigQuery, so the seam is
the client's methods.

**Alternatives considered.**

- *A job id hashed from the configuration.* Retry-stable without any
  executor plumbing, but two runs whose configurations are byte-equal
  (an empty window, a repeated truncate of one partition) would silently
  share a job — the second run would not execute. Rejected: identity
  must come from the run, not from the work's shape.
- *Put `try_number` in the job id.* A failed attempt must re-run, so the
  id would change every retry — that is exactly today's duplication with
  extra steps; it also breaks the "same id while running" wait. Rejected;
  the id changes only when the previous job under it *failed* (which
  wrote nothing).
- *Only a timeout, no id.* Fixes the hang, leaves the duplication.
  Rejected as incomplete.
- *Validate at the motif/parse time.* The fix is runtime identity, not
  parsing; nothing to validate.
- *Fix the Airflow provider operator too*
  (`BigQueryInsertJobOperator`). Out of this change's scope: it is the
  Google provider's own id behaviour, selected only when the provider is
  installed (CI uses the fallback), and it already accepts a `job_id`
  parameter for a follow-up. Noted as second order.

**Decision.**

1. **Timeout.** `insert_job(..., timeout=DEFAULT_JOB_TIMEOUT)` (4 hours)
   waits with `job.result(timeout=...)` — a *polling* timeout, so the
   total wait is bounded (verified in `google.api_core.future.polling`).
   On expiry the job is **cancelled** (a cancelled job writes nothing, so
   the retry starts clean) and the task fails with a message naming the
   job and the limit. `timeout` is an ordinary action parameter (it flows
   through `bigquery_request`'s extras like `location`), so a pipeline
   with a legitimately long job sets it; `timeout: null` waits forever,
   explicitly.
2. **Job id.** `insert_job(..., job_id=None, run_context=None)` uses the
   explicit `job_id` if given, else derives
   `debussy_<dag>__<run>__<task>` from the `RunContext` (each part
   sanitized to `[A-Za-z0-9_-]`, the BigQuery job-id charset, truncated
   with a digest so two long names cannot collide after the cut). With no
   identity (a direct call, an incomplete context) the id stays
   BigQuery's — logged, not guessed: a *shared* id would be worse than a
   random one.
3. **Idempotent begin.** Before inserting, `get_job` looks the id up:
   - not found → insert with that id (a race that still collides raises
     `Conflict`, which re-inspects);
   - `RUNNING`/`PENDING` → wait for it (no parallel duplicate);
   - `DONE` without an error → return it (the work happened; the task
     does not run it again);
   - `DONE` with an error → the earlier attempt failed and wrote
     nothing → insert again under `<id>_2`, `_3`, … (bounded at 10, then
     a named error).
   This is correct whether BigQuery answers a duplicate insert with a
   `Conflict` or with the existing job: the `get_job` first makes the
   state explicit, and the race path recovers on the next retry.
4. **Identity plumbing.** The local runner's `run_context` injection is
   shared as `wants_run_context` (`orchestrator/local/actions.py`);
   `RunContext` gains `task_id` (defaulted, set by the runner's task
   context); the `warehouse.*` wrapper advertises `run_context` and
   forwards it only to implementations that accept it (a named parameter
   or `**kwargs`); `DebussyActionOperator.execute` builds a `RunContext`
   from the Airflow context (`ti`, `logical_date`) when the
   implementation wants one.

**Consequences and failure modes.**

- A retry of a load/query/extract under one task identity can no longer
  duplicate rows: completed jobs are returned, running jobs are awaited,
  failed jobs re-run under the next id, timed-out jobs are cancelled
  first. `debussy run --resume` re-enters the same run id and task id,
  so a resumed task that already completed its job reuses it.
- The ceiling moves from "never" to four hours by default: a warehouse
  job that legitimately runs longer must say `timeout`, or opt out with
  `null`. The failure message names both the job id and the knob.
- Second order: job ids become predictable under `/tmp`-style local
  reasoning (anyone who can list BigQuery jobs in the project can see
  them — they were already visible; nothing secret is in the id), the
  `debussy_` prefix makes Debussy's jobs greppable in the BigQuery UI and
  in audit logs, and `_2` suffixes mark re-runs of a failed attempt.
- The Airflow *provider* path (no fallback) keeps the provider's own id
  behaviour until a follow-up passes a `job_id` through; its retries may
  still duplicate (documented here, not fixed here).
- Failure modes kept from before: a job that fails in BigQuery still
  raises the API error with BigQuery's own message; `get_job` on a job
  older than BigQuery's job-id retention (7 days) simply does not find
  it and the insert proceeds.

**References.** `debussy/provider/cloud/gcp/bigquery/client.py`,
`debussy/orchestrator/local/runner.py` and `actions.py` (`run_context`
injection), `debussy/orchestrator/airflow/tasks/fallback.py`,
`debussy/core/contracts/tasks/context.py` (`RunContext.task_id`),
`tests/orchestrator_local/test_gcp.py`, `tests/test_airflow_fallback.py`,
README ("reruns never duplicate data").
