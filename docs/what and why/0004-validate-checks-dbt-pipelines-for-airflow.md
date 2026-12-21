# ADR 0004: `debussy validate` checks dbt pipelines for Airflow, and can pass

- **Status**: Accepted
- **Date**: 2026-12-21

**Context and constraints.** `debussy validate` answered exactly one
question: can the local orchestrator run every task? For a dbt pipeline the
answer is always no (`dbt.run` has no local implementation), so the command
always exited 1 with *"no local implementation of 'dbt.run'"* — pinned in
`tests/test_cli.py` — and never looked at the things that actually break a
dbt run: that `dir` holds a `dbt_project.yml`, that `profiles_dir` holds a
`profiles.yml`, that the `profile:` of the project is a profile of that
file, that the environment's warehouse is BigQuery (the `dbt` extra
installs dbt-bigquery only), and that `dbt` is on the `PATH`. A typo in any
of them surfaced at Airflow task runtime — or earlier and worse: a pipeline
that fails while Airflow parses it is logged and skipped by `load_dags`,
so it silently disappears from the scheduler with only a log line to say
so.

Constraints: `debussy run` must keep refusing a pipeline the local
orchestrator cannot run (also pinned); `plan` stays a preview that exits 0;
the core must not grow dbt knowledge, so the checks belong with the dbt
pipeline code; CI installs no dbt (`ci/requirements-ci.in` leaves the `dbt`
extra out on purpose), so the "dbt is installed" check must be testable
without dbt; and the warehouse name reaches the process as
`DEBUSSY__WAREHOUSE`, which loading the environment exports.

**Alternatives considered.**

- *Keep validate as it is and document that dbt pipelines always fail it.*
  Rejected: a command that can only fail carries no information, and the
  structural typos it could catch are exactly the ones that vanish from
  Airflow without a clear error.
- *Report the structural problems only in `plan`.* Rejected as the only
  fix: `plan` exits 0 by design, so nothing would gate a broken pipeline in
  CI; the checks are included here, but validate is the gate.
- *Check in `DebussyDbtRunOperator.__init__`, at DAG build.* Rejected as
  the primary boundary: a DAG that fails to build is what `load_dags`
  logs and skips, so the pipeline still disappears from Airflow — it
  converts a task-time failure into a parse-time skip, not into feedback
  where the developer works. (The constructor already guards
  `connection_id` without `profiles_dir`, from finding #3; validate now
  reports the same rule earlier.)
- *Make `load_dags` loud instead of skipping.* Rejected: it changes
  Airflow-side behaviour for every deployment to fix a development-time
  gap, and it still cannot run before deploy.
- *Validate against a running dbt* (`dbt parse`). Rejected: CI has no dbt,
  and the checks are file-level facts that need no dbt beyond the binary's
  presence.

**Decision.** Two layers:

1. `debussy.pipeline.data_transformation.validate.dbt_problems(params)`
   returns every reason the `dbt.run` task's parameters cannot work, each
   naming what is wrong: `dir` unset or without `dbt_project.yml`;
   `connection_id` without `profiles_dir` (dbt would read `~/.dbt` on the
   worker); `profiles_dir` without `profiles.yml`; a project whose
   `profile:` is not a profile of that file (the available names are
   listed); a file that cannot be read or is not a mapping; an environment
   whose warehouse is named and is not BigQuery; and `dbt_bin` (default
   `dbt`) not on the `PATH`. The files are read with the same
   env-expanding YAML loader the operator uses.
2. `cmd_validate` runs it for every `dbt.run` task of the plan. Structural
   problems print with the task id and exit 1. When the structure is sound,
   the command passes (exit 0) and reports the tasks the local orchestrator
   has no implementation for as notes — *"valid, N task(s); M run on Airflow
   only"* — because an Airflow-only task is a property of the deployment,
   not a defect of the pipeline. `debussy run` still refuses, and `plan`
   still shows *"Cannot run locally"*.

**Consequences and failure modes.**

- A dbt pipeline with sound structure now passes `debussy validate`
  (exit 0) where it always failed before; a broken one fails with the file,
  the name or the binary named. Both are changelog entries; the pinned test
  that asserted the old exit code is rewritten around the new contract.
- A typo in `dir`, `profiles_dir`, the profile name or the warehouse is
  caught at the first `debussy validate` — in CI or pre-commit — instead of
  at task runtime or as a DAG that never appears in Airflow.
- The check runs where validate runs, not on the Airflow worker: `dbt`
  installed here does not prove it is installed there (the `dbt` extra on
  the image is the worker's half), and a relative `dir` resolves from the
  working directory, as it does for the developer who typed the command.
  The checks are necessary, not sufficient; dbt still validates the rest of
  the project when it runs.
- An environment that names no warehouse passes the warehouse check: dbt's
  own profiles carry the target, and refusing would break pipelines whose
  environment legitimately omits the field. Only a warehouse that is named
  and is not BigQuery — Actian, DuckDB — fails, which is what the docs
  promise ("dbt transformations on the Actian warehouse are not supported
  in 2.0").
- Second order: the same `dbt_problems` runs for a dbt pipeline written in
  Python (`file.py:name`), because it reads the task's params, not the
  YAML; and `load_dags` is unchanged, so validate is now the pre-deploy
  gate that makes its skip behaviour unreachable for these mistakes.

**References.** `docs/local.md` (What runs only on Airflow; the `validate`
bullet), `tests/core_pipelines/test_dbt_validation.py` and
`tests/test_cli.py` (the unit checks and the exit-code contract),
`docs/what and why/0003-dbt-credential-injection-fails-loudly.md` (the
same `connection_id`/`profiles_dir` rule at the operator boundary).
