# ADR 0005: The dbt credentials copy belongs to one task instance

- **Status**: Accepted
- **Date**: 2026-12-22

**Context and constraints.** `DebussyDbtRunOperator` copies `profiles.yml`
to a folder under `/tmp`, injects the Airflow connection's service-account
key into the copy, points dbt at it (`--profiles-dir`) and removes it when
the task ends. The folder is `tmp_folder_template`,
`/tmp/{project_name}_dbt/`, with `project_name` = the movement's name from
the pipeline YAML (`DbtRunMotif.tasks()`).

Two problems with that shape:

- *It is shared.* Two pipelines with the same movement name (movement
  names are only unique within one pipeline) running concurrently on one
  host — normal under `LocalExecutor` — use the same folder. The second
  task's `update_profiles` truncates the file the first task's dbt is
  reading (a credentials mix-up or a vanished profile), and the first
  task's cleanup deletes the second's copy mid-run. The `DBT_LOG_PATH` /
  `DBT_TARGET_PATH` folders are shared the same way, so dbt runs write
  over each other's logs and `target/`.
- *It is escapable.* A movement name containing `/` or `..` leaves
  `/tmp` entirely: `../../home/user/x` becomes
  `/tmp/../../home/user/x_dbt/`, and `_private_directory` — which checks
  ownership and mode — happily creates that path (`parents=True`) and the
  credentials file is written outside the folder the code claims to
  control.

Constraints: credentials stay at mode 0600 in a 0700 folder (ADR 0003);
no cross-process locking may be required for correctness (LocalExecutor
runs tasks in separate processes); the path must be computable when the
task executes (the operator is serialized between DAG parse and run); CI
runs no real executor, so the identity comes from the `execute` context
that unit tests can fake; and a failed cleanup must never mask the task's
own error.

**Alternatives considered.**

- *Sanitize `project_name` only.* Fixes the escape, not the collision:
  two sanitized names still map to one folder.
- *A lock file around the shared folder.* Serializes the runs that
  collide (throughput loss under the exact concurrency we want to keep),
  still shares `target/` and `logs/`, and a crashed task needs stale-lock
  recovery. Rejected.
- *`tempfile.mkdtemp` per run.* Unique by construction, but the name is
  random: a log line or a `ps`/`lsof` cannot tie the folder to the DAG run
  it belongs to, and the project-level template would still need
  sanitizing. Rejected in favor of the run's own identity.
- *Add `try_number` to the path.* A retry is the same task instance, not
  a concurrent one; adding it only multiplies folders (and cleanup) per
  retry. Rejected.
- *Keep one folder and clean harder.* Cleaning cannot happen before the
  concurrent reader is done, which is exactly what a lock would have to
  solve. Rejected.

**Decision.**

1. `project_name` is sanitized to `[A-Za-z0-9._-]` (everything else →
   `_`; empty/`.`/`..` → `_`), so no name can leave the template folder;
   a name longer than 120 characters is cut and suffixed with a SHA-256
   digest of the whole, so two long names cannot collide after the cut.
   The same sanitizer is applied to the identity parts.
2. `execute()` computes the run's folder **from the context** —
   `template_root / dag_id / task_id / run_id`, each part sanitized — and
   points `base_path` at it before anything is written. The context has
   no task instance → `AirflowException` naming what the folder needs
   (fail loudly; there is no safe shared fallback).
3. `_private_directory` creates **every level** from the template root
   down, one at a time with mode 0700 (`parents=True` would give the
   levels in between the default mode), and refuses a level that is a
   link or belongs to another user — ownership *and* location are now
   checked, because the sanitizer already guaranteed the location.
4. The whole run folder is removed in `finally` (also when dbt fails):
   per-run folders would otherwise accumulate in `/tmp` — trading a
   collision for a disk-fill loop. A cleanup failure is logged as a
   warning, never raised over the task's own error.

The resulting path is
`/tmp/<movement>_dbt/<dag_id>/<task_id>/<run_id>/profiles.yml`.

**Consequences and failure modes.**

- Concurrent runs of one movement name, and concurrent runs of one
  pipeline, each get their own `profiles.yml`, `logs/`, `target/` and
  `dbt_packages/`; `--profiles-dir` and the `DBT_*` environment variables
  all point at the run's own folder.
- The sanitizer is a whitelist: no `/`, no `..` component, no surprises
  from Unicode or spaces. Two different names can only map to the same
  folder if they are equal after sanitizing *and* truncation, which the
  digest suffix prevents for long names.
- Empty intermediate folders (`<movement>_dbt/<dag_id>/<task_id>/`) stay
  behind after cleanup: bounded by the number of dags x tasks, not by the
  number of runs, so they are not a growth loop.
- A retry reuses its run's folder (same `run_id`) and starts from a clean
  state because the previous try removed it.
- Anything that looked for the copy at `/tmp/<movement>_dbt/profiles.yml`
  now finds only the (empty) folder tree; nothing in Debussy does — the
  operator passes `--profiles-dir` — but the ADR-0003 remediation advice
  ("delete `/tmp/*_dbt/profiles.yml`") applies to the new shape too.
- Second order: `execute` now requires a task instance in the context, so
  a harness that calls it with `{}` fails with a named error instead of
  silently writing to a shared folder; and because the path is computed
  at execute time, it is right whatever DAG serialization did with the
  operator's attributes.

**References.** `docs/what and why/0003-dbt-credential-injection-fails-loudly.md`
(the 0700/0600 and ownership rules this builds on),
`tests/test_airflow_dbt_profiles.py` (the permission and refusal tests,
plus the per-instance and traversal tests), `debussy/pipeline/
data_transformation/motif.py` (`project_name` = movement name).
