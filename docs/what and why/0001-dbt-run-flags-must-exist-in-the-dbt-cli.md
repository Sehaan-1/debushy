# ADR 0001: The dbt command is built only from flags `dbt run` accepts

- **Status**: Accepted
- **Date**: 2026-12-21

**Context and constraints.** Debussy builds the argv of `dbt run` itself
(`DbtRunOperator.dbt_command` in `debussy/orchestrator/airflow/operators/dbt.py`),
while dbt's CLI is an external dependency whose flags differ per command and per
version. `uv.lock` pins dbt-core 1.12.8: its `run` command accepts `--select`,
`--exclude`, `--vars`, `--full-refresh` and the global flags (`--target`,
`--profiles-dir`, `--vars`, `--warn-error`); `--models` exists only on
`dbt list`; `--data` and `--schema` were `dbt test` flags that dbt 1.0 removed.
The pipeline keys `models`, `data` and `schema` (kept from the airflow-dbt
operator) were passed through unchanged, so a pipeline that set them loaded
fine and then failed at task run with dbt's `No such option: --models`.
`docs/adr/0028` already decided this compatibility fix for 2.0, but the keys
were still advertised in the docstrings.

Constraints from the repository's own contract:

- `docs/contract.md`: a YAML file that loads in one 2.x release loads in every
  later 2.x release, "perhaps with a deprecation warning".
- `CODING_STANDARDS.md`: a renamed key keeps its old name as an alias that
  warns until 3.0; giving both the old and the new name is an error; and
  `debussy migrate` rewrites the old name in YAML.
- Tests never reach a cloud, a database or (in the main CI matrix) an
  installed dbt: `ci/requirements-ci.in` leaves `dbt-bigquery` out on purpose.

**Alternatives considered.**

- *Keep the flags and pin a dbt old enough to accept them.* Rejected: no
  supported dbt 1.x accepts `--models` on `run`, an old pin contradicts
  ADR-0028 (stay on current dbt 1.x) and freezes a dependency with known
  issues.
- *Translate `models` to `select` but silently drop `data`/`schema`.* Rejected:
  a pipeline that asked for data/schema tests would keep loading while its
  intent disappeared without a trace.
- *Merge `models` into `select` when both are given* (what open PR #127 does).
  Rejected here: `CODING_STANDARDS.md` says giving both the old and the new
  name is an error, and concatenating two selectors hides a copy-paste
  mistake behind a surprising run.
- *Validate against the installed dbt* (e.g. parse the argv with
  `dbtRunner.invoke`). Rejected for CI: the main matrix installs no dbt, and a
  golden argv test plus the documented accepted-flag list pins the same
  contract without the runtime dependency. Left as a follow-up for an
  environment that has the `dbt` extra.

**Decision.** Validate and normalize at three boundaries, from user input to
subprocess, so no layer can emit a flag dbt rejects:

1. `DbtParameters.__post_init__`
   (`debussy/pipeline/data_transformation/movement_parameters.py`) — the
   YAML/Python pipeline boundary: `data` or `schema` truthy raises `ValueError`
   naming the key when the pipeline loads (the CLI reports it as exit 2);
   `models` alone raises a `DebussyDeprecationWarning` and is translated into
   `select`; `models` together with `select` raises `ValueError`.
2. `DbtRunMotif.tasks()` (`debussy/pipeline/data_transformation/motif.py`) —
   emits only the accepted parameters, so a `dbt.run` `TaskSpec` carries no
   `models`, `data` or `schema`.
3. `DbtRunOperator.__init__` and `dbt_command()`
   (`debussy/orchestrator/airflow/operators/dbt.py`) — the Airflow DAG-parse
   boundary: the same rules raise `AirflowException` while the DAG builds (a
   hand-written DAG fails at parse, not at task run), `models` is accepted as
   the deprecated alias with a warning, and the argv builder emits `--select`
   only.

`debussy migrate` rewrites `dbt_run_parameters.models` to `select`, scoped to
the direct keys of a `dbt_run_parameters:` block so a dbt variable named
`models` under `vars:` is untouched, and lists `data`/`schema` as left by hand.

**Consequences and failure modes.**

- A pipeline with `data: true` or `schema: true` now fails when it loads
  (exit 2, message naming the key) instead of failing at task run with dbt's
  "No such option". It is earlier and cheaper — no scheduler slot, no log
  spelunking — and a behaviour change only for YAML that never worked; it is
  recorded under Fixed in `CHANGELOG.md`.
- `models` keeps working until 3.0 with a warning, and migrated projects stop
  warning. Hand-written DAGs using `models=` warn and keep building.
- Second order: dbt's test flags are gone from a `run` pipeline for good, which
  makes explicit that Debussy has no `dbt test`/`dbt build` action yet —
  tests written in the dbt project do not run in a pipeline (a separate gap,
  not papered over by a flag that dbt would reject anyway).
- Regression tripwire: a future dbt release that removes another flag we pass
  (dbt v2 removes more; ADR-0028) breaks the golden argv test in
  `tests/test_airflow_dbt_flags.py`, so the accepted-flag list is updated in
  the same change as the dbt upgrade, never silently.

**References.** `docs/adr/0028-dbt-stays-1-x-and-airflow-only-in-2-0-transformation-engines-in-2-1.md`,
`CODING_STANDARDS.md` (Public names and deprecation), open
[PR #127](https://github.com/debussy-labs/debussy/pull/127) (the same flag fix
plus a local `dbt.run`; it merges `models` into `select` instead of erroring
when both are set).
