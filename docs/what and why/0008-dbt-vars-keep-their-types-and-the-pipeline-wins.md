# ADR 0008: dbt vars keep their JSON types and the pipeline wins over the run

- **Status**: Accepted
- **Date**: 2026-12-22

**Context and constraints.** `DebussyDbtRunOperator.execute`
(`debussy/orchestrator/airflow/operators/dbt.py`) merges the Airflow task
context into `vars` before `dbt_command` writes them as `--vars`:

- the whole context was `str()`-ed (`shallow_stringfy_dict` /
  `stringfy_context`) and merged **over** the pipeline's vars: a
  pipeline's `vars: {ds: ...}` was shadowed by the run's date, and the
  context's `params` arrived as the Python repr string
  `"{'n': 3}"` — dbt macros do arithmetic and comparison on
  `var(...)`, so a stringified number is a data-typing footgun
  (`var('n')` giving `"3"` instead of `3`);
- `template_fields = ("vars",)` only, so `select` and `exclude` could
  not hold `{{ ds }}` — the standard dbt × Airflow selection pattern;
- `DbtRunMotif`'s task spec declared `templated={"vars"}` to match.

Constraints: `--vars` must be JSON (`dbt_command` calls `json.dumps`);
Airflow renders an operator's `template_fields` before `execute`, and
ints inside dict values survive that rendering unchanged (verified in
`airflow/sdk/definitions/_internal/templater.py`: only strings are
templated, other values pass through); `execute` can run twice on a task
retry, so the merge must be recomputable from the original inputs; and
`TaskSpec` requires every name in `templated` to be one of the spec's
params.

**Alternatives considered.**

- *Keep the stringification and only flip the precedence.* Fixes the
  shadowing but leaves `params` as a repr string and every context value
  a string — the typing footgun the fix is about. Rejected.
- *Drop the context from `vars` entirely.* A macro could no longer read
  `ds`, `ts` or `params` through `var(...)`, which many dbt projects
  rely on. Rejected.
- *Template `dir` and `target` too.* They are not part of the fix's
  scope; the selection flags are the pattern in question. They can be
  added later the same way without a contract change.
- *Convert the whole merged dict with `json.dumps`/`loads`.* That would
  stringify every non-JSON value as JSON (a datetime fails to encode at
  all) instead of the deliberate per-type rules below. Rejected.

**Decision.**

1. **Precedence: the pipeline's vars win.** `execute` computes
   `self.vars = _run_vars(self.vars, context)`: the context's values
   first, then the pipeline's `vars` mapped over them — the pipeline is
   the one whose author wrote `vars: {ds: ...}`. With no `vars` (None)
   the result is the context alone, as before; `vars: {}` also receives
   the context, and an explicit `null` value in the pipeline's vars wins
   as written.
2. **Typing: JSON natives keep their type.** `_jsonable` walks the
   context: `None`, bool, int, float and str pass through; a `datetime`
   becomes the same `str(datetime)` string as before (so a macro that
   matched that format keeps working); dicts recurse (keys stringified);
   lists and tuples become lists; sets become sorted lists; anything
   else — a task instance, a DAG run — becomes its string, because dbt
   has no type for it. The pipeline's own vars are never converted:
   they come from the pipeline YAML, which is JSON-shaped already.
3. **`select` and `exclude` are template fields.**
   `DbtRunOperator.template_fields = ("vars", "select", "exclude")`, and
   the motif's spec declares `templated={"vars", "select", "exclude"}`,
   so the Airflow rendering and the spec's contract say the same thing.
4. **The stringification helpers are removed.**
   `shallow_stringfy_dict` and `stringfy_context` had no other callers
   in the repository; `_jsonable` and `_run_vars` replace them as
   module-level functions, which the tests can import through the
   operator's behaviour.

**Consequences and failure modes.**

- A pipeline's `vars` now override context keys — that is the point;
  the CHANGELOG entry is the notice. On a retry the merge is recomputed
  from the same inputs, so a retry cannot accumulate or resurrect a
  shadowed value.
- Context values change from strings to typed JSON where JSON has a
  type: `params` becomes a real dict, numbers stay numbers, `nullstays
  null`. The old value of `params` was a Python repr, not JSON, so no
  macro could parse it — the new dict is strictly more usable, and it is
  the behaviour `var('n') → 3` asks for.
- `datetime` keeps its exact previous string format and objects keep
  their `str(...)` form, so the string side of the contract does not
  move.
- `select`/`exclude` render with the run's macros before the command
  builds; `vars` rendering (Jinja in a var's value) is unchanged and
  happens before the merge, so a rendered value is still subject to the
  pipeline-wins rule.
- `json.dumps(self.vars)` in `dbt_command` still holds: `_jsonable`
  guarantees the context side, and the pipeline side is JSON-shaped by
  construction — a non-serializable pipeline var fails loudly at command
  build, as it does today.
- The characterization snapshot's `templated_fields` for the dbt task
  now lists `select` and `exclude` next to `vars`; the two-line snapshot
  update is this change.

**References.** `debussy/orchestrator/airflow/operators/dbt.py`,
`debussy/pipeline/data_transformation/motif.py`,
`tests/test_airflow_dbt_flags.py`,
`tests/core_pipelines/test_dbt_parameters.py`,
`tests/characterization/snapshots/sakila_transformation.json`,
[ADR 0001](0001-dbt-run-flags-must-exist-in-the-dbt-cli.md) (the
`dbt run` flags these fields carry).
