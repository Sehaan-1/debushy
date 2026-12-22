# ADR 0006: `TableReference` validates with the contract's `split_table`

- **Status**: Accepted
- **Date**: 2026-12-22

**Context and constraints.** `TableReference` (BigQuery REST
`TableReference` as a dict) parses its `table_uri` with a regex and calls
`match.group(...)` without checking the match — so a non-qualified name
(`dataset.table`, a typo like `sakila`) does not fail with the contract's
`ValueError: Expected <catalog>.<schema>.<table>, got ...`
(`debussy/core/contracts/actions/warehouse.py:106`) but crashes with
`AttributeError: 'NoneType' object has no attribute 'group'`.

The contract's validator, `split_table`, runs only on the create/update
path (`gcp/bigquery/warehouse.py:191`). LOAD, QUERY and EXTRACT go
`_configuration` → `BigQueryJobMixin.*_configuration` → `TableReference`
with the raw param — `params["table"]`, `params["destination_table"]` —
which motifs pass straight through (`warehouse_query.py`'s
`destination_table` is even a templated field, so its value is only final
at task runtime). Those three actions therefore hit the crash instead of
the contract error.

Constraints: one meaning for "a valid table name" across all five
warehouse actions; the fix must sit where every path passes through, not
beside each caller; `provider` code may import `core.contracts`
(the DuckDB and Actian providers already do); and valid names — including
the `$partition` decorator the load/query paths append — must behave
exactly as before.

**Alternatives considered.**

- *A `None` check in `TableReference` with its own message.* Rejected:
  a second message to keep in step with the contract; the contract's
  wording is what callers and docs already promise.
- *Validate in `_configuration` before dispatch.* Rejected as the only
  guard: `query_configuration` / `load_configuration` / `extract_­configuration`
  are public mixin methods; a caller that uses them directly would bypass
  the check. Validation belongs in the type both routes construct.
- *Validate when the pipeline loads.* Rejected as the primary boundary:
  `destination_table` (and `table` in templates) are rendered at task
  runtime, so parse time cannot see the final value; and LOAD/QUERY/
  EXTRACT params are also built by Python pipelines and by
  `bigquery_request` callers.
- *Keep the regex, compile it once, reject `None`.* Rejected: keeps a
  second parser with subtly different rules (the old regex accepted
  empty project/dataset parts such as `.b.c`, which the REST API would
  reject later anyway).

**Decision.** `TableReference.__init__` parses with the contract's own
`split_table(table_uri)` — `project_id, dataset_id, table_id =
actions.split_table(table_uri)` — and the regex (and `re`) go away. Every
construction of a table reference now raises
`ValueError: Expected <catalog>.<schema>.<table>, got ...` for
`dataset.table`, `typo`, `""` and friends, exactly as create/update
already did.

**Consequences and failure modes.**

- LOAD (`table`), QUERY (`destination_table`) and EXTRACT (`table`) fail
  with the contract's ValueError naming the value — including the
  `$partition` form, where the message shows the decorated value that was
  actually received (`'d.t$20240131'`), which is what the caller passed.
- The new parser is *stricter* than the regex: empty parts (`.b.c`,
  `a..c`, `a.b.`) used to produce a `TableReference` with an empty
  `projectId`/`datasetId` and a late REST error; they now fail at the
  same contract line. Names with more than three parts (`a.b.c.d`) keep
  their meaning: the table is `c.d`, as both parsers agreed.
- A non-`str` value (a YAML number, `None` where a str is contracted)
  still raises `AttributeError` from `.partition`; the contract types say
  `str`, and no current caller passes anything else — accepted, and the
  same behavior `split_table` has always had for its other callers.
- Second order: tests may now assert `ValueError` where an
  `AttributeError` used to escape — a strictly smaller crash surface for
  the same bad input, and the DuckDB/Actian paths are untouched (they
  already used `split_table`).

**References.** `debussy/provider/cloud/gcp/bigquery/jobs.py`
(`TableReference`), `debussy/core/contracts/actions/warehouse.py`
(`split_table`), `debussy/provider/cloud/gcp/bigquery/warehouse.py`
(`_configuration`, create/update call site),
`tests/provider/test_bigquery_warehouse.py::test_errors`,
`tests/services/test_bigquery_job.py`.
