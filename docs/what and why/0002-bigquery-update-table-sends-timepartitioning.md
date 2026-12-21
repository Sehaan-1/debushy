# ADR 0002: A BigQuery table update sends the REST `timePartitioning`

- **Status**: Accepted
- **Date**: 2026-12-21

**Context and constraints.** `warehouse.update_table` is a neutral action
(`debussy.core.contracts.actions.warehouse`): its params — `table`,
`columns`, `partitioning`, `connection_id` — name no warehouse, and each
provider maps them to its own request. On BigQuery, `bigquery_request` turns
them into a REST table resource that both runtimes PATCH with the resource's
keys as the field mask: Airflow's `BigQueryUpdateTableOperator` (whose hook
documents `table_resource` as "as described in `tables#Table`") and the local
`google.cloud.bigquery` client (`client.update_table`).

The resource builder already mapped the neutral `partitioning` to BigQuery's
own field for a create and for a query (`time_partitioning()` →
`timePartitioning`), but the update branch of `_table_resource` sent the
neutral key itself: `{"schema": ..., "partitioning": {...}}`. `partitioning`
is not a field of the published table resource (`timePartitioning` and
`rangePartitioning` are), so the partitioning a pipeline declares for an
update could never apply: an unknown name is either rejected (Google's JSON
front ends answer `400 Invalid JSON payload received. Unknown name ... Cannot
find field`) or dropped, and only the schema lands. Every ingestion pipeline
reaches this path — `CreateTableMotif` emits `create_empty_table` and then
`update_table_resources` with the declared partitioning.

Constraints: the neutral contract lists `partitioning` as a param of
`warehouse.update_table`, so a fix that drops it would break the contract; the
create and query paths already define the one neutral → REST mapping; tests
never reach BigQuery (the local path runs against fake clients).

**Alternatives considered.**

- *Keep the key and document `partitioning` as ignored on update.* Rejected:
  a declared param that no warehouse applies is a lie in the contract, and
  drift between the declared and the actual partitioning stays invisible.
- *Drop `partitioning` from the update* (schema only). Rejected: the contract
  declares it, and when the create before the update is skipped
  (`if_exists: log` on an existing table) the update is the only step that
  can apply the declared partitioning.
- *Send only `timePartitioning.expirationMs`, the one field BigQuery documents
  as patchable on a partitioned table.* Rejected: it does nothing for the
  common case (an unpartitioned table, or a matching spec) and invents a
  second mapping rule beside the create's.
- *Validate against a real BigQuery in tests.* Rejected: tests never reach a
  cloud (`docs/testing.md`); the request-building tests and the fake-client
  local test pin the mapping instead.

**Decision.** One resource builder for both actions. `_table_resource` no
longer takes the action: after the external-table branch it always builds
`{"schema": {"fields": ...}}` plus, when the params declare one, the
`timePartitioning` produced by the existing `time_partitioning()` conversion
— the same one create and query use — and never a `partitioning` key. The
conversion validates the neutral dict (`type` must be `HOUR`, `DAY`, `MONTH`
or `YEAR`), so a malformed partitioning now fails while the request is built,
on both the Airflow and the local path.

**Consequences and failure modes.**

- The PATCH carries only fields the API defines, with the same shape on both
  paths (the local client still strips null members of the resource before
  the call, as it always has).
- A declared partitioning that matches the table is a no-op. A partition
  expiration follows the declared value: the Airflow path passes
  `expirationMs: null`, which clears a previously set expiration (matching
  the declaration), while the local client strips it and leaves the table as
  it is — a pre-existing asymmetry of `_without_none`, unchanged here. A
  partitioning BigQuery refuses to change — a different partition column on a
  partitioned table — now fails the task with BigQuery's own
  `Cannot change partitioning spec` instead of being dropped: a pipeline
  whose table drifted from its declared partitioning fails loudly from now
  on.
- No neutral-contract, YAML or operator-parameter change. The
  characterization snapshots do not record the update's resource
  (`table_resource` is not a templated field of `BigQueryUpdateTableOperator`),
  so none regenerate.
- Second order: range partitioning and clustering stay outside the neutral
  contract (it defines time partitioning only), and the update still PATCHes
  the whole declared schema — the contract's "adds new columns" behaviour,
  unchanged here.

**References.** BigQuery REST [`tables#Table`](https://cloud.google.com/bigquery/docs/reference/rest/v2/tables#Table)
(`timePartitioning`, `rangePartitioning`); [Manage partitioned tables](https://cloud.google.com/bigquery/docs/managing-partitioned-tables)
(partition expiration is patched through `timePartitioning.expirationMs`;
the partitioning spec is fixed when the table is created);
`BigQueryHook.update_table` (`table_resource` is the REST table resource);
`docs/what and why/0001-dbt-run-flags-must-exist-in-the-dbt-cli.md` (the
other direction of the same rule: build only what the target API accepts).
