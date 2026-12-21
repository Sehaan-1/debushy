# ADR 0003: The dbt credential injection fails loudly, with names

- **Status**: Accepted
- **Date**: 2026-12-21

**Context and constraints.** `DebussyDbtRunOperator` runs every dbt task
with credentials Debussy injects itself: it copies the pipeline's
`profiles.yml` into a private folder (`0700`/`0600`, removed after the run)
and `fill_bigquery_credentials` puts the Airflow connection's BigQuery
service account into each target that reads one. This is the credentials
path of every dbt run, and until now it had no test and four ways of failing
badly:

- `value["outputs"]` and `target["method"]` were indexed directly, so a
  profiles file that is not shaped exactly like the happy path raised a bare
  `KeyError`/`TypeError` with no key named.
- A Google connection without `keyfile_dict` reached `json.loads(None)`,
  a `TypeError` that names neither the connection nor the key.
- `connection_id` was silently ignored when `profiles_dir` was unset: the
  injection only runs from `update_profiles()`, which only runs when
  `profiles_dir` points at a file, so dbt fell back to `~/.dbt` on the
  worker while the DAG claimed the connection was used — a
  wrong-credentials hazard that fails silently.
- Only `method: service-account-json` is injected, and nothing said so when
  no target uses it.

Constraints: the connection's key material must never appear in an error, a
log or a test; the working setup (a `service-account-json` target, either
extra spelling `keyfile_dict` or `extra__google_cloud_platform__keyfile_dict`)
must not change; tests reach no Airflow metadata database and no cloud, so
`BaseHook` is mocked; `docs/testing.md` forbids real credentials in tests.

**Alternatives considered.**

- *Document the four failure modes* and keep the code. Rejected: the
  `connection_id`-without-`profiles_dir` case is silent wrong-credentials
  behaviour, not a documentation gap, and bare `KeyError`s on the
  credentials path violate the repository's structured-error rule.
- *Catch everything around the injection* and re-raise one generic
  "could not inject credentials". Rejected: it hides which connection, which
  key or which profile is at fault — the opposite of the fix.
- *Validate the whole profiles file against dbt's schema.* Rejected:
  Debussy only needs the structure it walks (profiles → outputs → targets)
  to be sound; dbt validates the rest when it runs, and owning dbt's schema
  would duplicate it.
- *Warn and continue when `connection_id` has no `profiles_dir`.* Rejected:
  continuing runs dbt with whatever `~/.dbt` holds on the worker, which is
  exactly the hazard; the combination is a static constructor mistake and
  belongs where Airflow parses the DAG (the same boundary as finding #1's
  flag validation).
- *Also inject `method: service-account` (a keyfile path) or the oauth
  methods.* Rejected for this change: `service-account` takes a path, not a
  JSON, and oauth/adc read credentials themselves — no injection is needed,
  and inventing a conversion would widen a path that had no test at all.

**Decision.**

1. `fill_bigquery_credentials` walks the profiles file defensively and
   fails with names: a file that is not a mapping, a top-level key that is
   not a profile with an `outputs` mapping, or a target that is not a
   mapping each raise `AirflowException` naming the key. A target whose
   `method` is missing or is not `service-account-json` (compared
   case-insensitively) is left alone rather than crashing the walk.
2. The connection is fetched lazily, once, only when a target needs it, and
   `_keyfile_json` turns every way of not having a usable key into an
   `AirflowException` that names the connection and the key: missing or
   empty `keyfile_dict` (both spellings), JSON that does not parse (the
   decoder's position, never its contents), and JSON that is not an object.
   A key already stored as an object in the extra is used as it is.
3. `connection_id` without `profiles_dir` raises in `__init__`, while
   Airflow parses the DAG: the connection cannot be injected without a file
   to inject into, and proceeding would silently use `~/.dbt` on the worker.
   `connection_id` unset stays allowed (dbt's own profiles, as written).
4. When the walk injected nothing, the operator logs at info which
   connection found no `service-account-json` target, so "the connection was
   not used" is visible in the task log instead of being silent.

**Consequences and failure modes.**

- A DAG that passed `connection_id` without `profiles_dir` now fails at
  parse instead of running dbt against the worker's `~/.dbt`. Those DAGs
  were never using the connection they declared; the error says how to fix
  it (set `profiles_dir`, or drop `connection_id` to use dbt's own
  profiles). Recorded in the changelog.
- A malformed profiles file fails before dbt runs, naming the profile or
  target, instead of a `KeyError` traceback or dbt's later, less specific
  error.
- Error messages carry the connection id and key names only — never the
  extra's contents or the JSON — so a failed run cannot leak key material
  into logs; the file-permission and cleanup behaviour of the private copy
  is unchanged.
- Tests cover the injection with a mocked `BaseHook`: both extra spellings,
  each refusal with its message, the structural failures, the constructor
  guard, and one end-to-end copy that holds the injected keyfile. The
  working path is pinned, so a future refactor of the walk cannot silently
  drop an error.
- Second order: `service-account` (path), `oauth` and `adc` targets are
  still not injected — they need no injection — but the info log now says
  the connection was not used, which is the first thing to check when a run
  used unexpected credentials.

**References.** `tests/test_airflow_dbt_profiles.py` (the tests),
`tests/test_airflow_fallback.py` (the provider-less connection credentials,
a different path), `docs/testing.md` (no real credentials in tests),
`docs/what and why/0001-dbt-run-flags-must-exist-in-the-dbt-cli.md` and
`0002-bigquery-update-table-sends-timepartitioning.md` (the same rule at
the other boundaries: fail where the DAG is built, with the name of what is
wrong).
