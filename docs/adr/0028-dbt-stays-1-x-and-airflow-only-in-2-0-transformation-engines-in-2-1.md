# ADR-0028: dbt stays 1.x and Airflow-only in 2.0; transformation engines in 2.1

- **Status**: Proposed
- **Date**: 2026-12-14

**Context.** The dbt integration uses old `airflow-dbt` arguments (`--models`, `--data`, `--schema`) that break on dbt v2, profiles only for BigQuery, and no local run. dbt v2 is a Rust binary under a new license with no Actian adapter.

**Decision.** 2.0 keeps dbt 1.x on BigQuery and Airflow. As of 2.0.0rc2 the Airflow operator accepts `--select` but still passes `--models`, `--data` and `--schema`, and `debussy run` does not run dbt. The compatibility fix (`--select` only, configurable binary) is implemented: the command is built only from flags `dbt run` accepts, with `models` deprecated in favour of `select` (`docs/what and why/0001-dbt-run-flags-must-exist-in-the-dbt-cli.md`). A local `dbt.run` is proposed in [#127](https://github.com/debussy-labs/debussy/pull/127) (open); until it merges, the README and the wiki list "dbt in `debussy run`" as planned. 2.1 introduces transformation engines: a native SQL option (possibly with SQLGlot), dbt v2, and a SQLMesh evaluation.

**Consequences.** Transformation is the least portable part of 2.0 until 2.1.

**References.** [#122](https://github.com/debussy-labs/debussy/pull/122), [#127](https://github.com/debussy-labs/debussy/pull/127) (open).
