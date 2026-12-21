# What you can rely on

What a project that uses Debussy may depend on: the files it writes, the commands it runs and the names it imports. Everything not listed here is internal and may change in any release. [CODING_STANDARDS.md](../CODING_STANDARDS.md#public-names-and-deprecation) says how contributors change what is listed.

- [Versions](#versions)
- [Pipeline files](#pipeline-files)
- [The environment file](#the-environment-file)
- [The debussy command](#the-debussy-command)
- [Environment variables](#environment-variables)
- [Python](#python)
- [Extending Debussy](#extending-debussy)
- [Deprecated names](#deprecated-names)

## Versions

Debussy follows [semantic versioning](https://semver.org/) from 2.0.0:

- A **patch** (2.0.1) fixes bugs. It adds and removes nothing listed here.
- A **minor** (2.1.0) adds features: new keys, commands, options, pipeline types, providers. A name it renames keeps working under its old name, with a warning (see [Deprecated names](#deprecated-names)).
- A **major** (3.0.0) may remove deprecated names and change what this page lists. Each removal is in `CHANGELOG.md` under "Breaking changes", with what to do instead, and `debussy migrate` rewrites what it can.

Pre-releases (`2.0.0rc3`, `2.1.0rc1`) may change anything still new in them; the changelog lists every change.

Supported: Python 3.11.5 and later, Airflow 3.4 and later on the Airflow extras, Linux and macOS. On Windows, use WSL 2. Security fixes go to the latest 2.x release ([SECURITY.md](../SECURITY.md)). The 1.x line (`debussy_concert`) is frozen.

## Pipeline files

A pipeline YAML file is public in full: every key the [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide) and the [examples](../examples/README.md) show. In particular:

- The shared keys: `composition_type`, `name`, `pipeline` (with `id`, `description`, `tags`, `schedule`, `timezone`, `start_date`, `end_date`, `max_active_runs`, `retries`, `retry_delay`, `split_by_movement`, and `airflow` for Airflow-only settings), `source`, `engine`, `movements` and `os_env_prefix`.
- The composition types: `rdbms_ingestion`, `bigquery_ingestion`, `dbt_transformation`, `reverse_etl_warehouse_to_rdbms` and `reverse_etl_warehouse_to_storage`.
- Each pipeline type's movement keys.
- The values a pipeline can use in templates: `logical_date`, `data_interval_start`, `data_interval_end`, `run_start` and `params`; `${<os_env_prefix>_WINDOW_START}` and `${<os_env_prefix>_WINDOW_END}`; `${DEBUSSY__PIPELINE_FOLDER}`, `${DEBUSSY__DAGS_FOLDER}`, and the environment's values as `${DEBUSSY__<KEY>}` (for example `${DEBUSSY__RAW_DATASET}`).
- The id of what a pipeline builds: one workflow named `pipeline.id`, or with `split_by_movement: true` one per movement named `<pipeline id>.<movement name>`. Task ids may change in a minor release when a step is added; the changelog says so.

A YAML file that loads in one 2.x release loads in every later 2.x release, perhaps with a deprecation warning.

## The environment file

The sections `platform`, `providers`, `warehouse`, `layers` and `engines`, and the keys the [Environment and data layers](https://github.com/debussy-labs/debussy/wiki/Environment-and-data-layers#every-key) page lists. `DEBUSSY_ENVIRONMENT_FILE` names the file; otherwise Debussy uses the nearest `environment.yaml`. The flat layout of 1.x and of the first 2.0 pre-releases is not read: `debussy migrate` converts it.

## The debussy command

The commands `init`, `env check`, `env create`, `plan`, `validate`, `run` and `migrate`, their options as `debussy <command> --help` shows them, and these outputs:

- `debussy plan --format json`, and the JSON run summary that `debussy run` writes: a minor release may add fields, but does not remove or rename one.
- `debussy plan` in the `text`, `tree`, `mermaid` and `dot` formats is for people: its layout may change.
- Messages and logs are for people too: do not parse them.

### Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Success: the command did what it was asked, every task succeeded, the pipeline is valid, or `migrate --check` found nothing to change. |
| `1` | The command ran and found a failure: a task failed, `validate` found a problem, `env check` found something missing or unknown, `migrate --check` found files to change. |
| `2` | The command could not run: a wrong option or argument, a missing or invalid file, a pipeline or environment that does not load, a missing extra. |

`debussy/cli/errors.py` defines them.

## Environment variables

| Variable | What it does |
| --- | --- |
| `DEBUSSY_ENVIRONMENT_FILE` | The environment file to use. |
| `DEBUSSY__DAGS_FOLDER` | The folder `${DEBUSSY__DAGS_FOLDER}` stands for in pipeline files (`debussy run --root`). |
| `DEBUSSY__LOCAL__HOME` | The local home of `debussy run` (default `.debussy/local`). |
| `DEBUSSY__CONNECTION__<ID>` | A connection for local runs, as JSON. |
| `DEBUSSY__GCP__<ID>`, `DEBUSSY__AWS__<ID>`, `DEBUSSY__AZURE__<ID>` | A cloud connection's settings for local runs, as JSON. |
| `DEBUSSY__NOCLOUD__STORAGE_ROOT`, `DEBUSSY__NOCLOUD__WAREHOUSE` | Run with local folders and a DuckDB file (`debussy run --storage-root`, `--warehouse`). |
| `DEBUSSY__AIRFLOW__USE_PROVIDER_OPERATORS` | `false` runs every cloud action in the task, with `DebussyActionOperator`, even when the provider's operators are installed. |
| `DEBUSSY__ACTIAN__ODBC_DRIVER`, `DEBUSSY__ACTIAN__JDBC_JAR` | The Actian ODBC driver, or a JDBC jar of your own. |
| `DEBUSSY__GCP__SPARK_CONNECTOR_JAR` | A Cloud Storage connector JAR of your own for local Spark. |

Debussy also sets `DEBUSSY__*` variables itself while it loads an environment (`DEBUSSY__PROJECT`, `DEBUSSY__RAW_DATASET`...), so that pipeline files can name them. Their names are public; how they are set may change ([ADR-0032](adr/0032-environment-values-are-exported-as-debussy-variables.md), [#139](https://github.com/debussy-labs/debussy/issues/139)). Do not set them yourself.

## Python

Most projects need only the loader. These names are public:

| What | Import |
| --- | --- |
| The version | `debussy.__version__` |
| The Airflow loader | `from debussy.orchestrator.airflow import load_dags` |
| The environment | `from debussy.core.config.environment import ConfigEnvironment` |
| The `pipeline:` section | `from debussy.core.config.pipeline import ConfigPipeline` |
| A pipeline type's config | the classes `COMPOSITION_TYPES` in `debussy.pipeline` names, such as `debussy.pipeline.data_ingestion.config.rdbms.ConfigRdbmsDataIngestion` |
| A movement's parameters | the movement parameter classes of each pipeline type, such as `debussy.pipeline.data_ingestion.config.movement_parameters.RdbmsDataIngestionMovementParameters` |
| The deprecation warning | `from debussy.core.deprecation import DebussyDeprecationWarning` |

The [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide#pipelines-in-python) shows them at work. Arguments of these classes and functions follow the same rules as YAML keys.

## Extending Debussy

Custom motifs, phrases, movements, compositions, providers and engines build on these:

| What | Import |
| --- | --- |
| The semantic model | `CompositionBase`, `MovementBase`, `PhraseBase` and `MotifBase`, and their protocols, in `debussy.core.model.composition`, `.movement`, `.phrase` and `.motif` |
| The task contract | `debussy.core.contracts.tasks`: `TaskSpec`, `RunContext` |
| Named actions and their params | `debussy.core.contracts.actions.<family>` |
| The neutral table definition | `debussy.core.contracts.table` |
| A provider's or an engine's declarations | the constants the docstrings of `debussy.provider` and `debussy.engine` list |

These are public, but younger than the rest: a minor release may change them while 2.x adds orchestrators, engines and databases. Each change is in the changelog, under "Changed", with what to do. A custom motif that overrides `build()` and creates Airflow operators keeps working on Airflow; to run it with `debussy run` too, define `tasks()` instead.

## Deprecated names

Each of these still works, with a `DebussyDeprecationWarning`, and stops working in 3.0. `debussy migrate` rewrites the YAML and DAG files that use them.

| Deprecated | Use instead |
| --- | --- |
| `dag_parameters`, with `dag_id` and `schedule_interval` | `pipeline`, with `id` and `schedule`; Airflow-only keys under `pipeline.airflow` |
| `ingestion_parameters`, `transformation_parameters`, `extraction_movements` | `movements` |
| `extraction_engine`, `load_engine`, `spark_config`, `dataproc_config`, `dataproc_serverless_config` | `engine` |
| `source_type`, `source_name`, `source_connection`, `secret_manager_uri` | `source: {type, name, connection}` |
| a top-level `description` | `pipeline.description` |
| `data_partitioning.gcs_partition_schema` | `data_partitioning.storage_partition_schema` |
| `dbt_run_parameters.models` | `dbt_run_parameters.select` |
| the `gcp_conn_id` argument of the reverse ETL storage motifs | `storage_conn_id` |
| `dag_parameters=` in Python | `pipeline=ConfigPipeline(...)` |

The 1.x composition types `reverse_etl_bigquery_to_mysql`, `reverse_etl_bigquery_to_rdbms` and `reverse_etl_bigquery_to_storage` are not aliases: loading one fails with the name to use instead (`reverse_etl_warehouse_to_rdbms` or `reverse_etl_warehouse_to_storage`), and `debussy migrate` rewrites them.

[docs/migration.md](migration.md) explains the upgrade from 1.x.
