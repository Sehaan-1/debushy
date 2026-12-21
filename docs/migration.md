# Migrating from Debussy 1.x to 2.0

Debussy 2.0 renames the package, moves to Airflow 3 and replaces the per-pipeline DAG files with one loader. This guide walks through the changes a 1.x project needs, in the order you are likely to meet them. The [changelog](../CHANGELOG.md) lists every change.

## The short way: `debussy migrate`

After installing 2.0 (sections 1 and 2), run it on your DAGs folder. It changes nothing until you add `--write`:

```bash
debussy migrate dags/            # what would change, and what is left by hand
debussy migrate dags/ --diff     # the same, with a diff of each file
debussy migrate dags/ --write    # apply it
debussy migrate dags/ --check    # in CI: exit 1 while something would change
```

It does the YAML steps of sections 3 to 5 and 7 for you, keeping comments: `composition_type` and `os_env_prefix` from each `airflow_easy_setup` DAG file, `dag_parameters` to `pipeline`, `schedule_interval`, the shared keys of section 5 (`movements`, `engine`, `source`, `pipeline.description`), the Airflow 3 template names, `DEBUSSY_CONCERT__` variables (in table schemas and dbt files too), `gs://${DEBUSSY__..._BUCKET}`, `secret_manager_uri` and `dataproc_config`, `gcs_partition_schema` (now `storage_partition_schema`), `dbt_run_parameters.models` (now `select`), the old reverse ETL types, and the environment file in the flat layout (whose comments are lost). It deletes the `airflow_easy_setup` DAG files and writes one loader, `debussy_dags.py`. Pass `--dags-folder` if the folder you give is not the one `${DEBUSSY_CONCERT__DAGS_FOLDER}` stood for.

What it leaves by hand, and lists: Python code that imports `debussy_concert` (section 6), Airflow 2 template names with no exact replacement, partitions named after `logical_date` (section 5), and `data` or `schema` under `dbt_run_parameters` (`dbt run` has no such flag: delete the key). Commit before running it with `--write`, so that `git diff` shows the result.

## 1. Python and Airflow versions

Debussy 2.0 needs Python 3.11.5 or later and Airflow 3.4 or later (below 4). Python 3.11.0 to 3.11.4 are not supported because of vulnerabilities in `soupsieve`; see the changelog. Airflow 3.4 supports Python 3.11 to 3.14 and excludes 3.15, so the Airflow extras need Python 3.14 or earlier for now. On Cloud Composer, use a Composer 3 environment that runs Airflow 3.

## 2. Install the new package

The package is now `debussy`, not `debussy_concert`, and the Airflow, Google Cloud, dbt, MySQL and SFTP dependencies are extras. Install the ones your pipelines use:

```bash
pip uninstall debussy_concert debussy-airflow airflow-dbt
pip install "debussy[airflow-gcp,dbt]"      # add airflow-mysql or airflow-sftp for reverse ETL
```

The [User's Guide](https://github.com/debussy-labs/debussy/wiki/User's-Guide#installation) lists every extra. The ones a 1.x project usually needs: `airflow-gcp` (Airflow with the Google provider, for the BigQuery, Dataproc and Cloud Storage motifs), `dbt`, and `airflow-mysql` or `airflow-sftp` for reverse ETL. Without the Google provider (`airflow` and `gcp` alone), the cloud motifs run their local functions inside the task, with a warning (no deferrable mode, job links or OpenLineage).

`debussy-airflow` and `airflow-dbt` are no longer dependencies: their operators and hooks now live in `debussy.orchestrator.airflow`.

## 3. Rename imports and environment variables

| 1.x | 2.0 |
| --- | --- |
| `import debussy_concert...` | `import debussy...` |
| `${DEBUSSY_CONCERT__DAGS_FOLDER}` | `${DEBUSSY__DAGS_FOLDER}` |
| `${DEBUSSY_CONCERT__<NAME>}` | `${DEBUSSY__<NAME>}` |

Update the YAML files too: environment variables are read from them, for example in `raw_table_definition` paths.

The environment YAML groups its keys by platform, warehouse, layer and engine. Loading a file in the old flat layout fails with a message that prints the same values in the new layout, ready to paste (`debussy migrate` converts it too):

```yaml
platform:
  type: gcp
  connection_id: google_cloud_debussy   # was data_lakehouse_connection_id
  project: my-project
  region: us-central1
  zone: us-central1-a
warehouse:
  type: bigquery                        # new: bigquery, actian or duckdb
layers:
  transient: {landing_bucket: my-landing-bucket}
  raw: {raw_vault_bucket: my-raw-vault-bucket, raw_dataset: raw}
  clean: {trusted_dataset: trusted}
  reverse_etl: {reverse_etl_dataset: reverse_etl, temp_dataset: temp, reverse_etl_bucket: my-bucket}
engines:
  spark: {staging_bucket: my-staging-bucket, artifact_bucket: my-artifact-bucket}
```

- `raw_vault_dataset` is gone, with the external table and MERGE phrase that used it (it had no MERGE implementation).
- The Spark keys (`staging_bucket`, `artifact_bucket`) are needed only by pipelines that use the Spark engine (Dataproc).
- `platform` is the cloud of the buckets (`gcp`, `aws` or `azure`). Buckets are written as in 1.x, `bucket/prefix` with no scheme: the platform gives it, and a value with a scheme is an error.
- Table names are `<catalog>.<schema>.<table>`. On BigQuery the catalog is the platform's `project` unless `warehouse.catalog` names another one.
- Code reads the keys flat, as before (`environment.raw_dataset`, `environment.project`), and the `DEBUSSY__<KEY>` variables keep their names (`DEBUSSY__PROJECT`, `DEBUSSY__RAW_DATASET`, `DEBUSSY__WAREHOUSE_CONNECTION_ID`). The bucket variables are now URIs (`DEBUSSY__ARTIFACT_BUCKET=gs://my-bucket/artifacts`): replace `gs://${DEBUSSY__ARTIFACT_BUCKET}/path` with `${DEBUSSY__ARTIFACT_BUCKET}/path` in your YAML files.
- To start a new file instead of converting one, run `debussy init`.
- Without a warehouse, a local run uses a local DuckDB file with a warning, and an Airflow DAG fails to build.

## 4. Replace the DAG files with one loader

`airflow_easy_setup` and the one-file-per-pipeline setup are gone. Delete the per-pipeline DAG files and add one file to your DAGs folder:

```python
from debussy.orchestrator.airflow import load_dags

load_dags(
    globals(), pipelines_dir="pipelines", environment_file="pipelines/environment.yaml"
)
```

Every YAML file under `pipelines_dir` with a top-level `composition_type` key becomes a DAG. The arguments of `airflow_easy_setup` move into the YAML file:

| `airflow_easy_setup(...)` argument | YAML key in the composition file |
| --- | --- |
| `composition_type="rdbms_ingestion"` | `composition_type: rdbms_ingestion` |
| `os_env_prefix="MYSQL_SAKILA_DAILY"` | `os_env_prefix: MYSQL_SAKILA_DAILY` |

Pipelines built in Python (with `ConfigRdbmsDataIngestion` and friends) go to the same loader, instead of `inject_dependencies` and `composition.play(...)`:

```python
load_dags(globals(), pipelines=[config_composition])
```

A pipeline that fails to build is logged and skipped, so the other DAGs of the file still load. Pass `strict=True` to raise instead, for example in CI.

## 5. Update DAG parameters and templates for Airflow 3

- `dag_parameters` is now `pipeline`, with `id` instead of `dag_id` and `schedule` instead of `schedule_interval`. The keys every orchestrator understands stay at its top (`id`, `description`, `tags`, `schedule`, `timezone`, `start_date`, `end_date`, `max_active_runs`, `retries`, `retry_delay`); the Airflow-only ones move under `pipeline.airflow`:

  ```yaml
  # 1.x
  dag_parameters:
    dag_id: sales
    schedule_interval: "@daily"
    catchup: true
    default_args: {owner: data}

  # 2.0
  pipeline:
    id: sales
    schedule: "@daily"
    airflow:
      catchup: true
      default_args: {owner: data}
  ```

  `dag_parameters` still works until 3.0, with a deprecation warning.
- Every pipeline type reads the same keys: the movements list is `movements` (was `ingestion_parameters`, `transformation_parameters` or `extraction_movements`), the engine is `engine` (was `extraction_engine` or `load_engine`, with `spark_config`), the ingestion's source is `source` (was `source_type`, `source_name` and `source_connection`), and the description is `pipeline.description` (the top-level `description` was not shown anywhere):

  ```yaml
  # 1.x
  source_name: sakila
  source_type: mysql
  description: mysql ingestion
  secret_manager_uri: projects/my-project/secrets/mysql_dev
  ingestion_parameters:
    - name: film

  # 2.0
  source:
    type: mysql
    name: sakila
    connection: projects/my-project/secrets/mysql_dev
  movements:
    - name: film
  ```

  The old keys still work until 3.0, with a deprecation warning.
- Airflow 3 removed `execution_date`, `next_execution_date` and their relatives. Use `logical_date` and `data_interval_end`:

  | 1.x template | 2.0 template |
  | --- | --- |
  | `{{ execution_date.strftime('%Y%m%d') }}` | `{{ logical_date.strftime('%Y%m%d') }}` |
  | `{{ next_execution_date }}` | `{{ data_interval_end }}` |

- `macros.ds_format(logical_date, ...)` fails on Airflow 3, because a logical date no longer prints with a `T`. Use `logical_date.strftime(...)` instead.
- Build raw vault paths with `{{ run_start }}` instead of `{{ dag_run.start_date }}`, for example `_ts_ingestion={{ run_start.strftime('%Y-%m-%d %H:%M:%S%z') }}`. Airflow resets `dag_run.start_date` when you clear tasks of a finished run, so a cleared load task looked for files under a new path ([#35](https://github.com/debussy-labs/debussy/issues/35)). `run_start` is read from the movement's `begin_dag` task, which keeps its value until it runs again. `dag_run.start_date` still renders.
- The `${<prefix>_WINDOW_START}` and `${<prefix>_WINDOW_END}` variables from `os_env_prefix` keep their names. They now expand to `data_interval_start` and `data_interval_end` templates, with the time of day (`%Y-%m-%d %H:%M:%S`), so hourly and quarter-hour windows are no longer empty. A cron `schedule` gets a `CronDataIntervalTimetable`, so each run covers the interval from the previous schedule time to its own, as on Airflow 2, whatever `[scheduler] create_cron_data_intervals` says. Use `data_interval_start` rather than `logical_date` for anything that names the window's partition, such as `destination_partition`: they differ in manual runs and in `airflow dags test`, which cover the last complete interval before the date given.
- Manual runs triggered without a logical date (the Airflow 3 default) work: Debussy renders them as if triggered with the trigger time as logical date.
- Reverse ETL to SFTP uses the Airflow SFTP provider's connection: in the connection's extra, rename `ignore_hostkey_verification` to `no_host_key_check` and `private_key_pass` to `private_key_passphrase` (`private_key` keeps its name).
- Reverse ETL: `reverse_etl_bigquery_to_storage` is now `reverse_etl_warehouse_to_storage`. To a database: replace `composition_type: reverse_etl_bigquery_to_mysql` with `reverse_etl_warehouse_to_rdbms`, and `destination_type: rdbms` with the database, `mysql` (also `postgresql`, `sqlite` or `mssql` in 2.0).

## 6. Custom code that imports Debussy internals

Skip this section if your pipelines only use YAML or the config classes.

| 1.x | 2.0 |
| --- | --- |
| `debussy_concert.core.service.workflow.airflow.AirflowService` | `debussy.orchestrator.airflow.dag.service.AirflowService` |
| `StartMotif`, `EndMotif` (Airflow default motifs) | `debussy.core.lifecycle` |
| `TableReference`, `BigQueryTimePartitioning`, `BigQueryJobMixin` | `debussy.provider.cloud.gcp.bigquery.jobs` |
| `BigQueryQueryJobMotif` | `debussy.pipeline.reverse_etl.motif.warehouse_query.WarehouseQueryMotif` |
| `BigQueryExtractJobMotif` | `debussy.pipeline.reverse_etl.motif.warehouse_extract.WarehouseExtractMotif` |
| `LoadGcsToBigQueryHivePartitionMotif` | `debussy.pipeline.data_ingestion.motif.load_table.LoadStorageToTableMotif` |
| `CreateBigQueryTableMotif`, `CreateExternalBigQueryTableMotif` | `CreateTableMotif`, `CreateExternalTableMotif` (same modules) |
| Debussy's BigQuery and Dataproc operator subclasses | `debussy.provider.cloud.gcp.airflow` |
| Airflow `DummyMotif` | removed (no replacement) |
| `BigQueryTable`, `BigQueryTableSchema`, `BigQueryTableField`, `BigQueryPolicyTags`, and `BigQueryTimePartitioning` of `debussy_concert.core.entities.table` | `Table`, `TableSchema`, `Column`, `PolicyTags` and `TimePartitioning` in `debussy.core.contracts.table` |
| `GoogleCloudLakeHouseService` | removed: `Table.columns()` and `Table.partitioning_dict()` |
| `DataLakehouseTransformationPhrase` | `debussy.pipeline.data_transformation.phrase.WarehouseTransformationPhrase` |
| `TablesService` | removed (it had no users) |
| `DataprocExportRdbmsTableToGcsMotif`, `DataprocServerlessExportRdbmsTableToGcsMotif` | `debussy.pipeline.data_ingestion.motif.export_table.SparkExportRdbmsTableToStorageMotif` (the runner comes from the environment) |
| `PClusterMotifMixin` | removed (it had no users) |

Custom motifs that override `build()` and create Airflow operators keep working. New motifs can define `tasks()` instead and return orchestrator-neutral `TaskSpec` objects (see `debussy.core.contracts.tasks`). The Airflow orchestrator builds those as operators.

## 7. RDBMS ingestion with Dataproc

Pipelines with `dataproc_config` keep working, but the PySpark scripts of `examples/scripts/pyspark` are gone: the job ships in the package and `debussy env create` uploads it to `{artifact_bucket}/debussy/<version>/spark/`. Run `debussy env create` once per Debussy version. The new keys:

```yaml
# 1.x
secret_manager_uri: projects/my-project/secrets/mysql_dev
dataproc_config:
  machine_type: n1-standard-2
  num_workers: 0
  subnet: subnet-cluster-services
  parallelism: 60
  pip_packages: [google-cloud-secret-manager]

# 2.0
source:
  connection: projects/my-project/secrets/mysql_dev   # with type and name
engine:
  type: spark
  options:
    machine_type: n1-standard-2
    num_workers: 0
    subnet: subnet-cluster-services
    parallelism: 60
```

The cluster no longer needs `google-cloud-secret-manager`: a task stages the connection as a temporary file in the staging bucket (see [docs/local.md](local.md#rdbms-ingestion-with-spark)). `dataproc_serverless_config` becomes `engine: {type: spark, runner: dataproc_serverless, options: {...}}`, or set `engines.spark.runner` in the environment.
