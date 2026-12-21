# Running pipelines locally

Debussy 2.0 runs pipelines without Airflow. The `debussy` command builds a pipeline with the local orchestrator (`debussy.orchestrator.local`) and runs its tasks one after the other in the current process. The tasks, their ids and their order are the same as in the Airflow DAG, so a pipeline is written once and runs in both places.

Local runs are meant for development, CI, demos and small production jobs that do not need a scheduler. Scheduling, catchup and parallel tasks stay with Airflow.

## Install

```bash
pip install "debussy[gcp]"     # the core, the CLI and the Google Cloud client libraries
pip install "debussy[nocloud]" # the core, the CLI and DuckDB, to run with no cloud at all
```

The base install, `pip install debussy`, has no cloud SDK. GCP pipelines need the `gcp` extra. A task that needs a missing extra fails naming it: `No module named 'google': pip install "debussy[gcp]"`.

Add `mysql`, `postgresql` or `mssql` for the database drivers of RDBMS ingestion with pandas, and `spark` (PySpark, which also needs Java) to run the Spark engine on this machine ([RDBMS ingestion with Spark](#rdbms-ingestion-with-spark)).

## Commands

```bash
debussy init environment.yaml
debussy env check
debussy env create
debussy plan pipelines/sales.yaml [--format text|json|tree|mermaid|dot]
debussy validate pipelines/sales.yaml
debussy run pipelines/sales.yaml --logical-date 2026-11-26
debussy run pipelines/sales.yaml --local
debussy migrate dags/ [--write] [--check] [--diff]
```

- `init` writes a new environment file. It asks for the platform (`gcp`, `aws`, `azure`, or `none` for local paths and DuckDB), the project, the warehouse and where each layer lives, and, when pipelines use Spark, the Spark runner and its buckets; press Enter to take the default shown. `--set KEY=VALUE` answers a question ahead (`--set project=my-project`), `--no-input` asks nothing, and `--force` overwrites an existing file.
- `env check` lists the buckets and warehouse schemas the environment names, and the Spark engine's job files, credentials folder and its expiry rule (each bucket once, with the keys that use it; a prefix inside a bucket is a folder and needs nothing) and says which exist. `env create` lists the missing ones, asks before creating them in the provider's project and region (`--yes` skips the question), and never changes or deletes what exists. A local path is a folder; on DuckDB a schema is created in the warehouse file. A resource that cannot be checked (no credentials, no permission) shows as `unknown` with the reason. Both exit with 1 while something is missing or unknown.
- `plan` prints the tasks in the order they run, with their actions and dependencies. `--format` picks another view: `json` (the plan as data, also `--json`), `tree` (the movements, phrases and motifs as a tree in the terminal, tasks numbered in run order; `after` shows only when a task does not simply follow the line above it), `mermaid` (a flowchart that GitHub, the wiki and VS Code draw: paste it in a ```` ```mermaid ```` block) or `dot` (for Graphviz: `debussy plan pipelines/sales.yaml --format dot | dot -Tsvg -o plan.svg`).
- `validate` loads the pipeline and checks it. A dbt pipeline's project and profiles files, profile name, warehouse and `dbt` installation are problems (exit 1); the tasks that run only on Airflow are reported with the reason but are not failures.
- `run` validates, then runs the tasks. Run `debussy run --help` for every option.
- `migrate` rewrites a Debussy 1.x project, or files of a 2.0 pre-release, for 2.0: pipeline YAML files (`composition_type` from their DAG file, `dag_parameters` to `pipeline`, Airflow 3 template names, `DEBUSSY__` variables, the movements key to `movements`, the engine keys (and `dataproc_config`) to `engine`, the source keys to `source`, the top-level `description` into `pipeline`), environment files in the flat layout, and the `airflow_easy_setup` DAG files, replaced by one `load_dags` file (`debussy_dags.py`). It edits the YAML as text, so comments stay. Without `--write` it changes nothing and prints what it would do, `--diff` adds a diff, and `--check` exits with 1 when something would change. It lists what is left by hand (custom code that imports `debussy_concert`, template names with no exact replacement). `--dags-folder` is the folder that `${DEBUSSY_CONCERT__DAGS_FOLDER}` stood for, by default the folder given. See the [migration guide](migration.md).

A pipeline is a YAML file with a `composition_type` key, or a pipeline defined in Python: `path/to/file.py:name` or `package.module:name`, where `name` is a config object or a `(config, composition class)` pair.

Common options:

| Option | Meaning |
| --- | --- |
| `--env FILE` | The environment YAML. Default: `$DEBUSSY_ENVIRONMENT_FILE`, else the nearest `environment.yaml` next to the pipeline or in a parent folder (`env check` and `env create` start from the current folder). |
| `--root DIR` | The folder `${DEBUSSY__DAGS_FOLDER}` stands for in the YAML. Default: `$DEBUSSY__DAGS_FOLDER`, else the current directory. Pipelines that name their files with `${DEBUSSY__PIPELINE_FOLDER}` (the folder of the YAML file, as the examples do) need neither. |
| `--logical-date DATE` | The date the run is for, in ISO format. Default: now, in UTC. |
| `--data-interval-start DATE`, `--data-interval-end DATE` | The data interval. Both default to the logical date, so set `--data-interval-end` for windows such as `${PREFIX}_WINDOW_END`. |
| `--param KEY=VALUE` | A run parameter, available in templates as `{{ params.KEY }}`. Numbers and `true`/`false` are typed; everything else is a string. |
| `--run-id ID` | The run id. Default: `local__<start time>`. |
| `--summary FILE` | Where to write the JSON run summary. Default: `runs/<pipeline>/<run id>.json` in the [local home](#the-local-home). |
| `--local` | Run with no cloud in the [local home](#the-local-home): `--storage-root <home>/data/storage` and `--warehouse <home>/data/warehouse.duckdb`, unless those are given. |
| `-q` | Log only warnings and errors. |

`debussy -h` (also `--help`, or `debussy` alone) lists the commands, `debussy <command> -h` shows a command's options, and `debussy -v` (`--version`) prints the version.

Exit codes: 0 when the run succeeded or the pipeline is valid, 1 when it failed or is not valid, 2 for a usage or loading error.

## The local home

Local runs keep their files in one folder, `.debussy/local` in the current directory, or the folder `DEBUSSY__LOCAL__HOME` names:

```
.debussy/local/
├── data/               # the data of local runs
│   ├── storage/        # cloud storage with no cloud: gs://<bucket>/<path> is storage/<bucket>/<path>
│   ├── warehouse.duckdb  # the DuckDB warehouse
│   └── sources/        # source databases, such as the examples' sakila.db
├── runs/               # the JSON summary of each run, runs/<pipeline>/<run id>.json
└── cache/jars/         # JARs the local Spark runner downloads, such as the Cloud Storage connector
```

`debussy run --local` uses its storage and warehouse, a run without a warehouse in the environment uses them too (with a warning), and `debussy init --set platform=none` puts the layers' folders under its `data/storage/`. Keep `.debussy/` out of commits.

A pipeline names its own files (schemas, a dbt project) with `${DEBUSSY__PIPELINE_FOLDER}`, the folder of the YAML file, so it runs from anywhere without `--root`.

## How a run works

- Templated task params are rendered with Jinja and Airflow's names: `logical_date`, `data_interval_start`, `data_interval_end`, `run_start` (also `dag_run.start_date`), `run_id`, `ts_nodash`, `params`, `ti.xcom_pull(task_ids=...)` and more.
- A task's return value is passed on to later tasks, by task id (`ti.xcom_pull`) and by name within the motif (`result_of()`).
- A failed task is retried as many times as its `retries` say (`--retry-delay` waits between attempts).
- `run_start` is when the run started. Build raw vault paths with it rather than `dag_run.start_date`: on Airflow it comes from the movement's `begin_dag` task, so it survives clearing tasks of a finished run, and locally `--resume` keeps it.
- After the first failure no other task runs, except `always_run` tasks such as a cluster cleanup. This is stricter than Airflow, where a task after a successful cleanup would still run.
- Logs are `key=value` lines on the `debussy.run` logger, and the JSON summary records every task's state, attempts, times, result and error.

## Partial reprocessing

```bash
debussy run pipelines/sales.yaml --only '*.LoadMotif.*'
debussy run pipelines/sales.yaml --from DataIngestionMovement_film.IngestionSourceToRawVaultStoragePhrase
debussy run pipelines/sales.yaml --resume .debussy/local/runs/sales/<run id>.json
```

- `--only TASK` runs only the matching tasks, and `--from TASK` runs the matching tasks and everything after them. Both take task ids or patterns and can be repeated. The other tasks are skipped.
- `--resume SUMMARY` continues an earlier run with its dates, `run_start`, run id, params and task results, so the rerun writes to the same partitions. Without `--only` or `--from` it reruns the tasks that did not succeed. The summary is updated in place.

## Google Cloud

The warehouse actions on BigQuery (`warehouse.create_table`, `update_table`, `load`, `query`, `extract`, see [The warehouse](#the-warehouse)) and the Spark actions on Dataproc (the `dataproc` and `dataproc_serverless` runners, see [RDBMS ingestion with Spark](#rdbms-ingestion-with-spark)) run with the Google Cloud client libraries (`debussy.provider.cloud.gcp`), from the `gcp` extra. On Airflow, the platform's `connection_id` names an Airflow connection (the Google provider's `gcp_conn_id`); set `"use_legacy_sql": false` in its extra, since the Google provider's BigQuery operators read that setting from the connection and warn while it is missing (Debussy's queries use GoogleSQL either way):

```bash
export AIRFLOW_CONN_GOOGLE_CLOUD_DEBUSSY='{"conn_type": "google_cloud_platform", "extra": {"project": "my-project", "key_path": "/keys/debussy.json", "use_legacy_sql": false}}'
```

Locally the connection id selects the credentials:

- `DEBUSSY__GCP__<CONN_ID>`, the connection id in upper case, holding a JSON object with any of `project`, `key_path` (a service account key file) and `location`:

  ```bash
  export DEBUSSY__GCP__GOOGLE_CLOUD_DEBUSSY='{"project": "my-project", "key_path": "~/keys/debussy.json"}'
  ```

- Otherwise Application Default Credentials (`gcloud auth application-default login` or `GOOGLE_APPLICATION_CREDENTIALS`), with the project from `GOOGLE_CLOUD_PROJECT` or the credentials.

## AWS and Azure

The platform may also be AWS or Azure: the environment's `platform` names the cloud of every bucket, and bucket values carry no scheme.

```yaml
platform: {type: aws, connection_id: aws_debussy, region: us-east-1}
# buckets: my-company-debussy/raw_vault -> s3://my-company-debussy/raw_vault

platform: {type: azure, connection_id: azure_debussy, account: mystorageaccount}
# buckets: debussy/raw_vault (container/path) -> abfss://debussy@mystorageaccount.dfs.core.windows.net/raw_vault
```

S3 runs with boto3 (`debussy[aws]`, `debussy.provider.cloud.aws`) and ADLS Gen2 (a storage account with hierarchical namespace) with the Azure libraries (`debussy[azure]`, `debussy.provider.cloud.azure`). On Airflow the connection id is an `aws` or `adls` Airflow connection (`debussy[airflow-aws]`, `debussy[airflow-azure]`). Locally it selects:

- `DEBUSSY__AWS__<CONN_ID>`: a JSON object with any of `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `profile_name`, `region_name` and `endpoint_url`; otherwise boto3's default chain (`AWS_*` variables, `~/.aws`, the instance role).
- `DEBUSSY__AZURE__<CONN_ID>`: a JSON object with `account_key`, `sas_token`, or a service principal (`tenant_id`, `client_id`, `client_secret`); otherwise `DefaultAzureCredential` (`az login`, a managed identity).

BigQuery reads only Cloud Storage, so an AWS or Azure platform needs another warehouse: [Actian](#the-actian-warehouse) reads all three, and DuckDB runs locally. Spark jobs run with the `local` runner for now (EMR comes next); it adds Hadoop's `hadoop-aws` or `hadoop-azure` package, matching the installed PySpark, and passes the credentials to the job in its environment, never on the command line or on disk (for ADLS, `DefaultAzureCredential` has no Hadoop equivalent, so give it a key, a SAS token or a service principal). `debussy env create` creates S3 buckets with the staged credentials' expiry rule and ADLS containers; on Azure the expiry rule is a storage account setting (lifecycle management, prefix `<staging folder>/debussy/credentials/`), which `env check` reports as missing.

Other clouds of a multi-cloud company go under `providers`, by a name you choose (`partner_aws: {type: aws, connection_id: aws_partner}`): they never hold the platform's buckets, and a URI of their storage (`s3://partner/in`) uses their connection.

## The warehouse

Motifs describe their tables, loads, queries and extracts as warehouse actions (`warehouse.create_table`, `warehouse.update_table`, `warehouse.load`, `warehouse.query`, `warehouse.extract`) with neutral params (`debussy.core.contracts.actions.warehouse`). The warehouse they run on is the environment's `warehouse` (`warehouse: {type: duckdb}` in the environment YAML, or `ConfigEnvironment(warehouse=Warehouse(type=...))` in Python):

```yaml
warehouse: {type: bigquery}   # or duckdb, actian
```

Without one, a local run uses DuckDB, with the file `.debussy/local/data/warehouse.duckdb` and, unless `--storage-root` is set, the storage folder `.debussy/local/data/storage`, and logs a warning: *No warehouse configured: using the local DuckDB file .debussy/local/data/warehouse.duckdb and the storage folder .debussy/local/data/storage. Set the environment's warehouse to one of: actian, bigquery, duckdb.* An Airflow DAG without one fails to build (*No warehouse configured: set the environment's warehouse to one of: actian, bigquery, duckdb.*), since a DuckDB file on a worker's disk would lose the data.

- `bigquery` builds the BigQuery requests: on Airflow the Google provider's operators, locally the client libraries.
- `duckdb` runs DuckDB SQL on a database file (`debussy.provider.cloud.nocloud.duckdb.warehouse`), `.debussy/local/data/warehouse.duckdb` unless `--warehouse FILE` names another one. `--warehouse` also picks DuckDB over the environment's warehouse. On Airflow, DuckDB declares no operators, so its actions run in the task with `DebussyActionOperator`; a DuckDB file takes one writer at a time, so keep it for development.
- `actian` runs Actian SQL on the Actian Data Platform Warehouse or the Actian Analytics Engine (`debussy.provider.platform.actian.data_platform.warehouse`), over the warehouse's own `connection_id` (ODBC or JDBC, as [Ingres sources](#rdbms-ingestion-with-pandas)); see [the Actian warehouse](#the-actian-warehouse).

Each provider declares the warehouses it implements, so adding one (Redshift, Snowflake...) needs no change to the core or the orchestrators: `debussy.provider.routing.warehouse` explains the steps.

The SQL of a pipeline is written in its warehouse's dialect: a reverse ETL `extract_query` for DuckDB is DuckDB SQL and names tables `<dataset>.<table>`. A reverse ETL's `extraction_query_from_temp` can also be the path of a `.sql` file, such as `${DEBUSSY__PIPELINE_FOLDER}/extract.sql`: `{reverse_etl_table_uri}` is replaced in the file, and Jinja is written with single braces (`{{ logical_date }}`).

### The Actian warehouse

The buckets stay on the platform: Cloud Storage, S3 or ADLS Gen2. The warehouse is a service of its own, so it gives its own connection ([`examples/environment_actian.yaml`](../examples/environment_actian.yaml)):

```yaml
platform: {type: gcp, connection_id: google_cloud_debussy, project: my-gcp-project}
# or {type: aws, connection_id: aws_debussy, region: us-east-1}
# or {type: azure, connection_id: azure_debussy, account: mystorageaccount}
warehouse: {type: actian, connection_id: actian_warehouse, catalog: my-database}
```

`actian_warehouse` is a connection id (locally `DEBUSSY__CONNECTION__ACTIAN_WAREHOUSE`, on Airflow an Airflow connection with the keys of `debussy.provider.platform.actian.connection` in its extra) or a secret URI. The catalog is the database. An Actian schema belongs to a user (one per user and database, named as the user), so the layers' datasets cannot be schemas of their own: every table lives in the schema of the connection's `user`, and its dataset, without the `debussy_` of the examples' names, prefixes its name (`debussy_raw.film_actor` is `"<user>"."raw__film_actor"`; a dataset `raw` would give the same name). Actian creates that schema with the user's first table, so `debussy env create` creates the `debussy_partitioning` table; the user needs the right to create tables. A query or reverse ETL SQL names the tables as on any warehouse (`debussy_raw.film_actor`, `${DEBUSSY__RAW_DATASET}.film_actor`, `{reverse_etl_table_uri}`): an unquoted `<dataset>.<table>` or `<catalog>.<dataset>.<table>` after `FROM`, `JOIN`, `INTO`, `UPDATE`, `TABLE` or `USING` is rewritten to the user's schema. A quoted name (`"other_user"."t"`) is left as written. `DEBUSSY__PROJECT` comes from the platform (none on AWS and Azure).

- Tables: `STRING` columns are `VARCHAR(4000)`, `TIMESTAMP` is `TIMESTAMP WITH TIME ZONE`; nested and repeated columns are not supported. Actian partitions by hash, so a table's time partitioning is kept in the schema's `debussy_partitioning` table, and a load into a partition first deletes that time range.
- Loads: the warehouse reads the raw vault's Parquet files itself, through a temporary external table (`CREATE EXTERNAL TABLE ... USING SPARK`, with `REFERENCE` `gs://...`, `s3a://...` for S3, or `abfss://...`); the Hive partition values of the path become constants. It needs read access to the bucket: on the Actian Data Platform, give the warehouse's cloud storage credentials access to the raw vault bucket.
- The raw vault's folders cannot hold a `:` or a space: Actian reads them through Hadoop, which fails with `Relative path in absolute URI`, so `warehouse.load` refuses such a path with a message saying so. The examples' `storage_partition_schema` writes `%Y-%m-%d %H:%M:%S`; for Actian write the timestamps as `%Y-%m-%dT%H-%M-%S` (and `%z` stays), for example `_ts_window_start={{ data_interval_start.strftime('%Y-%m-%dT%H-%M-%S') }}`. The load reads them back as `2006-02-15 00:00:00`. BigQuery and DuckDB take either form, but a BigQuery pipeline that types these columns as `TIMESTAMP` needs the default form.
- Queries are Actian SQL (`CURRENT_TIMESTAMP`, not `now()`).
- Extracts read the rows over the connection and write the files with the platform's credentials (`DEBUSSY__STORAGE_CONNECTION_ID`), as BigQuery shards them (`<name>-000000000000.parquet`), 100,000 rows per file.
- On Airflow, no provider has Actian operators: the actions run in the task (`DebussyActionOperator`), so the workers need the driver (the Actian Client for ODBC, or Java for JDBC). On Cloud Composer neither can be installed; run Actian pipelines locally or on an Airflow you manage.
- dbt transformations on Actian are not supported yet.

## RDBMS ingestion with pandas

An `rdbms_ingestion` pipeline without Spark settings uses the pandas extraction engine (`debussy.engine.pandas`; `engine: pandas`, the default). The extraction query runs in the task's own process, gets the same `_hash_key` column as the Spark job, and is written to the raw vault as one file (the `rdbms.to_storage` action; its `file_format` is `parquet`, the only format the raw vault loads today). Locally it runs with SQLAlchemy (`debussy.engine.pandas.rdbms`). On Airflow it is `RdbmsToStorageOperator`, which reads with the Airflow hook of the source's type (`debussy[airflow-mysql]`, `airflow-postgresql`, `airflow-mssql`, or `apache-airflow-providers-sqlite`) and writes with the Google provider's `GCSHook`; without that provider it logs a warning and reads with SQLAlchemy, as local runs do. Both write the same file. Pipelines with `engine: spark` use [the Spark engine](#rdbms-ingestion-with-spark).

`source.connection` (formerly `source_connection` or `secret_manager_uri`, which still work) says where the source connection is, as a JSON object (`debussy.provider.connections`):

| Value | Read from |
| --- | --- |
| `projects/<project>/secrets/<name>` | Secret Manager, latest version |
| `env:<VARIABLE>` | an environment variable |
| `file:<path>` | a file |
| a connection id | locally `DEBUSSY__CONNECTION__<ID>` (the id in upper case); on Airflow, an Airflow connection |

On Airflow, a secret becomes an Airflow connection for the duration of the task (an `AIRFLOW_CONN_<ID>` variable of the task's own process), so the provider's hook can read it; nothing is stored in Airflow.

The object has `url` (a SQLAlchemy URL), or `host`, `port`, `user`, `password` and optionally `database` (default: `source.name`) and `driver`. The default drivers are `mysql+pymysql`, `postgresql+psycopg`, `mssql+pymssql`, and `sqlite` (with `{"path": "file.db"}`). The whole query result is held in memory.

**Read-only extraction.** The extraction query runs in a read-only session, so a statement that writes fails instead of changing the source: `SET TRANSACTION READ ONLY` for PostgreSQL and MySQL, `PRAGMA query_only = ON` for SQLite, `SET SESSION READ ONLY` for Ingres. SQL Server has no such session: Debussy logs a warning, and the database user should have only `SELECT`. That user is the real protection; the read-only session is a second one. To run a query that needs a session that can write, set `"read_only": false` in the connection object (Debussy logs a warning on every run). The pandas engine only: the Spark engine wraps the query in a subquery (a statement other than `SELECT` fails), and the Airflow operator reads with the source's Airflow hook, which Debussy does not put in read-only mode.

**Ingres** (`source.type: ingres`: Ingres, Actian X, Vector and the Actian Data Platform) is read without SQLAlchemy, through a DB-API connection (`debussy.provider.platform.actian.connection`, which lists the keys). It reads over ODBC (`debussy[actian]`, pyodbc, with the Actian Client's ODBC driver installed) or JDBC (`debussy[actian-jdbc]`, JPype, with Java 17 or 21; the `iijdbc` jar is downloaded once from Maven Central, or named by `jar`). Without a `driver` key in the connection, it uses ODBC when it is installed here, else JDBC, with a warning saying why ODBC was skipped (`debussy.provider.connections.drivers`); `"driver": "odbc"` or `"jdbc"` forces one. A login or network error never falls back to the other driver. The macOS client's ODBC driver is x86_64 only, so on Apple Silicon Python the fallback picks JDBC. `port` is the Ingres Net port (ODBC) and `jdbc_port` the Data Access Server's (JDBC and Spark); the defaults, 27832 and 27839, are the Actian Data Platform's and Vector's, an Ingres instance `II` listens on 21064 and 21071. On Airflow no provider has an Ingres hook, so the operator reads as local runs do, with the Airflow connection's fields and its extra (`jdbc_port`, `driver`...). See [`examples/data_ingestion/ingres_sakila_ingestion`](../examples/data_ingestion/ingres_sakila_ingestion).

## RDBMS ingestion with Spark

With `engine: spark`, the extraction runs as a Spark job: `debussy/engine/spark/rdbms_to_storage.py`, which reads the query over JDBC, adds the same `_hash_key` as the pandas engine, casts the columns to the raw table's types (as the pandas engine does: SQLite returns timestamps as text, which BigQuery would refuse) and writes Parquet to the raw vault. Where the job runs is the Spark runner, chosen in the environment, so the same pipeline runs on a laptop, in CI or on a cluster:

```yaml
# environment.yaml
engines:
  spark:
    runner: dataproc            # dataproc, dataproc_serverless or local; default: the platform's
    staging_bucket: my-gcp-project-debussy/staging
    artifact_bucket: my-gcp-project-debussy/artifacts
    options: {}                 # the runner's settings shared by every pipeline
```

```yaml
# the pipeline
source:
  type: mysql
  name: sakila
  connection: projects/my-gcp-project/secrets/debussy_mysql_dev
engine:
  type: spark
  options:                      # the runner's settings for this pipeline
    machine_type: n1-standard-2
    num_workers: 0
    subnet: subnet-cluster-services
    parallelism: 60
```

| Runner | Runs the job | Needs |
| --- | --- | --- |
| `dataproc` | on a Dataproc cluster started for the job and deleted after it (`spark.start`, `spark.submit`, `spark.stop`) | the `gcp` provider; options `subnet`, `machine_type`, `num_workers`, `parallelism` (or a whole `cluster_config`) |
| `dataproc_serverless` | as a Dataproc Serverless batch | the `gcp` provider; option `subnet`, optionally `service_account` and `runtime_version` |
| `local` | with `spark-submit --master local[*]` on the machine that runs the task | `pip install "debussy[spark]"` and Java 17 or 21; reads the job file of the installed package; reads and writes the buckets themselves, or the storage root with `--local` |

`engine` keys with `type: spark` (`engine: spark` alone takes the defaults): `runner` (overrides the environment's), `options`, `packages` (Maven coordinates, such as the JDBC driver `org.postgresql:postgresql:42.4.0`), `jar_file_uris`, `properties` (Spark settings) and `main_file_uri` (another job file). Motifs emit the neutral actions `spark.start`, `spark.submit` and `spark.stop` (`debussy.core.contracts.actions.spark`); each provider declares its runners (`SPARK_RUNNERS`, `debussy.provider.routing.spark` explains how to add one, such as EMR or Databricks). On Airflow the Dataproc runners use the Google provider's operators, and the local runner runs in the task.

**The JDBC driver.** Spark needs the database's JDBC driver: add its Maven coordinate to `engine.packages`. Debussy adds none, so the pipeline picks the version. A job without it fails with a message saying so. Spark downloads `packages` from Maven Central with Ivy, into `~/.ivy2.5.2`; where Maven Central refuses the machine or is slow (CI runners, a proxy), set `DEFAULT_ARTIFACT_REPOSITORY` to a mirror, such as Google's `https://maven-central.storage-download.googleapis.com/maven2/`, which Spark reads in its place. The JARs that Debussy downloads itself (`iijdbc`, the Cloud Storage connector) come from Maven Central and are checked against a SHA-256.

| Database | `group:artifact` (add `:<version>`) |
| --- | --- |
| MySQL | `com.mysql:mysql-connector-j` |
| PostgreSQL | `org.postgresql:postgresql` |
| SQL Server | `com.microsoft.sqlserver:mssql-jdbc` |
| SQLite | `org.xerial:sqlite-jdbc` |
| Ingres, Actian X, Vector, Actian Data Platform | `com.ingres.jdbc:iijdbc` |

**The JDBC URL** comes from the connection: `host`, `database` and the port, which is `jdbc_port` when the connection has one, else `port` (`debussy.engine.spark.jdbc`). They differ only where the database serves JDBC on another port: Ingres' Data Access Server, `jdbc_port` (default 27839), while `port` is the Ingres Net port of ODBC. `jdbc_options` is appended to the URL as written, with the database's own separator: `?useSSL=true` (MySQL), `?sslmode=require` (PostgreSQL), `;encrypt=true` (SQL Server), `;encryption=on` (Ingres).

**Cloud storage from a laptop.** With a storage root (`--local`, `--storage-root`), the local runner reads and writes `gs://...` under it. Without one, the job reads and writes the buckets themselves: Dataproc ships the Cloud Storage connector, the PySpark of `pip` does not, so the runner adds it (the provider declares it in `SPARK_STORAGE`, `debussy.provider.cloud.gcp.dataproc.connector`). The connector's shaded JAR is downloaded once from Maven Central into `<local home>/cache/jars/` (`DEBUSSY__GCP__SPARK_CONNECTOR_JAR` names a JAR of your own instead), and the job uses the credentials of the environment's `connection_id`: the `key_path` of `DEBUSSY__GCP__<CONN_ID>`, else Application Default Credentials. `engine.properties` override the connector's settings. So `composition_spark.yaml` with a GCP environment writes the raw vault in Cloud Storage and loads BigQuery from a laptop.

**The job files.** `debussy env create` uploads the job files to `{artifact_bucket}/debussy/<version>/spark/`, and pipelines run the copy of the installed version. The local runner needs no copy (its `artifact_bucket` is optional).

**The source credentials.** The job never calls Secret Manager or any other service: a `stage_credentials` task reads `source.connection` (Secret Manager, `env:`, `file:` or a connection id, as for pandas) and writes the connection to a temporary file, `{staging_bucket}/debussy/credentials/<pipeline id>/<run id>/<movement>/<token>.json`; the job reads it, and `delete_credentials` deletes it after the job, even when the job failed. `debussy env create` also adds a lifecycle rule to the staging bucket that deletes files under `debussy/credentials/` after one day, in case a deletion did not run, keeping the bucket's other rules; `debussy env check` checks the folder and the rule.

The old keys still work, with a deprecation warning, until 3.0: `extraction_engine` and `spark_config` are `engine`, `extraction_engine: dataproc` is `spark`, and `dataproc_config` (or `dataproc_serverless_config`) is the `dataproc` (or `dataproc_serverless`, with `type: serverless`) runner's options, with `pyspark_script` as `main_file_uri`.

[`examples/data_ingestion/sqlite_sakila_ingestion/composition_spark.yaml`](../examples/data_ingestion/sqlite_sakila_ingestion/composition_spark.yaml) runs with the local runner and no cloud; CI runs it on every change.

## Reverse ETL to a database

The last task of a `reverse_etl_warehouse_to_rdbms` pipeline (`storage.to_rdbms`) loads the exported file into the destination table. The file is Parquet (`output_config: {format: PARQUET}`, recommended: it keeps the column types and NULLs) or CSV. On Airflow it is `StorageToRdbmsOperator`, which writes with the Airflow hook of the destination connection (`debussy[airflow-mysql]`, `airflow-postgresql`, `airflow-mssql`); without that provider it logs a warning and writes as local runs do, with the Airflow connection's credentials. Locally it runs with pandas (`debussy.engine.pandas.reverse_etl`). It reads the file from Cloud Storage, or from the storage root with no cloud, and upserts the rows by the table's primary key with SQLAlchemy (`MERGE` on SQL Server). The movement's `destination_type` names the database: `mysql`, `postgresql`, `sqlite` or `mssql` (or `sqlserver`); [`examples/reverse_etl/bigquery_to_sqlite`](../examples/reverse_etl/bigquery_to_sqlite) writes to a SQLite file. `destination_uri` is `<table>` or `<schema>.<table>`; SQLite has no schemas, so there `<schema>` is the file `<schema>.db` next to the database file, attached under that name and created on first use ([`examples/reverse_etl/duckdb_to_sqlite`](../examples/reverse_etl/duckdb_to_sqlite) writes `reverse_etl.films_per_actor`). A table without a primary key gets plain inserts, and a table that does not exist is created from the file's columns. In a CSV file, empty fields are NULL and BigQuery timestamps (`... UTC`) become datetimes.

**Large tables.** The warehouse may export the result as many files (`<file_name>-*.<ext>`), and the load reads them one at a time, in batches of the movement's `batch_size` rows (50,000 by default), each upserted and committed on its own: memory holds one batch. A run that fails halfway leaves the batches already committed; a rerun upserts them again, but a table without a primary key gets them twice, so give the destination one. For atomic loads and parallel writes, use [the Spark load engine](#reverse-etl-to-a-database-with-spark).

`destination_connection_id` names the destination, as `source.connection` does (`debussy.provider.connections`):

| Value | Read from |
| --- | --- |
| a connection id | locally `DEBUSSY__CONNECTION__<ID>` (the id in upper case), a JSON object; on Airflow, an Airflow connection |
| `env:<VARIABLE>`, `file:<path>`, `projects/<project>/secrets/<name>` | a secret, as for `source.connection`; on Airflow it becomes a connection for the duration of the task |

The JSON object has the keys of the source secrets: `url`, or `type` (default: the `destination_type`), `host`, `port`, `user`, `password` and `database`. For example:

```bash
export DEBUSSY__CONNECTION__MYSQL_DEV='{"type": "mysql", "host": "localhost", "user": "app", "password": "...", "database": "test"}'
```

## Reverse ETL to a database with Spark

With `engine: spark`, the load runs as a Spark job on the environment's Spark runner, as [the RDBMS ingestion with Spark](#rdbms-ingestion-with-spark) does: `debussy/engine/spark/storage_to_rdbms.py` reads the exported Parquet files and writes them over JDBC into a staging table, `<table>__dby_<id>` next to the destination, with parallel connections. Then `rdbms.merge` moves the staging rows into the destination in one transaction, by its primary key (`INSERT ... SELECT ... ON DUPLICATE KEY UPDATE` on MySQL, `ON CONFLICT` on PostgreSQL and SQLite, `MERGE` on SQL Server; plain inserts without a key; a missing destination is created with the staging table's columns), and `rdbms.drop_table` drops the staging table, whatever the outcome. A failed run leaves the destination as it was.

```yaml
composition_type: reverse_etl_warehouse_to_rdbms
engine:
  type: spark
  packages: [com.mysql:mysql-connector-j:9.1.0]
  write_partitions: 8
```

`engine` takes the ingestion's keys (`runner`, `options`, `packages`, `jar_file_uris`, `properties`, `main_file_uri`) and `write_partitions`, the number of parallel JDBC connections (SQLite always gets one). The movement's `batch_size` is the rows per JDBC insert round trip. The Spark load reads Parquet only (`output_config: {format: PARQUET}`). The destination's credentials are staged for the job as the ingestion's source credentials are (`credentials.stage`, `credentials.delete`). On Airflow, `rdbms.merge` and `rdbms.drop_table` are `MergeTableOperator` and `DropTableOperator`, with the destination's Airflow hook. On a cluster runner (Dataproc), the database must be reachable from the cluster's network.

[`examples/reverse_etl/duckdb_to_sqlite_spark`](../examples/reverse_etl/duckdb_to_sqlite_spark) runs with the local runner and no cloud; CI runs it on every change.

## Reverse ETL to storage

The last task of a `reverse_etl_warehouse_to_storage` pipeline (`storage.to_storage`) copies the exported file to its destination. The movement's `destination_type` is:

| `destination_type` | `destination_uri` | Airflow (from Cloud Storage) | Credentials |
| --- | --- | --- | --- |
| `gcs` | the object, `gs://<bucket>/<name>` | `GCSToGCSOperator` | `destination_connection_id`, which must also read the exported file |
| `sftp` | the remote folder; the file keeps its name | `GCSToSFTPOperator` (`debussy[airflow-sftp]`) | the platform's storage connection reads, `destination_connection_id` is the SFTP connection |
| `local` | a file path on the machine that runs the task | `GCSToLocalFilesystemOperator` | the platform's storage connection reads |
| `s3` | the folder `s3://<bucket>/<folder>`; the file keeps its name | `GCSToS3Operator` (`debussy[airflow-aws]`) | the platform's storage connection reads, `destination_connection_id` is the AWS connection |
| `azure_blob` | the folder `wasbs://<container>@<account>.blob.core.windows.net/<folder>`; the file keeps its name | `GCSToAzureBlobStorageOperator` (`debussy[airflow-azure]`) | the platform's storage connection reads, `destination_connection_id` is the Azure Blob Storage connection |
| `adls` | the folder `abfss://<file system>@<account>.dfs.core.windows.net/<folder>`; the file keeps its name | `StorageToStorageOperator` (`debussy[airflow-azure]`) | the platform's storage connection reads, `destination_connection_id` is the Azure Data Lake Storage Gen2 connection |

Where no provider has a transfer operator (`adls`, or any destination when the platform is AWS or Azure, so the exported file is not in Cloud Storage), Debussy's `StorageToStorageOperator` copies the file with the providers' hooks: it downloads it with the source's hook and uploads it with the destination's. It copies between any two of Cloud Storage, S3, Azure Blob Storage, Azure Data Lake Storage Gen2, SFTP and a local path.

`azure_blob` runs on Airflow only for now (`debussy validate` says so). Locally it is `debussy.provider.routing.storage.copy_file`: Cloud Storage and S3 copies run in the cloud (or under the storage root with no cloud), S3 and ADLS uploads use boto3 (`debussy[aws]`) and the ADLS Gen2 library (`debussy[azure]`), and SFTP uploads use paramiko (`debussy[sftp]`). The SFTP connection is a JSON object with the keys of Airflow's SSH connections: `host`, `port`, `user`, `password`, and optionally `private_key`, `private_key_passphrase`, `key_file` and `no_host_key_check` (by default the host must be in the system's known hosts):

```bash
export DEBUSSY__CONNECTION__PARTNER_SFTP='{"host": "sftp.example.com", "user": "etl", "password": "..."}'
```

## With no cloud

With the `nocloud` extra (`debussy.provider.cloud.nocloud`), a GCP pipeline can run with no cloud at all, without the `gcp` extra:

```bash
debussy run pipeline.yaml --local
debussy run pipeline.yaml --storage-root .debussy/lake --warehouse .debussy/warehouse.duckdb
```

- `--storage-root DIR` (`DEBUSSY__NOCLOUD__STORAGE_ROOT`) reads and writes the buckets as folders under `DIR`: `<scheme>://<bucket>/<path>` (`gs://`, `s3://`...) as `DIR/<bucket>/<path>`.
- `--warehouse FILE` (`DEBUSSY__NOCLOUD__WAREHOUSE`) runs the warehouse actions on a DuckDB file (see [The warehouse](#the-warehouse)). A table `<catalog>.<schema>.<table>` (on BigQuery, `<project>.<dataset>.<table>`) is the DuckDB table `<schema>.<table>`. The file is attached under the environment's catalog (`warehouse.catalog`, else the provider's project, else `local`), so queries name tables `<schema>.<table>`, or `<catalog>.<schema>.<table>` as the pipeline builds them (`{reverse_etl_table_uri}`), which a schema whose name DuckDB also uses for a catalog, such as `temp`, needs. A catalog that is not a plain identifier, such as a GCP project with dashes, cannot be written unquoted in DuckDB SQL: set `warehouse.catalog`, or name tables `<schema>.<table>`.
- `--local` sets both to the [local home](#the-local-home). Tables keep their columns and time partitioning, and external tables are views over their Parquet files. Loads read Parquet files with Hive partitions, write modes and one partition at a time. Queries run DuckDB SQL into a table, and extracts write CSV, Parquet or JSON files with `COPY ... TO`.

[`examples/data_ingestion/sqlite_sakila_ingestion`](../examples/data_ingestion/sqlite_sakila_ingestion) walks through it: SQLite, Parquet files in a folder, DuckDB. CI runs it on every change.

## What runs only on Airflow

`debussy validate` names the tasks the local orchestrator cannot run (they are not failures: the pipeline is valid for Airflow). Today these are:

- `dbt.run` (dbt transformation pipelines). It needs Airflow and the `dbt` extra, which installs dbt-bigquery: the `sakila_transformation` example is written for BigQuery. dbt transformations on the Actian warehouse are not supported in 2.0; the dbt transformation and its alternatives will be reviewed in 2.x.
- Reverse ETL to Azure Blob Storage (`destination_type: azure_blob`).
- The BigQuery ingestion examples, whose source is a BigQuery query, need BigQuery.
