"""The warehouse actions on BigQuery.

``bigquery_request`` turns a ``warehouse.*`` action and its neutral params
(``debussy.core.contracts.actions.warehouse``) into the BigQuery action and params that run
it: ``bigquery.create_table`` and ``bigquery.update_table`` with a REST table
resource, or ``bigquery.insert_job`` with a REST job configuration. The
Airflow side (``debussy.provider.cloud.gcp.airflow``) builds the BigQuery operators
from it; the functions below run it locally with the client libraries
(``debussy.provider.cloud.gcp.bigquery.client``).
"""

import logging

from debussy.core.contracts.actions import warehouse
from debussy.provider.cloud.gcp import bigquery
from debussy.provider.cloud.gcp.bigquery.jobs import (
    BigQueryJobMixin,
    BigQueryTimePartitioning,
)
from debussy.provider.cloud.gcp.credentials import DEFAULT_CONN_ID

log = logging.getLogger(__name__)

_WRITE_DISPOSITIONS = {
    "append": "WRITE_APPEND",
    "truncate": "WRITE_TRUNCATE",
    "empty": "WRITE_EMPTY",
}
_CREATE_DISPOSITIONS = {"if_needed": "CREATE_IF_NEEDED", "never": "CREATE_NEVER"}

# Neutral params every action takes, which are not passed on to BigQuery.
_COMMON = {"connection_id"}
_PARAMS = {
    warehouse.CREATE_TABLE: {
        "table",
        "columns",
        "partitioning",
        "external",
        "if_exists",
    },
    warehouse.UPDATE_TABLE: {"table", "columns", "partitioning"},
    warehouse.LOAD: {
        "table",
        "source_uris",
        "source_format",
        "partition",
        "hive_partitioning_prefix",
        "columns",
        "write_mode",
        "create_mode",
        "schema_update_options",
    },
    warehouse.QUERY: {
        "sql",
        "destination_table",
        "write_mode",
        "create_mode",
        "partitioning",
        "partition",
    },
    warehouse.EXTRACT: {
        "table",
        "destination_uris",
        "format",
        "field_delimiter",
        "print_header",
        "compression",
    },
}

_jobs = BigQueryJobMixin()


def _write(mode):
    return _WRITE_DISPOSITIONS[warehouse.check_write_mode(mode)] if mode else None


def _warn_full_replace(table: str, partition: str | None, mode) -> None:
    if mode == "truncate" and not partition:
        log.warning(
            "write_mode truncate without a partition replaces the whole table %s",
            table,
        )


def _create(mode):
    return _CREATE_DISPOSITIONS[warehouse.check_create_mode(mode)] if mode else None


def time_partitioning(partitioning: dict | None) -> BigQueryTimePartitioning | None:
    """The BigQuery time partitioning of a neutral ``partitioning``."""
    if not partitioning:
        return None
    return BigQueryTimePartitioning(
        type=partitioning["type"],
        expiration_ms=partitioning.get("expiration_ms"),
        field=partitioning.get("field"),
    )


def _table_resource(params: dict) -> dict:
    """The REST table resource the params describe.

    Both a create and an update send BigQuery's own ``timePartitioning`` of
    the neutral ``partitioning``: a table resource has no ``partitioning``
    field, and a partitioning that BigQuery cannot apply fails the request
    instead of being dropped.
    """
    external = params.get("external")
    if external:
        prefix = external["source_uri_prefix"]
        source_format = external.get("format", "PARQUET").upper()
        options = {}
        if external.get("hive_partitioning", True):
            options["hivePartitioningOptions"] = {
                "mode": "AUTO",
                "sourceUriPrefix": prefix,
            }
        options["sourceFormat"] = source_format
        options["sourceUris"] = [f"{prefix}/*.{source_format.lower()}"]
        return {"type": "EXTERNAL", "externalDataConfiguration": options}
    resource = {"schema": {"fields": params.get("columns") or []}}
    partitioning = time_partitioning(params.get("partitioning"))
    if partitioning:
        resource["timePartitioning"] = partitioning.to_dict()
    return resource


def _configuration(action: str, params: dict) -> dict:
    if action == warehouse.LOAD:
        prefix = params.get("hive_partitioning_prefix")
        table = params["table"]
        _warn_full_replace(table, params.get("partition"), params.get("write_mode"))
        if params.get("partition"):
            table = f"{table}${params['partition']}"
        return _jobs.load_configuration(
            destination_table=table,
            source_uris=params["source_uris"],
            source_format=params.get("source_format", "PARQUET").upper(),
            write_disposition=_write(params.get("write_mode")),
            create_disposition=_create(params.get("create_mode")),
            schema={"fields": params["columns"]}
            if params.get("columns") is not None
            else None,
            schema_update_options=params.get("schema_update_options"),
            hive_partitioning_options={"mode": "AUTO", "sourceUriPrefix": prefix}
            if prefix
            else None,
        )
    if action == warehouse.QUERY:
        destination = params.get("destination_table")
        if destination:
            _warn_full_replace(
                destination, params.get("partition"), params.get("write_mode")
            )
        if destination and params.get("partition"):
            # A partition decorator: WRITE_TRUNCATE replaces that partition.
            destination = f"{destination}${params['partition']}"
        return _jobs.query_configuration(
            sql_query=params["sql"],
            destination_table=destination,
            create_disposition=_create(params.get("create_mode")),
            write_disposition=_write(params.get("write_mode")),
            time_partitioning=time_partitioning(params.get("partitioning")),
        )
    if action == warehouse.EXTRACT:
        return _jobs.extract_configuration(
            params["table"],
            params["destination_uris"],
            params.get("field_delimiter"),
            params.get("format", "CSV").upper(),
            params.get("print_header"),
            params.get("compression"),
        )
    raise ValueError(f"{action} is not a BigQuery job")


def bigquery_request(action: str, params: dict) -> tuple[str, dict]:
    """The BigQuery action and params that run the warehouse ``action``.

    Params the action does not know (``location``, ``project_id``...) are
    passed on as they are.
    """
    if action not in _PARAMS:
        raise ValueError(f"Unknown warehouse action {action!r}")
    known = _PARAMS[action] | _COMMON
    extra = {key: value for key, value in params.items() if key not in known}
    connection = {"gcp_conn_id": params.get("connection_id") or DEFAULT_CONN_ID}
    if action in (warehouse.CREATE_TABLE, warehouse.UPDATE_TABLE):
        # BigQuery calls the catalog a project and the schema a dataset.
        project_id, dataset_id, table_id = warehouse.split_table(params["table"])
        request = {
            "project_id": project_id,
            "dataset_id": dataset_id,
            "table_id": table_id,
            "table_resource": _table_resource(params),
            **connection,
        }
        if action == warehouse.CREATE_TABLE:
            request["if_exists"] = params.get("if_exists", "log")
            return "bigquery.create_table", {**request, **extra}
        return "bigquery.update_table", {**request, **extra}
    return "bigquery.insert_job", {
        "configuration": _configuration(action, params),
        **connection,
        **extra,
    }


def _run(action: str, params: dict) -> str:
    name, request = bigquery_request(action, params)
    return getattr(bigquery, name.partition(".")[2])(**request)


def create_table(**params) -> str:
    """``warehouse.create_table`` on BigQuery. Returns the table id."""
    return _run(warehouse.CREATE_TABLE, params)


def update_table(**params) -> str:
    """``warehouse.update_table`` on BigQuery. Returns the table id."""
    return _run(warehouse.UPDATE_TABLE, params)


def load(**params) -> str:
    """``warehouse.load`` on BigQuery: a load job. Returns the job id."""
    return _run(warehouse.LOAD, params)


def query(**params) -> str:
    """``warehouse.query`` on BigQuery: a query job. Returns the job id."""
    return _run(warehouse.QUERY, params)


def extract(**params) -> str:
    """``warehouse.extract`` on BigQuery: an extract job.

    Returns the job id.
    """
    return _run(warehouse.EXTRACT, params)


# ---------------------------------------------------------------------------
# Schemas (debussy env check / create)
# ---------------------------------------------------------------------------
def schema_exists(
    catalog: str, schema: str, connection_id: str | None = None, location=None
) -> bool:
    """Whether the dataset ``<catalog>.<schema>`` exists."""
    from google.api_core.exceptions import NotFound

    from debussy.provider.cloud.gcp.bigquery.client import bigquery_client

    client = bigquery_client(connection_id or DEFAULT_CONN_ID, project=catalog)
    try:
        client.get_dataset(f"{catalog}.{schema}")
    except NotFound:
        return False
    return True


def create_schema(
    catalog: str, schema: str, connection_id: str | None = None, location=None
) -> str:
    """Create the dataset ``<catalog>.<schema>`` in ``location``."""
    from google.cloud import bigquery as bq

    from debussy.provider.cloud.gcp.bigquery.client import bigquery_client

    client = bigquery_client(connection_id or DEFAULT_CONN_ID, project=catalog)
    dataset = bq.Dataset(f"{catalog}.{schema}")
    if location:
        dataset.location = location
    client.create_dataset(dataset, exists_ok=True)
    return f"{catalog}.{schema}"
