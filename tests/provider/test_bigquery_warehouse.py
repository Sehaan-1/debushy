"""The warehouse actions on BigQuery: neutral params -> BigQuery requests."""

import pytest

from debussy.provider.cloud.gcp.bigquery.warehouse import bigquery_request

COLUMNS = [{"name": "id", "type": "INT64"}]


def test_create_table():
    action, params = bigquery_request(
        "warehouse.create_table",
        {
            "table": "p.d.t",
            "columns": COLUMNS,
            "partitioning": {"type": "DAY", "field": "ts", "expiration_ms": None},
            "connection_id": "c",
            "location": "US",  # unknown params go to BigQuery as they are
        },
    )
    assert action == "bigquery.create_table"
    assert params == {
        "project_id": "p",
        "dataset_id": "d",
        "table_id": "t",
        "table_resource": {
            "schema": {"fields": COLUMNS},
            "timePartitioning": {"type": "DAY", "expirationMs": None, "field": "ts"},
        },
        "gcp_conn_id": "c",
        "if_exists": "log",
        "location": "US",
    }


def test_external_table():
    _, params = bigquery_request(
        "warehouse.create_table",
        {"table": "p.d.t", "external": {"source_uri_prefix": "gs://b/t"}},
    )
    assert params["table_resource"] == {
        "type": "EXTERNAL",
        "externalDataConfiguration": {
            "hivePartitioningOptions": {"mode": "AUTO", "sourceUriPrefix": "gs://b/t"},
            "sourceFormat": "PARQUET",
            "sourceUris": ["gs://b/t/*.parquet"],
        },
    }
    assert params["gcp_conn_id"] == "google_cloud_default"


def test_update_table():
    action, params = bigquery_request(
        "warehouse.update_table",
        {
            "table": "p.d.t",
            "columns": COLUMNS,
            "partitioning": {"type": "DAY", "field": "ts", "expiration_ms": None},
            "connection_id": "c",
        },
    )
    assert action == "bigquery.update_table"
    assert params == {
        "project_id": "p",
        "dataset_id": "d",
        "table_id": "t",
        # The REST field of the neutral partitioning, like a create sends:
        # a table resource has no "partitioning" field.
        "table_resource": {
            "schema": {"fields": COLUMNS},
            "timePartitioning": {"type": "DAY", "expirationMs": None, "field": "ts"},
        },
        "gcp_conn_id": "c",
    }


def test_update_table_without_partitioning():
    _, params = bigquery_request(
        "warehouse.update_table", {"table": "p.d.t", "columns": COLUMNS}
    )
    assert params["table_resource"] == {"schema": {"fields": COLUMNS}}


def test_load():
    action, params = bigquery_request(
        "warehouse.load",
        {
            "table": "p.d.t",
            "partition": "20240131",
            "source_uris": ["gs://b/t/x=1/*.parquet"],
            "source_format": "parquet",
            "hive_partitioning_prefix": "gs://b/t",
            "columns": COLUMNS,
            "write_mode": "truncate",
            "create_mode": "if_needed",
        },
    )
    assert action == "bigquery.insert_job"
    load = params["configuration"]["load"]
    assert load["destinationTable"]["tableId"] == "t$20240131"
    assert load["sourceFormat"] == "PARQUET"
    assert load["writeDisposition"] == "WRITE_TRUNCATE"
    assert load["createDisposition"] == "CREATE_IF_NEEDED"
    assert load["schema"] == {"fields": COLUMNS}
    assert load["hivePartitioningOptions"] == {
        "mode": "AUTO",
        "sourceUriPrefix": "gs://b/t",
    }


def test_query_and_extract():
    _, params = bigquery_request(
        "warehouse.query",
        {
            "sql": "SELECT 1",
            "destination_table": "p.d.t",
            "write_mode": "append",
            "partitioning": {"type": "DAY", "field": "_ts"},
        },
    )
    query = params["configuration"]["query"]
    assert query["query"] == "SELECT 1"
    assert query["writeDisposition"] == "WRITE_APPEND"
    assert query["timePartitioning"] == {
        "type": "DAY",
        "expirationMs": None,
        "field": "_ts",
    }
    _, params = bigquery_request(
        "warehouse.extract",
        {"table": "p.d.t", "destination_uris": "gs://b/x.csv", "format": "csv"},
    )
    assert params["configuration"]["extract"] == {
        "sourceTable": {"projectId": "p", "datasetId": "d", "tableId": "t"},
        "destinationUris": ["gs://b/x.csv"],
        "destinationFormat": "CSV",
    }


def test_errors():
    with pytest.raises(ValueError, match="Unknown warehouse action"):
        bigquery_request("warehouse.merge", {})
    with pytest.raises(ValueError, match="write_mode must be one of"):
        bigquery_request(
            "warehouse.query", {"sql": "SELECT 1", "write_mode": "WRITE_APPEND"}
        )
    with pytest.raises(ValueError, match="<catalog>.<schema>.<table>"):
        bigquery_request("warehouse.update_table", {"table": "d.t"})


def test_load_query_and_extract_need_a_qualified_table():
    """The job paths say what they were given, not AttributeError on None."""
    with pytest.raises(ValueError, match="<catalog>.<schema>.<table>"):
        bigquery_request(
            "warehouse.load",
            {"table": "d.t", "source_uris": ["gs://b/t/*.parquet"]},
        )
    with pytest.raises(ValueError, match="<catalog>.<schema>.<table>"):
        bigquery_request(
            "warehouse.query", {"sql": "SELECT 1", "destination_table": "d.t"}
        )
    with pytest.raises(ValueError, match="<catalog>.<schema>.<table>"):
        bigquery_request(
            "warehouse.extract",
            {"table": "typo", "destination_uris": ["gs://b/t.csv"]},
        )


def test_query_into_a_partition():
    _, params = bigquery_request(
        "warehouse.query",
        {
            "sql": "SELECT 1",
            "destination_table": "p.d.t",
            "write_mode": "truncate",
            "partitioning": {"type": "DAY", "field": "_ts"},
            "partition": "20220101",
        },
    )
    query = params["configuration"]["query"]
    assert query["destinationTable"]["tableId"] == "t$20220101"
    assert query["writeDisposition"] == "WRITE_TRUNCATE"


def test_truncate_without_a_partition_warns_that_it_replaces_the_table(caplog):
    caplog.set_level("WARNING")
    bigquery_request(
        "warehouse.query",
        {"sql": "SELECT 1", "destination_table": "p.d.t", "write_mode": "truncate"},
    )
    assert "replaces the whole table p.d.t" in caplog.text
    caplog.clear()
    bigquery_request(
        "warehouse.query",
        {
            "sql": "SELECT 1",
            "destination_table": "p.d.t",
            "write_mode": "truncate",
            "partition": "20220101",
        },
    )
    bigquery_request(
        "warehouse.query",
        {"sql": "SELECT 1", "destination_table": "p.d.t", "write_mode": "append"},
    )
    assert caplog.text == ""
