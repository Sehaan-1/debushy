"""BigQuery load job configurations."""

import pytest

from debussy.provider.cloud.gcp.bigquery.jobs import BigQueryJobMixin, TableReference

HIVE = {"mode": "AUTO", "sourceUriPrefix": "gs://raw/t/"}


def hive_options(options):
    configuration = BigQueryJobMixin().load_configuration(
        "p.raw.t", "gs://raw/t/*", "PARQUET", hive_partitioning_options=options
    )
    return configuration["load"]["hivePartitioningOptions"]


def test_a_table_reference_of_three_names():
    reference = TableReference("p.d.t")

    assert reference.to_dict() == {
        "projectId": "p",
        "datasetId": "d",
        "tableId": "t",
    }


@pytest.mark.parametrize("table_uri", ["d.t", "t", "", ".d.t", "p..t", "p.d."])
def test_a_table_reference_needs_three_names(table_uri):
    with pytest.raises(ValueError, match="<catalog>.<schema>.<table>"):
        TableReference(table_uri)


def test_hive_partitioning_options_as_a_dict():
    assert hive_options(HIVE) == HIVE
    assert hive_options(None) is None


def test_hive_partitioning_options_from_the_client_library():
    external_config = pytest.importorskip("google.cloud.bigquery.external_config")
    options = external_config.HivePartitioningOptions()
    options.mode = "AUTO"
    options.source_uri_prefix = "gs://raw/t/"
    assert hive_options(options) == HIVE
