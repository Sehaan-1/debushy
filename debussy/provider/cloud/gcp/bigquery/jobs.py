"""BigQuery job and table references as BigQuery REST API dictionaries.

Nothing here depends on an orchestrator: motifs use these to describe BigQuery jobs,
and each orchestrator submits them its own way.
"""

from typing import TYPE_CHECKING, Union

from debussy.core.contracts.actions import warehouse as actions

if TYPE_CHECKING:
    from google.cloud.bigquery.external_config import HivePartitioningOptions


class TableReference:
    """The REST ``TableReference`` of BigQuery.

    The name is the contract's ``<catalog>.<schema>.<table>`` — the
    project, dataset and table — parsed by ``split_table``, so a name
    that is not qualified fails with the contract's ValueError on every
    path (load, query, extract), not with an AttributeError on a missed
    regex match.

    NOTE: might exist an implementation for this in the google.cloud.bigquery sdk, i could not find it
    https://cloud.google.com/bigquery/docs/reference/rest/v2/TableReference
    {
       "projectId": string,
       "datasetId": string,
       "tableId": string
    }
    """

    def __init__(self, table_uri: str):
        self.table_uri = table_uri
        self.project_id, self.dataset_id, self.table_id = actions.split_table(table_uri)

    def to_dict(self):
        ret = {
            "projectId": self.project_id,
            "datasetId": self.dataset_id,
            "tableId": self.table_id,
        }
        return ret


class BigQueryTimePartitioning:
    """The REST ``timePartitioning`` of a BigQuery table.

    NOTE: might exist an implementation for this in the google.cloud.bigquery sdk, i could not find it
    https://cloud.google.com/bigquery/docs/reference/rest/v2/tables#timepartitioning
    {
       "type": string,
       "expirationMs": string,
       "field": string,
       "requirePartitionFilter": boolean # deprecated
    }
    """

    def __init__(
        self,
        type: str,
        expiration_ms: str | None = None,
        field: str | None = None,
    ):
        if type not in ("DAY", "HOUR", "MONTH", "YEAR"):
            raise ValueError(f"Invalid type: {type}")
        self.type = type
        self.expiration_ms = expiration_ms
        self.field = field

    def to_dict(self) -> dict:
        ret = {
            "type": self.type,
            "expirationMs": self.expiration_ms,
            "field": self.field,
        }
        return ret


class BigQueryJobMixin:
    def query_configuration(
        self,
        sql_query,
        destination_table: str | None = None,
        create_disposition: str | None = None,
        write_disposition: str | None = None,
        time_partitioning: BigQueryTimePartitioning | None = None,
    ):
        time_partitioning_ref = (
            time_partitioning.to_dict() if time_partitioning else None
        )
        destination_table_ref = (
            TableReference(table_uri=destination_table).to_dict()
            if destination_table
            else None
        )
        return {
            "query": {
                "query": sql_query,
                "useLegacySql": False,
                "destinationTable": destination_table_ref,
                "createDisposition": create_disposition,
                "writeDisposition": write_disposition,
                "timePartitioning": time_partitioning_ref,
            }
        }

    def extract_configuration(
        self,
        source_table_uri: str,
        destination_uris: list[str] | str,
        field_delimiter: str | None = ",",
        destination_format: str = "CSV",
        print_header: bool | None = True,
        compression: str | None = None,
    ):
        """Only CSV takes ``field_delimiter`` and ``print_header``.

        ``None`` leaves an option out.

        https://cloud.google.com/bigquery/docs/reference/rest/v2/Job#jobconfigurationextract
        {
        "destinationUri": string,
        "destinationUris": [
            string
        ],
        "printHeader": boolean,
        "fieldDelimiter": string,
        "destinationFormat": string,
        "compression": string,
        "useAvroLogicalTypes": boolean,

        // Union field source can be only one of the following:
        "sourceTable": {
            object (TableReference)
        },
        "sourceModel": {
            object (ModelReference)
        }
        // End of list of possible types for union field source.
        }
        """
        if destination_format not in (
            "CSV",
            "NEWLINE_DELIMITED_JSON",
            "PARQUET",
            "AVRO",
        ):
            raise ValueError(f"Invalid destination_format: {destination_format}")
        source_table_ref = TableReference(source_table_uri).to_dict()
        if isinstance(destination_uris, str):
            destination_uris = [destination_uris]
        extract = {
            "sourceTable": source_table_ref,
            "destinationUris": destination_uris,
            "printHeader": print_header,
            "fieldDelimiter": field_delimiter,
            "destinationFormat": destination_format,
            "compression": compression,
        }
        if destination_format != "CSV":
            extract.pop("printHeader")
            extract.pop("fieldDelimiter")
        return {"extract": {k: v for k, v in extract.items() if v is not None}}

    def load_configuration(
        self,
        destination_table: str,
        source_uris: list[str] | str,
        source_format: str,
        write_disposition: str | None = None,
        create_disposition: str | None = None,
        schema: dict | None = None,
        schema_update_options: list[str] | None = None,
        time_partitioning: dict | None = None,
        hive_partitioning_options: Union[dict, "HivePartitioningOptions", None] = None,
    ):
        """https://cloud.google.com/bigquery/docs/reference/rest/v2/Job#JobConfigurationLoad."""
        destination_table_ref = TableReference(table_uri=destination_table).to_dict()
        if isinstance(source_uris, str):
            source_uris = [source_uris]
        # The REST representation, or a google-cloud-bigquery
        # HivePartitioningOptions.
        hive_partitioning_options_ref = (
            hive_partitioning_options.to_api_repr()
            if hasattr(hive_partitioning_options, "to_api_repr")
            else hive_partitioning_options or None
        )
        return {
            "load": {
                "destinationTable": destination_table_ref,
                "sourceUris": source_uris,
                "sourceFormat": source_format,
                "createDisposition": create_disposition,
                "writeDisposition": write_disposition,
                "schema": schema,
                "schemaUpdateOptions": schema_update_options,
                "timePartitioning": time_partitioning,
                "hivePartitioningOptions": hive_partitioning_options_ref,
            }
        }
