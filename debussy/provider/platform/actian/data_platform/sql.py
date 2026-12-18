"""SQL helpers of the Actian warehouse.

They are the connection, names, column types, catalog lookups and the time partitions
Actian has no place for.

A table ``<catalog>.<schema>.<table>`` is a table of the connection's database:
the catalog is the database, which the connection already names. Actian folds
names to lower case, so names are compared in lower case.

An Actian schema belongs to a user: a user has one schema per database, named
as the user, and creates it with the user's first table. The layers' datasets
(``debussy_raw``...) therefore cannot be schemas of their own. ``locate`` keeps them in the connection user's schema, as a prefix of the table
name, without the ``debussy_`` the examples give every dataset (the schema is the
user's, and says it): ``debussy_raw.film_actor`` is ``"<user>"."raw__film_actor"``.
"""

import datetime as dt
import logging
import os
import re

from debussy.core.contracts.actions import warehouse as actions
from debussy.provider.connections import resolve_connection
from debussy.provider.platform.actian.connection import connect

log = logging.getLogger(__name__)

#: The environment's warehouse connection, when an action passes none
#: (``debussy.core.config.environment``).
CONNECTION_VARIABLE = "DEBUSSY__WAREHOUSE_CONNECTION_ID"
#: The environment's catalog: the database when the connection names none.
CATALOG_VARIABLE = "DEBUSSY__CATALOG"
#: The length of ``STRING`` columns: Actian's VARCHAR needs one.
STRING_LENGTH = 4000
#: The table, in each schema, that keeps the time partitioning of its tables.
PARTITIONING_TABLE = "debussy_partitioning"
#: Between a dataset and a table name, in the name of a table of the user's schema.
DATASET_SEPARATOR = "__"
#: What the layers' datasets start with, by default (``debussy_raw``...): dropped
#: from a table's name, since the user's schema is already Debussy's.
DATASET_PREFIX = "debussy_"

_TYPES = {
    "STRING": f"VARCHAR({STRING_LENGTH})",
    "BYTES": "VARBYTE(4000)",
    "INTEGER": "BIGINT",
    "INT64": "BIGINT",
    "FLOAT": "FLOAT8",
    "FLOAT64": "FLOAT8",
    "NUMERIC": "DECIMAL(38, 9)",
    "BIGNUMERIC": "FLOAT8",
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    "TIMESTAMP": "TIMESTAMP WITH TIME ZONE",
    "DATETIME": "TIMESTAMP",
    "DATE": "ANSIDATE",
    "TIME": "TIME",
    "JSON": f"VARCHAR({STRING_LENGTH})",
    "GEOGRAPHY": f"VARCHAR({STRING_LENGTH})",
}

_PARTITION_FORMATS = {
    "YEAR": ("%Y", 4),
    "MONTH": ("%Y%m", 6),
    "DAY": ("%Y%m%d", 8),
    "HOUR": ("%Y%m%d%H", 10),
}


def settings(connection_id: str | None) -> dict:
    """The warehouse connection: ``connection_id``, else the environment's.

    A connection id is ``DEBUSSY__CONNECTION__<ID>``, or, in an Airflow task, the
    Airflow connection (fields and extra).
    """
    connection_id = connection_id or os.environ.get(CONNECTION_VARIABLE)
    if not connection_id:
        raise ValueError(
            "The Actian warehouse needs a connection: set the actian provider's "
            "connection_id in the environment"
        )
    try:
        return resolve_connection(connection_id)
    except ValueError:
        from debussy.provider.platform.actian import airflow

        values = airflow.connection_settings(connection_id)
        if values is None:
            raise
        return values


def open_connection(connection_id: str | None):
    """A DB-API connection to the warehouse's database."""
    values = settings(connection_id)
    return connect(values, values.get("database") or os.environ.get(CATALOG_VARIABLE))


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def split(table: str) -> tuple[str, str]:
    """The schema and table of ``<catalog>.<schema>.<table>``.

    It also takes ``<schema>.<table>``.
    """
    parts = table.split(".")
    if len(parts) == 2:
        return parts[0], parts[1]
    _, schema, name = actions.split_table(table)
    return schema, name


def owner(connection_id: str | None) -> str | None:
    """The schema of the connection's user, where every table lives.

    It is ``None`` when the connection names no user (a missing connection is
    reported when it opens), and then ``locate`` leaves the names as they are.
    """
    try:
        user = settings(connection_id).get("user")
    except ValueError:
        return None
    return str(user).lower() if user else None


def locate(schema: str, table: str, owner: str | None) -> tuple[str, str]:
    """The schema and table, in Actian, of a dataset's table.

    The user's schema holds every table, and the dataset prefixes the name, less
    its ``debussy_`` (``debussy_raw``, ``film_actor`` -> ``<user>``,
    ``raw__film_actor``). A dataset named as the user needs no prefix.
    """
    if not owner or schema.lower() == owner:
        return schema, table
    dataset = schema
    if schema.lower().startswith(DATASET_PREFIX) and len(schema) > len(DATASET_PREFIX):
        dataset = schema[len(DATASET_PREFIX) :]
    return owner, f"{dataset}{DATASET_SEPARATOR}{table}"


def resolve(table: str, connection_id: str | None) -> tuple[str, str]:
    """``locate`` of ``<catalog>.<schema>.<table>`` (or ``<schema>.<table>``)."""
    return locate(*split(table), owner(connection_id))


#: A table named after a keyword that takes one: ``FROM debussy_raw.film_actor``,
#: ``JOIN my-db.debussy_raw.film_actor``... Only unquoted names, with a schema (and
#: maybe a catalog), and not a function (``FROM s.f(...)``). A name in quotes is
#: left as written, so SQL can still name a table of another user's schema.
_TABLE_REFERENCE = re.compile(
    r"\b(?P<keyword>FROM|JOIN|INTO|UPDATE|TABLE|USING)(?P<space>\s+)"
    r"(?P<name>(?:[A-Za-z_][\w$-]*\.)?[A-Za-z_][\w$]*\.[A-Za-z_][\w$]*)"
    r"(?![\w$.\"])(?!\s*\()",
    re.IGNORECASE,
)


#: Functions whose arguments hold a ``FROM`` that is not a table's:
#: ``EXTRACT(YEAR FROM t.created)``, ``TRIM(BOTH ' ' FROM t.name)``.
_FROM_FUNCTIONS = {"EXTRACT", "TRIM", "SUBSTRING", "SUBSTR", "OVERLAY"}


def _is_column_after_from(sql: str, match: re.Match) -> bool:
    """Whether ``FROM <name>`` in ``match`` is followed by a column, not a table.

    That is the case in ``IS DISTINCT FROM t.col`` and inside the parentheses of
    ``EXTRACT``, ``TRIM``, ``SUBSTRING``, ``SUBSTR`` and ``OVERLAY``. ``sql`` is
    the masked text (``_mask``), so parentheses in strings and comments do not
    count.
    """
    if match["keyword"].upper() != "FROM":
        return False
    before = sql[: match.start()]
    if re.search(r"\bDISTINCT\s*$", before, re.IGNORECASE):
        return True
    depth = 0
    for position in range(len(before) - 1, -1, -1):
        if before[position] == ")":
            depth += 1
        elif before[position] == "(":
            if depth == 0:
                function = re.search(r"(\w+)\s*$", before[:position])
                return bool(function) and function[1].upper() in _FROM_FUNCTIONS
            depth -= 1
    return False


#: A string literal (``'it''s'``), a quoted identifier, or a comment.
_NOT_CODE = re.compile(
    r"'(?:[^']|'')*'?|\"(?:[^\"]|\"\")*\"?|--[^\n]*|/\*.*?(?:\*/|$)", re.S
)


def _mask(sql: str) -> str:
    """``sql`` with its strings, quoted identifiers and comments blanked out.

    Positions are kept, so a match maps back to ``sql``. What they hold is never
    rewritten nor read as SQL (a ``(`` or a ``FROM a.b`` in a string).
    """
    return _NOT_CODE.sub(
        lambda m: m[0][0] + " " * (len(m[0]) - 2) + m[0][-1] if len(m[0]) >= 2 else " ",
        sql,
    )


def rewrite(sql: str, owner: str | None) -> str:
    """``sql`` with its tables named as Actian has them (``locate``).

    SQL written for the layers' datasets (``FROM debussy_raw.film_actor``, or
    ``${DEBUSSY__RAW_DATASET}.film_actor``, or ``{reverse_etl_table_uri}``)
    then runs unchanged: the table after ``FROM``, ``JOIN``, ``INTO``,
    ``UPDATE``, ``TABLE`` or ``USING`` becomes ``"<user>"."raw__film_actor"``.
    A name in the user's own schema, a quoted name and one without a schema
    are kept. Without an owner, nothing changes.
    """
    if not owner:
        return sql
    masked = _mask(sql)
    parts, end = [], 0
    for match in _TABLE_REFERENCE.finditer(masked):
        *_, schema, table = match["name"].split(".")
        if schema.lower() == owner or _is_column_after_from(masked, match):
            continue
        parts += [
            sql[end : match.start("name")],
            table_name(*locate(schema, table, owner)),
        ]
        end = match.end("name")
    return "".join([*parts, sql[end:]])


def table_name(schema: str, table: str) -> str:
    return f"{quote(schema)}.{quote(table)}"


def column_type(field: dict) -> str:
    """The Actian type of a column (``debussy.core.contracts.actions.warehouse``)."""
    kind = (field.get("type") or "STRING").upper()
    if kind in ("RECORD", "STRUCT") or (field.get("mode") or "").upper() == "REPEATED":
        raise ValueError(
            f"Column {field.get('name')}: the Actian warehouse has no nested or "
            "repeated columns"
        )
    try:
        return _TYPES[kind]
    except KeyError:
        raise ValueError(f"Unsupported column type {kind}") from None


def definition(columns: list[dict]) -> str:
    return ", ".join(f"{quote(c['name'])} {column_type(c)}" for c in columns)


def fetch(cursor, sql: str, parameters=()) -> list[tuple]:
    cursor.execute(sql, parameters) if parameters else cursor.execute(sql)
    return [tuple(row) for row in cursor.fetchall()]


def table_columns(cursor, schema: str, table: str) -> list[tuple[str, str]]:
    """The (name, type) of a table's columns, in order.

    It is empty when the table does not exist.
    """
    rows = fetch(
        cursor,
        "SELECT column_name, column_datatype FROM iicolumns "
        "WHERE lower(table_owner) = lower(?) AND lower(table_name) = lower(?) "
        "ORDER BY column_sequence",
        (schema, table),
    )
    return [(str(name).strip(), str(kind).strip()) for name, kind in rows]


def schema_exists(cursor, schema: str) -> bool:
    return bool(
        fetch(
            cursor,
            "SELECT 1 FROM iischema WHERE lower(schema_name) = lower(?)",
            (schema,),
        )
    )


def ensure_schema(cursor, schema: str) -> None:
    """Make the connection user's schema exist, by creating its first table.

    Actian creates the user's schema with the user's first object, and refuses
    ``CREATE SCHEMA`` after that. Over JDBC ``CREATE SCHEMA`` is refused as a
    syntax error even where the SQL editor takes it, so the first table is the
    way: the one that keeps the time partitioning, which a table needs anyway.
    """
    if not schema_exists(cursor, schema):
        ensure_partitioning_table(cursor, schema)


def ensure_partitioning_table(cursor, schema: str) -> None:
    """Create ``PARTITIONING_TABLE`` in ``schema`` if it is missing."""
    if table_columns(cursor, schema, PARTITIONING_TABLE):
        return
    cursor.execute(
        f"CREATE TABLE {table_name(schema, PARTITIONING_TABLE)} "
        "(table_name VARCHAR(256) NOT NULL, "
        "partition_type VARCHAR(8) NOT NULL, partition_field VARCHAR(256) NOT NULL)"
    )


def save_partitioning(cursor, schema: str, table: str, partitioning) -> None:
    """Keep the table's time partitioning in ``PARTITIONING_TABLE``.

    Actian partitions by hash, so a partition of a load is a time range.
    """
    if not partitioning or not partitioning.get("field"):
        return
    kind = (partitioning.get("type") or "DAY").upper()
    if kind not in actions.PARTITION_TYPES:
        raise ValueError(f"Unsupported partitioning type {kind}")
    metadata = table_name(schema, PARTITIONING_TABLE)
    ensure_partitioning_table(cursor, schema)
    cursor.execute(f"DELETE FROM {metadata} WHERE table_name = ?", (table,))
    cursor.execute(
        f"INSERT INTO {metadata} VALUES (?, ?, ?)", (table, kind, partitioning["field"])
    )


def partition_range(partition: str, kind: str) -> tuple[dt.datetime, dt.datetime]:
    """The time range of a partition, such as ``20060215`` for ``DAY``."""
    pattern, length = _PARTITION_FORMATS[kind]
    if not re.fullmatch(rf"\d{{{length}}}", partition):
        raise ValueError(f"Invalid {kind} partition {partition!r}")
    start = dt.datetime.strptime(partition, pattern)
    if kind == "HOUR":
        end = start + dt.timedelta(hours=1)
    elif kind == "DAY":
        end = start + dt.timedelta(days=1)
    elif kind == "MONTH":
        end = (start + dt.timedelta(days=32)).replace(day=1)
    else:
        end = start.replace(year=start.year + 1)
    return start, end


def partition_filter(cursor, schema: str, table: str, partition: str | None):
    """The WHERE clause and parameters of one partition, or ``("", ())``."""
    if not partition:
        return "", ()
    rows = []
    if table_columns(cursor, schema, PARTITIONING_TABLE):
        rows = fetch(
            cursor,
            "SELECT partition_type, partition_field FROM "
            f"{table_name(schema, PARTITIONING_TABLE)} WHERE table_name = ?",
            (table,),
        )
    if not rows:
        raise ValueError(
            f"{schema}.{table}${partition}: the table has no time partitioning"
        )
    kind, field = (str(value).strip() for value in rows[0])
    start, end = partition_range(partition, kind)
    stamp = "%Y-%m-%d %H:%M:%S"
    return (
        f" WHERE {quote(field)} >= TIMESTAMP {literal(start.strftime(stamp))}"
        f" AND {quote(field)} < TIMESTAMP {literal(end.strftime(stamp))}",
        (),
    )


def count(cursor, schema: str, table: str, where: str = "") -> int:
    return int(
        fetch(cursor, f"SELECT count(*) FROM {table_name(schema, table)}{where}")[0][0]
    )


def prepare_write(cursor, schema, table, partition, write_mode) -> None:
    """Apply ``write_mode`` to the table, or to its ``partition``."""
    where, _ = partition_filter(cursor, schema, table, partition)
    if write_mode == "truncate":
        if not where:
            log.info(
                "write_mode truncate without a partition: replacing every row of %s",
                table_name(schema, table),
            )
        cursor.execute(f"DELETE FROM {table_name(schema, table)}{where}")
    elif write_mode == "empty" and count(cursor, schema, table, where):
        raise ValueError(f"{schema}.{table} is not empty")
