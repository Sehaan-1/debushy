"""Pipeline YAML files of Debussy 1.x and the 2.0 pre-releases, in the 2.0 form.

The file is edited as text, line by line, so comments, order and quoting stay as they
were; only the keys and values below change.
"""

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from debussy.cli.migrate.templates import (
    removed_names,
    rewrite_jinja,
    rewrite_variables,
)
from debussy.core.config.pipeline import NEUTRAL_KEYS

TOP_KEY = re.compile(r"^([A-Za-z_][\w-]*):(.*)$")
KEY = re.compile(r"^(\s*)([A-Za-z_][\w-]*):(.*)$")
#: Old composition types and their 2.0 names.
RENAMED_TYPES = {
    "reverse_etl_bigquery_to_mysql": "reverse_etl_warehouse_to_rdbms",
    "reverse_etl_bigquery_to_rdbms": "reverse_etl_warehouse_to_rdbms",
    "reverse_etl_bigquery_to_storage": "reverse_etl_warehouse_to_storage",
}
#: Keys of ``dag_parameters`` renamed inside ``pipeline``.
RENAMED_DAG_KEYS = {"dag_id": "id", "schedule_interval": "schedule"}
#: Keys of the old Dataproc settings that are not cluster options.
DATAPROC_NOT_OPTIONS = ("type", "pip_packages", "spark_jars_packages", "pyspark_script")
#: Spark job files of 1.x that ship in the package now.
OLD_JOB_FILE = re.compile(r"jdbc_to_gcs[\w-]*\.py$")
#: ``${<PREFIX>_WINDOW_START}`` / ``_END`` variables (set by os_env_prefix).
WINDOW_VARIABLE = re.compile(r"\$\{([A-Z0-9_]+)_WINDOW_(?:START|END)\}")
#: The old movements keys of each pipeline type, now ``movements``.
OLD_MOVEMENTS_KEYS = (
    "ingestion_parameters",
    "transformation_parameters",
    "extraction_movements",
)
#: The old engine keys, now ``engine``.
OLD_ENGINE_KEYS = ("extraction_engine", "load_engine")
#: The old source keys and their names inside ``source``.
OLD_SOURCE_KEYS = {
    "source_type": "type",
    "source_name": "name",
    "source_connection": "connection",
}
#: Destination types of reverse ETL to storage (the rest are databases).
STORAGE_DESTINATIONS = ("gcs", "s3", "azure", "sftp", "storage", "local")


@dataclass
class Migrated:
    """A file's new text, what changed and what is left to do by hand."""

    path: Path
    old: str
    new: str
    changes: list[str] = field(default_factory=list)
    manual: list[str] = field(default_factory=list)
    delete: bool = False

    @property
    def changed(self) -> bool:
        return self.delete or self.new != self.old


def is_pipeline(text: str) -> bool:
    keys = {m.group(1) for m in map(TOP_KEY.match, text.splitlines()) if m}
    return bool(keys & {"composition_type", "dag_parameters"}) or (
        "pipeline" in keys and bool(keys & {"name", "description"})
    )


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _is_content(line: str) -> bool:
    stripped = line.strip()
    return bool(stripped) and not stripped.startswith("#")


def _top_keys(lines: list[str]) -> dict[str, int]:
    keys = {}
    for index, line in enumerate(lines):
        match = TOP_KEY.match(line)
        if match and match.group(1) not in keys:
            keys[match.group(1)] = index
    return keys


def _block_end(lines: list[str], start: int) -> int:
    """The end (exclusive) of the block of the top-level key at ``start``.

    It leaves out the blank and comment lines before the next key.
    """
    end = start + 1
    while end < len(lines) and not TOP_KEY.match(lines[end]):
        end += 1
    while end > start + 1 and not _is_content(lines[end - 1]):
        end -= 1
    return end


def _entries(lines: list[str], start: int, end: int) -> tuple[int, list]:
    """The child entries of a block: ``(indent, [(key, first, last)])``."""
    content = [i for i in range(start, end) if _is_content(lines[i])]
    if not content:
        return 0, []
    indent = _indent(lines[content[0]])
    heads = []
    for index in content:
        match = KEY.match(lines[index])
        if match and len(match.group(1)) == indent:
            heads.append((match.group(2), index))
    entries = []
    for number, (key, first) in enumerate(heads):
        last = heads[number + 1][1] if number + 1 < len(heads) else end
        entries.append((key, first, last))
    return indent, entries


def _rename_key(line: str, new: str) -> str:
    match = KEY.match(line)
    return f"{match.group(1)}{new}:{match.group(3)}"


def migrate_pipeline_section(lines: list[str], migrated: Migrated) -> list[str]:
    """Convert ``dag_parameters`` into ``pipeline``.

    ``dag_id`` -> ``id``, ``schedule_interval`` -> ``schedule``, ``default_args.retries`` up to ``retries``, and the keys that are not neutral under ``airflow``.
    """
    keys = _top_keys(lines)
    if "dag_parameters" not in keys:
        return lines
    start = keys["dag_parameters"]
    header = TOP_KEY.match(lines[start])
    if _is_content(header.group(2)):
        migrated.manual.append(
            "dag_parameters is written inline: rewrite it as a pipeline block"
        )
        return lines
    end = _block_end(lines, start)
    indent, entries = _entries(lines, start + 1, end)
    unit = " " * indent
    kept, airflow, renamed = [], [], []
    lifted = []
    for key, first, last in entries:
        body = lines[first:last]
        if key in RENAMED_DAG_KEYS:
            body[0] = _rename_key(body[0], RENAMED_DAG_KEYS[key])
            renamed.append(f"{key} -> {RENAMED_DAG_KEYS[key]}")
            key = RENAMED_DAG_KEYS[key]
        if key == "default_args":
            body, retries = _lift_retries(body, indent)
            if retries is not None:
                lifted.append(f"{unit}retries: {retries}")
            inline = _is_content(KEY.match(body[0]).group(3))
            if not inline and not any(_is_content(line) for line in body[1:]):
                continue
        if key in NEUTRAL_KEYS:
            kept.extend(body)
        else:
            airflow.append((key, body))
    new_block = [f"pipeline:{header.group(2)}"] + kept + lifted
    if airflow:
        new_block.append(f"{unit}airflow:")
        for _, body in airflow:
            new_block.extend(unit + line if line.strip() else line for line in body)
    details = renamed + (["default_args.retries -> retries"] if lifted else [])
    if airflow:
        details.append(f"{', '.join(key for key, _ in airflow)} -> pipeline.airflow")
    migrated.changes.append(
        "dag_parameters -> pipeline" + (f" ({'; '.join(details)})" if details else "")
    )
    return lines[:start] + new_block + lines[end:]


def _lift_retries(body: list[str], indent: int):
    """Takes a scalar ``retries`` out of a ``default_args`` block."""
    for number, line in enumerate(body[1:], start=1):
        match = KEY.match(line)
        if (
            match
            and match.group(2) == "retries"
            and len(match.group(1)) > indent
            and re.fullmatch(r"\s*\d+\s*(#.*)?", match.group(3))
        ):
            value = match.group(3).split("#")[0].strip()
            return body[:number] + body[number + 1 :], value
    return body, None


def _dataproc(lines: list[str], migrated: Migrated) -> list[str]:
    """Convert the Dataproc config keys into ``engine`` with ``type: spark``.

    The keys are ``dataproc_config`` and ``dataproc_serverless_config``.
    """
    keys = _top_keys(lines)
    found = [k for k in ("dataproc_config", "dataproc_serverless_config") if k in keys]
    if not found or "spark_config" in keys or "engine" in keys:
        return lines
    if len(found) > 1:
        migrated.manual.append(
            "both dataproc_config and dataproc_serverless_config: keep one"
        )
        return lines
    key = found[0]
    start, end = keys[key], _block_end(lines, keys[key])
    old = yaml.safe_load("\n".join(lines[start:end]))[key] or {}
    spark: dict = {}
    serverless = key == "dataproc_serverless_config" or old.get("type") == "serverless"
    if serverless:
        spark["runner"] = "dataproc_serverless"
    options = {k: v for k, v in old.items() if k not in DATAPROC_NOT_OPTIONS}
    if options:
        spark["options"] = options
    packages = old.get("spark_jars_packages") or []
    if isinstance(packages, str):
        packages = [p.strip() for p in packages.split(",") if p.strip()]
    jars = [p for p in packages if "://" in str(p) or str(p).endswith(".jar")]
    coordinates = [p for p in packages if p not in jars]
    if coordinates:
        spark["packages"] = coordinates
    if jars:
        spark["jar_file_uris"] = jars
    script = old.get("pyspark_script")
    if script and not OLD_JOB_FILE.search(str(script)):
        spark["main_file_uri"] = script
        migrated.manual.append(
            f"pyspark_script {script} became engine.main_file_uri: the job "
            "receives the 2.0 arguments (see debussy/engine/spark/rdbms_to_storage.py)"
        )
    dropped = [k for k in ("pip_packages", "pyspark_script") if k in old]
    dropped = [
        k for k in dropped if not (k == "pyspark_script" and "main_file_uri" in spark)
    ]
    if spark:
        block = ["engine:", "  type: spark"]
        dumped = yaml.safe_dump(spark, sort_keys=False, default_flow_style=False)
        block.extend("  " + line for line in dumped.splitlines())
    else:
        block = ["engine: spark"]
    note = f"{key} -> engine (type: spark)"
    if dropped:
        note += f" ({', '.join(dropped)} dropped: the job ships in the package)"
    migrated.changes.append(note)
    if any(_is_content(line) and "#" in line for line in lines[start:end]):
        migrated.manual.append(f"the comments inside {key} were not kept")
    lines = lines[:start] + block + lines[end:]
    if "extraction_engine" in keys:
        index = keys["extraction_engine"]
        del lines[index if index < start else index + len(block) - (end - start)]
    return lines


def _unit(lines: list[str], start: int) -> tuple[int, int]:
    """The lines of the top-level key at ``start``, with the comment lines above it.

    The result is ``(first, end)``.
    """
    first = start
    # Comments above the first key are the file's header: they stay.
    top = min(_top_keys(lines).values())
    while first > top and lines[first - 1].lstrip().startswith("#"):
        first -= 1
    return first, _block_end(lines, start)


def _child_indent(lines: list[str], start: int, end: int) -> int:
    content = [i for i in range(start + 1, end) if _is_content(lines[i])]
    return _indent(lines[content[0]]) if content else 2


def _value(line: str) -> str:
    return TOP_KEY.match(line).group(2)


def _movements_key(lines: list[str], migrated: Migrated) -> list[str]:
    keys = _top_keys(lines)
    if "movements" in keys:
        return lines
    for key in OLD_MOVEMENTS_KEYS:
        if key in keys:
            lines[keys[key]] = _rename_key(lines[keys[key]], "movements")
            migrated.changes.append(f"{key} -> movements")
    return lines


def _engine_key(lines: list[str], migrated: Migrated) -> list[str]:
    """``extraction_engine``/``load_engine`` + ``spark_config`` -> ``engine``."""
    keys = _top_keys(lines)
    old = [key for key in OLD_ENGINE_KEYS if key in keys]
    if "engine" in keys or (not old and "spark_config" not in keys):
        return lines
    engine = None
    if old:
        engine = _value(lines[keys[old[0]]]).split("#")[0].strip() or None
    if "spark_config" not in keys:
        lines[keys[old[0]]] = _rename_key(lines[keys[old[0]]], "engine")
        migrated.changes.append(f"{old[0]} -> engine")
        return lines
    if engine not in (None, "spark"):
        migrated.manual.append(
            f"{old[0]}: {engine} with a spark_config: keep one, as engine"
        )
        return lines
    start = keys["spark_config"]
    end = _block_end(lines, start)
    value = _value(lines[start])
    inline = value.split("#")[0].strip()
    if inline in ("{}", "null", "~"):
        block = [f"engine: spark{value[value.index(inline) + len(inline) :]}"]
    elif inline.startswith("{"):
        block = [f"engine: {{type: spark, {value.strip()[1:].lstrip()}"]
    elif inline:
        migrated.manual.append("spark_config is not a mapping: rewrite it as engine")
        return lines
    else:
        unit = " " * _child_indent(lines, start, end)
        block = [f"engine:{value}", f"{unit}type: spark"] + lines[start + 1 : end]
    lines = lines[:start] + block + lines[end:]
    if old:
        index = keys[old[0]]
        del lines[index if index < start else index + len(block) - (end - start)]
    migrated.changes.append(
        (f"{old[0]} + " if old else "") + "spark_config -> engine (type: spark)"
    )
    return lines


def _source_key(lines: list[str], migrated: Migrated) -> list[str]:
    """``source_type``, ``source_name``, ``source_connection`` -> ``source``."""
    keys = _top_keys(lines)
    present = [key for key in OLD_SOURCE_KEYS if key in keys]
    if "source" in keys or not present:
        return lines
    units = {key: _unit(lines, keys[key]) for key in present}
    block = ["source:"]
    for key in present:
        first, end = units[key]
        for index in range(first, end):
            line = lines[index]
            if index == keys[key]:
                line = _rename_key(line, OLD_SOURCE_KEYS[key])
            block.append("  " + line if line.strip() else line)
    at = min(first for first, _ in units.values())
    removed = {i for first, end in units.values() for i in range(first, end)}
    kept = [line for index, line in enumerate(lines) if index not in removed]
    at -= sum(1 for index in removed if index < at)
    migrated.changes.append(f"{', '.join(present)} -> source")
    return kept[:at] + block + kept[at:]


def _description_key(lines: list[str], migrated: Migrated) -> list[str]:
    """Move the top-level ``description`` into ``pipeline`` when that has none.

    Else it is dropped.
    """
    keys = _top_keys(lines)
    if "description" not in keys:
        return lines
    first, end = _unit(lines, keys["description"])
    moved = lines[first:end]
    lines = lines[:first] + lines[end:]
    keys = _top_keys(lines)
    if "pipeline" not in keys or _is_content(_value(lines[keys["pipeline"]])):
        migrated.manual.append(
            "the top-level description goes: move it into pipeline.description"
        )
        return lines[:first] + moved + lines[first:]
    start = keys["pipeline"]
    end = _block_end(lines, start)
    indent, entries = _entries(lines, start + 1, end)
    if any(key == "description" for key, _, _ in entries):
        migrated.changes.append(
            "top-level description dropped (pipeline.description is the one shown)"
        )
        return lines
    unit = " " * (indent or 2)
    after = next((last for key, _, last in entries if key == "id"), start + 1)
    moved = [unit + line if line.strip() else line for line in moved]
    migrated.changes.append("description -> pipeline.description")
    return lines[:after] + moved + lines[after:]


def guess_composition_type(text: str) -> str | None:
    """The composition type of a 1.x pipeline without a DAG file.

    It is guessed from the pipeline's keys.
    """
    try:
        values = yaml.safe_load(text) or {}
    except yaml.YAMLError:
        return None
    if not isinstance(values, dict):
        return None
    if "transformation_parameters" in values:
        return "dbt_transformation"
    if "ingestion_parameters" in values:
        if str(values.get("source_type", "")).lower() == "bigquery":
            return "bigquery_ingestion"
        return "rdbms_ingestion"
    movements = values.get("extraction_movements") or []
    if movements:
        types = {str(m.get("destination_type", "")).lower() for m in movements}
        if types and types <= set(STORAGE_DESTINATIONS):
            return "reverse_etl_warehouse_to_storage"
        return "reverse_etl_warehouse_to_rdbms"
    return None


def _composition_type(
    lines: list[str], migrated: Migrated, setup: dict | None, text: str
) -> list[str]:
    keys = _top_keys(lines)
    if "composition_type" in keys:
        index = keys["composition_type"]
        value = TOP_KEY.match(lines[index]).group(2).split("#")[0].strip()
        if value in RENAMED_TYPES:
            lines[index] = lines[index].replace(value, RENAMED_TYPES[value], 1)
            migrated.changes.append(
                f"composition_type {value} -> {RENAMED_TYPES[value]}"
            )
        return lines
    inserted = []
    composition_type = (setup or {}).get("composition_type")
    if composition_type:
        source = f"from {setup['source']}"
    else:
        composition_type = guess_composition_type(text)
        source = "guessed from the keys: check it"
        if composition_type is None:
            migrated.manual.append(
                "no composition_type: add it (no DAG file loads this YAML, and "
                "its keys do not tell)"
            )
            return lines
    composition_type = RENAMED_TYPES.get(composition_type, composition_type)
    inserted.append(f"composition_type: {composition_type}")
    migrated.changes.append(f"composition_type: {composition_type} ({source})")
    prefix = (setup or {}).get("os_env_prefix")
    if prefix and "os_env_prefix" not in keys:
        inserted.append(f"os_env_prefix: {prefix}")
        migrated.changes.append(f"os_env_prefix: {prefix} (from {setup['source']})")
    elif "os_env_prefix" not in keys:
        prefixes = sorted(set(WINDOW_VARIABLE.findall(text)))
        if len(prefixes) == 1:
            inserted.append(f"os_env_prefix: {prefixes[0]}")
            migrated.changes.append(
                f"os_env_prefix: {prefixes[0]} (from its ${{{prefixes[0]}_WINDOW_*}} variables)"
            )
    first = next((i for i, line in enumerate(lines) if _is_content(line)), 0)
    return lines[:first] + inserted + lines[first:]


def _old_type(text: str) -> str | None:
    match = re.search(r"^composition_type:\s*(\S+)", text, re.MULTILINE)
    return match.group(1) if match else None


def _dbt_run_parameters(lines: list[str], migrated: Migrated) -> None:
    """Rewrite the keys of ``dbt_run_parameters`` for the flags of ``dbt run``.

    ``models`` is now ``select``. ``data`` and ``schema`` are left as they are
    with a note: they were ``dbt test`` flags that dbt 1.0 removed, so a
    pipeline that sets them fails when it loads until they are deleted.
    """
    parent = None  # indent of the dbt_run_parameters key
    child = None  # indent of its first key
    for index, line in enumerate(lines):
        match = KEY.match(line)
        if match is None:
            continue
        indent = len(match.group(1))
        key, rest = match.group(2), match.group(3)
        if key == "dbt_run_parameters":
            parent, child = (indent, None) if not rest.strip() else (None, None)
            continue
        if parent is None:
            continue
        if indent <= parent:
            parent = child = None
            continue
        if child is None:
            child = indent
        if indent != child:  # deeper, inside a nested mapping such as vars
            continue
        if key == "models":
            lines[index] = _rename_key(line, "select")
            migrated.changes.append("dbt_run_parameters.models -> select")
        elif key in ("data", "schema"):
            note = (
                f"dbt_run_parameters.{key}: delete it: `dbt run` has no --{key} "
                "flag (a dbt test flag that dbt 1.0 removed)"
            )
            if note not in migrated.manual:
                migrated.manual.append(note)


def migrate_pipeline(
    path: Path, text: str, setup: dict | None, dags_folder: Path | None
) -> Migrated:
    migrated = Migrated(path, text, text)
    old_type = _old_type(text) or (setup or {}).get("composition_type")
    lines = text.splitlines()
    lines = _composition_type(lines, migrated, setup, text)
    lines = migrate_pipeline_section(lines, migrated)
    keys = _top_keys(lines)
    if "secret_manager_uri" in keys and "source_connection" not in keys:
        index = keys["secret_manager_uri"]
        lines[index] = _rename_key(lines[index], "source_connection")
        migrated.changes.append("secret_manager_uri -> source_connection")
    for index, line in enumerate(lines):
        if re.match(r"^extraction_engine:\s*dataproc\s*(#.*)?$", line):
            lines[index] = line.replace("dataproc", "spark", 1)
            migrated.changes.append("extraction_engine: dataproc -> spark")
    lines = _dataproc(lines, migrated)
    lines = _movements_key(lines, migrated)
    lines = _engine_key(lines, migrated)
    lines = _source_key(lines, migrated)
    lines = _description_key(lines, migrated)
    for index, line in enumerate(lines):
        match = KEY.match(line)
        if match and match.group(2) == "gcs_partition_schema":
            lines[index] = _rename_key(line, "storage_partition_schema")
            migrated.changes.append("gcs_partition_schema -> storage_partition_schema")
    _dbt_run_parameters(lines, migrated)
    if old_type in ("reverse_etl_bigquery_to_mysql", "reverse_etl_bigquery_to_rdbms"):
        for index, line in enumerate(lines):
            match = re.match(
                r"^(\s+(?:- )?destination_type:\s*)rdbms(\s*(#.*)?)$", line
            )
            if match:
                lines[index] = f"{match.group(1)}mysql{match.group(2)}"
                migrated.changes.append(
                    "destination_type: rdbms -> mysql (the database it wrote to in 1.x)"
                )
    new = "\n".join(lines) + ("\n" if text.endswith("\n") else "")
    new, changes = rewrite_jinja(new)
    migrated.changes.extend(changes)
    new, changes = rewrite_variables(new, path, dags_folder)
    migrated.changes.extend(changes)
    migrated.changes = list(dict.fromkeys(migrated.changes))
    for name in removed_names(new):
        migrated.manual.append(
            f"{name} has no Airflow 3 equivalent: use data_interval_start, "
            "data_interval_end or logical_date (docs/migration.md, section 5)"
        )
    if re.search(r"destination_partition:.*logical_date", new):
        migrated.manual.append(
            "destination_partition uses logical_date: data_interval_start names "
            "the window's partition in manual runs too (docs/migration.md, section 5)"
        )
    if "framework:debussy_concert" in new:
        migrated.manual.append(
            "the tag framework:debussy_concert may become framework:debussy"
        )
    migrated.new = new
    return migrated
