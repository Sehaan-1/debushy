"""BigQuery actions: jobs and tables.

Each returns plain data (ids) for later tasks.
"""

import hashlib
import logging
import re

from debussy.core.contracts.tasks.context import RunContext
from debussy.provider.cloud.gcp.credentials import (
    DEFAULT_CONN_ID,
    connection_credentials,
    gcp_settings,
)

log = logging.getLogger(__name__)

#: How long ``insert_job`` waits for a job by default, in seconds.
DEFAULT_JOB_TIMEOUT = 4 * 3600
#: How often a retry may reuse the previous job id before giving up.
MAX_JOB_ID_ATTEMPTS = 10


def bigquery_client(gcp_conn_id=None, project=None, location=None):
    from google.cloud import bigquery

    settings = gcp_settings(gcp_conn_id)
    creds, default_project = connection_credentials(gcp_conn_id)
    return bigquery.Client(
        project=project or default_project,
        credentials=creds,
        location=location or settings.location,
    )


def _without_none(value):
    """``value`` without the ``None`` entries of its dicts."""
    if isinstance(value, dict):
        return {k: _without_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_without_none(item) for item in value]
    return value


def _job_id_part(value: str) -> str:
    """One part of a job id: BigQuery's charset, bounded in length.

    BigQuery job ids take ``[a-zA-Z0-9_-]`` only; a longer part is cut
    with a digest of the whole, so two names cannot collide after the cut.
    """
    safe = re.sub(r"[^A-Za-z0-9_-]+", "_", str(value)) or "_"
    if len(safe) > 250:
        digest = hashlib.sha256(safe.encode()).hexdigest()[:8]
        safe = f"{safe[:241]}_{digest}"
    return safe


def _task_job_id(run_context: RunContext | None) -> str | None:
    """The job id of the task ``run_context`` runs for, or None without one.

    The dag, run and task make it the same id on every retry of the task
    (so a retry finds the job it already started) and a different one for
    every other task. An incomplete identity gets no id: a shared id
    would be worse than BigQuery's random one.
    """
    if run_context is None:
        return None
    parts = (run_context.dag_id, run_context.run_id, run_context.task_id)
    if not all(parts):
        return None
    return "debussy_" + "_".join(_job_id_part(part) for part in parts)


def _create_job(client, configuration: dict, job_id: str | None):
    """``client.create_job`` with a caller's ``job_id`` (it takes none).

    The kinds are dispatched as ``create_job`` does — to the methods that
    do take an id.
    """
    from google.cloud.bigquery import job as bq_jobs
    from google.cloud.bigquery.table import TableReference

    if "load" in configuration:
        load = configuration["load"]
        return client.load_table_from_uri(
            load["sourceUris"],
            TableReference.from_api_repr(load["destinationTable"]),
            job_config=bq_jobs.LoadJobConfig.from_api_repr(configuration),
            job_id=job_id,
        )
    if "copy" in configuration:
        copy = configuration["copy"]
        return client.copy_table(
            [],
            TableReference.from_api_repr(copy["destinationTable"]),
            job_config=bq_jobs.CopyJobConfig.from_api_repr(configuration),
            job_id=job_id,
        )
    if "extract" in configuration:
        extract = configuration["extract"]
        if "sourceTable" not in extract:
            raise TypeError(
                "Invalid job configuration received: an extract needs a sourceTable"
            )
        return client.extract_table(
            TableReference.from_api_repr(extract["sourceTable"]),
            extract["destinationUris"],
            job_config=bq_jobs.ExtractJobConfig.from_api_repr(configuration),
            job_id=job_id,
            source_type="Table",
        )
    if "query" in configuration:
        return client.query(
            configuration["query"]["query"],
            job_config=bq_jobs.QueryJobConfig.from_api_repr(configuration),
            job_id=job_id,
        )
    raise TypeError("Invalid job configuration received.")


def _existing_job(client, job_id: str):
    """The job with this id, or None when BigQuery has none."""
    from google.api_core.exceptions import NotFound

    try:
        return client.get_job(job_id=job_id)
    except NotFound:
        return None


def _begin_job(client, configuration: dict, job_id: str | None):
    """The job to wait for: created, or the one an earlier attempt left.

    A retry of the task must not run the work twice: a job that already
    succeeded is returned as it is, one still running is waited for, and
    one that failed (it wrote nothing) runs again under the next id.
    """
    from google.api_core.exceptions import Conflict

    if job_id is None:
        return _create_job(client, configuration, None)
    steps = 0
    attempt = 1
    while steps < MAX_JOB_ID_ATTEMPTS:
        steps += 1
        candidate = job_id if attempt == 1 else f"{job_id}_{attempt}"
        existing = _existing_job(client, candidate)
        if existing is None:
            try:
                return _create_job(client, configuration, candidate)
            except Conflict:
                # It appeared between the lookup and the insert: look again.
                continue
        if existing.state == "DONE":
            if existing.error_result is None:
                log.info("BigQuery job %s already succeeded", candidate)
                return existing
            log.info(
                "BigQuery job %s of an earlier attempt failed; running it again",
                candidate,
            )
            attempt += 1
            continue
        log.info("BigQuery job %s is already running; waiting for it", candidate)
        return existing
    raise RuntimeError(
        f"BigQuery job {job_id}: {MAX_JOB_ID_ATTEMPTS} attempts already failed "
        "in BigQuery; fix the job, not the retry"
    )


def _wait(job, timeout: float | None) -> None:
    """Wait for ``job``, bounded by ``timeout``; a stuck job is cancelled.

    A cancelled job writes nothing, so the retry of the task starts clean.
    """
    try:
        job.result(timeout=timeout)
    except TimeoutError as error:
        try:
            job.cancel()
        except Exception as cancel_error:  # the timeout is the error to report
            log.warning(
                "could not cancel BigQuery job %s: %s", job.job_id, cancel_error
            )
        raise TimeoutError(
            f"BigQuery job {job.job_id} did not finish within {timeout}s; it was "
            "cancelled. Set the action's timeout higher for a job that takes "
            "longer, or null to wait forever."
        ) from error


def insert_job(
    configuration: dict,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    project_id: str | None = None,
    location: str | None = None,
    job_id: str | None = None,
    timeout: float | None = DEFAULT_JOB_TIMEOUT,
    run_context: RunContext | None = None,
    **_,
) -> str:
    """Run a BigQuery job (query, load, extract or copy) and wait for it.

    Returns the job id. ``configuration`` is the REST job configuration.

    ``job_id`` (else one derived from ``run_context``) makes a retry of
    the task the same job: one that already succeeded is returned, one
    still running is waited for, one that failed runs again under the
    next id — so an append is not loaded twice. With no id BigQuery
    generates one and every retry runs a new job.

    ``timeout`` (seconds, four hours by default) bounds the wait; a job
    that does not finish in time is cancelled and this raises.
    ``timeout=None`` waits forever.
    """
    client = bigquery_client(gcp_conn_id, project_id, location)
    job_id = job_id or _task_job_id(run_context)
    if job_id is None:
        log.info(
            "BigQuery job id: none for this call, BigQuery generates one; "
            "a retry would run a new job"
        )
    job = _begin_job(client, _without_none(configuration), job_id)
    log.info("BigQuery job %s started", job.job_id)
    _wait(job, timeout)
    log.info("BigQuery job %s done", job.job_id)
    return job.job_id


def _table(project_id, dataset_id, table_id, table_resource):
    from google.cloud import bigquery

    resource = _without_none(dict(table_resource or {}))
    resource["tableReference"] = {
        "projectId": project_id,
        "datasetId": dataset_id,
        "tableId": table_id,
    }
    return bigquery.Table.from_api_repr(resource), resource


def create_table(
    dataset_id: str,
    table_id: str,
    project_id: str | None = None,
    table_resource: dict | None = None,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    if_exists: str = "log",
    location: str | None = None,
    **_,
) -> str:
    """Create a table.

    An existing table is kept (``if_exists`` ``log``, ``ignore`` or ``skip``) or is an
    error (``fail``). Returns its id.
    """
    from google.api_core.exceptions import Conflict

    client = bigquery_client(gcp_conn_id, project_id, location)
    table, _ = _table(
        project_id or client.project, dataset_id, table_id, table_resource
    )
    try:
        client.create_table(table)
        log.info("Created table %s", table.full_table_id or table.table_id)
    except Conflict:
        if if_exists == "fail":
            raise
        log.info("Table %s.%s already exists", dataset_id, table_id)
    return f"{table.project}.{dataset_id}.{table_id}"


def update_table(
    dataset_id: str,
    table_id: str,
    table_resource: dict,
    project_id: str | None = None,
    fields: list | None = None,
    gcp_conn_id: str = DEFAULT_CONN_ID,
    location: str | None = None,
    **_,
) -> str:
    """Update the fields of a table that ``table_resource`` sets (or ``fields``).

    Returns its id.
    """
    client = bigquery_client(gcp_conn_id, project_id, location)
    table, resource = _table(
        project_id or client.project, dataset_id, table_id, table_resource
    )
    fields = fields or [key for key in resource if key != "tableReference"]
    client.update_table(table, fields)
    return f"{table.project}.{dataset_id}.{table_id}"
