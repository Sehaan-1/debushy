"""The Google Cloud actions (debussy.provider.cloud.gcp) on the local orchestrator,
with fake clients."""

import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import inject
import pytest
from google.api_core.exceptions import AlreadyExists, Conflict, NotFound

from debussy.core.config.loading import load_yaml_pipeline
from debussy.core.contracts.tasks import RunContext
from debussy.core.contracts.workflow import build_workflow
from debussy.orchestrator.local import LocalWorkflowService, actions, run_plan
from debussy.orchestrator.local.actions import begin
from debussy.provider.cloud.gcp import credentials as gcp_credentials
from debussy.provider.cloud.gcp.bigquery import client as gcp_bigquery
from debussy.provider.cloud.gcp.dataproc import client as gcp_dataproc

REPO_ROOT = Path(__file__).resolve().parents[2]


class FakeJob:
    def __init__(self, job_id):
        self.job_id = job_id
        self.waited = False

    def result(self):
        self.waited = True


class FakeBigQuery:
    def __init__(self, project="proj", location=None, conflict=False):
        self.project = project
        self.location = location
        self.conflict = conflict
        self.jobs, self.created, self.updated = [], [], []

    def create_job(self, configuration):
        self.jobs.append(configuration)
        return FakeJob(f"job_{len(self.jobs)}")

    def create_table(self, table):
        if self.conflict:
            raise Conflict("exists")
        self.created.append(table)

    def update_table(self, table, fields):
        self.updated.append((table, fields))


@pytest.fixture
def bigquery(monkeypatch):
    clients = []

    def factory(gcp_conn_id=None, project=None, location=None):
        client = FakeBigQuery(project or "proj", location)
        client.conn_id = gcp_conn_id
        clients.append(client)
        return client

    monkeypatch.setattr(gcp_bigquery, "bigquery_client", factory)
    return clients


def test_gcp_settings(monkeypatch):
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "fallback")
    assert gcp_credentials.gcp_settings(
        "google_cloud_debussy"
    ) == gcp_credentials.GcpSettings("fallback")

    monkeypatch.setenv(
        "DEBUSSY__GCP__GOOGLE_CLOUD_DEBUSSY",
        json.dumps({"project": "p", "key_path": "~/key.json", "location": "US"}),
    )
    assert gcp_credentials.gcp_settings(
        "google_cloud_debussy"
    ) == gcp_credentials.GcpSettings("p", "~/key.json", "US")

    monkeypatch.setenv("DEBUSSY__GCP__BAD", "{nope")
    with pytest.raises(ValueError, match="JSON object"):
        gcp_credentials.gcp_settings("bad")
    monkeypatch.setenv("DEBUSSY__GCP__ODD", json.dumps({"password": "x"}))
    with pytest.raises(ValueError, match="accepts project, key_path and location"):
        gcp_credentials.gcp_settings("odd")


def test_application_default_credentials(monkeypatch):
    import google.auth

    monkeypatch.setattr(google.auth, "default", lambda scopes: ("creds", "adc-proj"))
    assert gcp_credentials.credentials(gcp_credentials.GcpSettings()) == (
        "creds",
        "adc-proj",
    )
    assert gcp_credentials.credentials(gcp_credentials.GcpSettings(project="mine")) == (
        "creds",
        "mine",
    )


def test_insert_job(bigquery):
    configuration = {"query": {"query": "select 1", "destinationTable": None}}

    job_id = gcp_bigquery.insert_job(
        configuration=configuration, gcp_conn_id="conn", location="EU", extra=1
    )

    client = bigquery[0]
    assert job_id == "job_1"
    assert client.jobs == [{"query": {"query": "select 1"}}]
    assert (client.conn_id, client.location) == ("conn", "EU")


def test_create_table(bigquery):
    table_id = gcp_bigquery.create_table(
        project_id="p",
        dataset_id="d",
        table_id="t",
        table_resource={"schema": {"fields": [{"name": "a", "type": "STRING"}]}},
    )

    table = bigquery[0].created[0]
    assert table_id == "p.d.t"
    assert (table.project, table.dataset_id, table.table_id) == ("p", "d", "t")
    assert [field.name for field in table.schema] == ["a"]


def test_create_table_that_exists(monkeypatch):
    monkeypatch.setattr(
        gcp_bigquery, "bigquery_client", lambda *a, **k: FakeBigQuery(conflict=True)
    )
    assert gcp_bigquery.create_table(dataset_id="d", table_id="t", if_exists="ignore")
    with pytest.raises(Conflict):
        gcp_bigquery.create_table(dataset_id="d", table_id="t", if_exists="fail")


def test_update_table(bigquery):
    gcp_bigquery.update_table(
        project_id="p",
        dataset_id="d",
        table_id="t",
        table_resource={"description": "x", "labels": {"a": "b"}},
    )
    table, fields = bigquery[0].updated[0]
    assert fields == ["description", "labels"]
    assert table.description == "x"


def test_update_table_sends_the_rest_time_partitioning(bigquery):
    from debussy.provider.cloud.gcp.bigquery.warehouse import update_table

    table_id = update_table(
        table="p.d.t",
        columns=[{"name": "a", "type": "STRING"}],
        partitioning={"type": "DAY", "field": "ts", "expiration_ms": None},
        connection_id="c",
    )

    table, fields = bigquery[0].updated[0]
    assert table_id == "p.d.t"
    assert fields == ["schema", "timePartitioning"]
    # The local client drops the null expiration, as it does for a create.
    assert table._properties["timePartitioning"] == {"type": "DAY", "field": "ts"}
    assert "partitioning" not in table._properties


class FakeOperation:
    def __init__(self, value=None, error=None):
        self.value, self.error = value, error

    def result(self):
        if self.error:
            raise self.error
        return self.value


class FakeDataproc:
    def __init__(self, error=None):
        self.error = error
        self.requests = []

    def _call(self, request, value=None):
        self.requests.append(request)
        return FakeOperation(value, self.error)

    def create_cluster(self, request):
        return self._call(request)

    def delete_cluster(self, request):
        return self._call(request)

    def submit_job_as_operation(self, request):
        return self._call(
            request, SimpleNamespace(reference=SimpleNamespace(job_id="j1"))
        )

    def create_batch(self, request):
        return self._call(request, SimpleNamespace(name="projects/p/batches/b1"))


@pytest.fixture
def dataproc(monkeypatch):
    made = {}

    def factory(kind, region, gcp_conn_id=None, error=None):
        client = made.setdefault((kind, region), FakeDataproc(made.get("error")))
        return client

    monkeypatch.setattr(gcp_dataproc, "dataproc_client", factory)
    return made


def test_dataproc_cluster_job_and_batch(dataproc):
    assert gcp_dataproc.create_cluster("p", "r", "c1", {"master_config": {}}) == "c1"
    assert (
        gcp_dataproc.submit_job({"placement": {"cluster_name": "c1"}}, "r", "p") == "j1"
    )
    assert gcp_dataproc.delete_cluster("p", "r", "c1") == "c1"
    assert gcp_dataproc.create_batch("p", "r", {"pyspark_batch": {}}, "b1") == (
        "projects/p/batches/b1"
    )

    cluster = dataproc[("cluster", "r")].requests
    assert cluster[0]["cluster"] == {
        "project_id": "p",
        "cluster_name": "c1",
        "config": {"master_config": {}},
    }
    assert cluster[1] == {"project_id": "p", "region": "r", "cluster_name": "c1"}
    assert dataproc[("batch", "r")].requests[0] == {
        "parent": "projects/p/locations/r",
        "batch": {"pyspark_batch": {}},
        "batch_id": "b1",
    }


def test_existing_and_missing_clusters_are_not_errors(monkeypatch):
    monkeypatch.setattr(
        gcp_dataproc,
        "dataproc_client",
        lambda *a, **k: FakeDataproc(AlreadyExists("x")),
    )
    assert gcp_dataproc.create_cluster("p", "r", "c1", {}) == "c1"
    monkeypatch.setattr(
        gcp_dataproc, "dataproc_client", lambda *a, **k: FakeDataproc(NotFound("x"))
    )
    assert gcp_dataproc.delete_cluster("p", "r", "c1") == "c1"


def test_begin_returns_the_run_dates():
    context = RunContext(logical_date=datetime(2026, 11, 26))
    dates = begin("dag", run_context=context)

    assert dates["logical_date"] == "2026-11-26T00:00:00+00:00"
    assert dates["data_interval_end"] == "2026-11-26T00:00:00+00:00"
    assert "current_date" in dates


def test_the_gcp_actions_are_registered():
    assert {
        "bigquery.insert_job",
        "bigquery.create_table",
        "bigquery.update_table",
        "dataproc.create_cluster",
        "dataproc.submit_job",
        "dataproc.delete_cluster",
        "dataproc.create_batch",
    } <= actions.names()


def test_run_a_gcp_example_end_to_end(bigquery, monkeypatch):
    monkeypatch.setenv("DEBUSSY__DAGS_FOLDER", str(REPO_ROOT))
    monkeypatch.setenv("DEBUSSY__PROJECT", "snapshot-project")
    example = REPO_ROOT / "examples/data_ingestion/bigquery_ingestion_incr"
    config, composition_cls = load_yaml_pipeline(
        example / "composition.yaml", REPO_ROOT / "examples/environment.yaml"
    )
    plan = build_workflow(config, composition_cls, LocalWorkflowService())
    inject.clear()

    run = run_plan(plan, RunContext(logical_date=datetime(2026, 11, 26, 13)))

    assert run.succeeded, [task.error for task in run.tasks]
    jobs = [job for client in bigquery for job in client.jobs]
    assert [next(iter(job)) for job in jobs] == ["query", "load"]
    assert "2026112613" in json.dumps(jobs)  # the templated partition
    assert run.tasks[0].result["logical_date"] == "2026-11-26T13:00:00+00:00"
