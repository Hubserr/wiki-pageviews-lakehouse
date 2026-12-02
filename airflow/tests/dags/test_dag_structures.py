import pytest

pytest.importorskip("airflow")
from airflow.models import DagBag
from airflow.utils.db import initdb


@pytest.fixture(scope="module")
def dagbag():
    initdb()
    return DagBag(dag_folder="dags", include_examples=False)


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.get_dag("wiki_pageviews_daily")


def test_no_import_errors(dagbag):

    assert dagbag.import_errors == {}


def test_contains_all_tasks(dag):
    tasks = {"resolve_date", "upload_hour", "run_databricks_job"}
    assert tasks <= set(dag.task_ids)


def test_run_databricks_job_waits_for_upload_hour(dag):
    task = dag.get_task("run_databricks_job")
    assert "upload_hour" in task.upstream_task_ids


def test_dbt_runs_after_databricks(dag):
    task = dag.get_task("run_databricks_job")
    downstream = task.downstream_task_ids
    assert downstream
    assert all(task_id.startswith("dbt.") for task_id in downstream)


def test_config(dag):
    assert dag.catchup is False
    assert dag.get_task("run_databricks_job").retries == 1
    assert dag.get_task("upload_hour").max_active_tis_per_dagrun == 2
