from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_dag_loads_and_is_configured():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors
    dag = bag.get_dag("weather_elt_pipeline")
    assert dag.catchup is False
    assert dag.default_args["retries"] == 2
    assert set(dag.task_ids) == {"extract_load", "validate_raw", "dbt_run", "dbt_test"}
    assert dag.get_task("dbt_test").upstream_task_ids == {"dbt_run"}
