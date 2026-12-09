"""Airflow orchestration only: extract/materialize Bronze -> Silver -> Gold."""

from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.sensors.python import PythonSensor


def _window(context):
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    from chicago_taxi.config import DEFAULT_END, DEFAULT_START

    return conf.get("start_date", DEFAULT_START), conf.get("end_date", DEFAULT_END)


def _bronze(**context):
    from chicago_taxi.bronze import extract_to_bronze
    from chicago_taxi.spark_jobs import materialize_bronze

    start, end = _window(context)
    extract_to_bronze(start, end)
    return materialize_bronze(start, end)


def _silver(**context):
    from chicago_taxi.silver import run_silver

    return run_silver(*_window(context))


def _bronze_gate(**context):
    from chicago_taxi.quality import validate_bronze

    return validate_bronze(*_window(context))


def _silver_gate(**context):
    from chicago_taxi.quality import validate_silver

    return validate_silver(*_window(context))


def _approval_ready(**context):
    from chicago_taxi.approval import decision_path

    dag_run = context.get("dag_run")
    return bool(dag_run and decision_path(dag_run.run_id).exists())


def _approval_branch(**context):
    import json

    from chicago_taxi.approval import decision_path, task_for_decision

    dag_run = context["dag_run"]
    decision = json.loads(decision_path(dag_run.run_id).read_text())
    if decision.get("run_id") != dag_run.run_id:
        raise AirflowFailException("Approval file run_id does not match this DAG run")
    try:
        return task_for_decision(decision.get("decision"))
    except ValueError as exc:
        raise AirflowFailException(str(exc)) from exc


def _stop_after_rejection(**context):
    from chicago_taxi.approval import decision_path
    import json

    run_id = context["dag_run"].run_id
    decision = json.loads(decision_path(run_id).read_text())
    raise AirflowFailException(
        "Human rejected Silver quality report; Gold was not produced. "
        + decision.get("reason", "")
    )


def _gold(**context):
    from chicago_taxi.gold import run_gold

    return run_gold(*_window(context))


with DAG(
    dag_id="chicago_taxi_pipeline",
    description="Bounded SODA extraction, Bronze/Silver quality gates, human approval, and Gold",
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["chicago", "pyspark", "bronze-silver-gold"],
) as dag:
    bronze = PythonOperator(task_id="extract_and_materialize_bronze", python_callable=_bronze)
    bronze_gate = PythonOperator(task_id="bronze_quality_gate", python_callable=_bronze_gate)
    silver = PythonOperator(task_id="clean_and_validate_silver", python_callable=_silver)
    silver_gate = PythonOperator(task_id="silver_quality_gate", python_callable=_silver_gate)
    approval = PythonSensor(
        task_id="await_human_approval",
        python_callable=_approval_ready,
        mode="reschedule",
        poke_interval=30,
        timeout=24 * 60 * 60,
        doc_md="Review data/quality_reports/silver/.../report.json, then write an approve/reject decision for this run.",
    )
    route = BranchPythonOperator(task_id="apply_human_decision", python_callable=_approval_branch)
    gold = PythonOperator(task_id="build_gold_metrics", python_callable=_gold)
    rejected = PythonOperator(
        task_id="stop_after_rejection",
        python_callable=_stop_after_rejection,
        trigger_rule="none_failed_min_one_success",
    )
    bronze >> bronze_gate >> silver >> silver_gate >> approval >> route
    route >> [gold, rejected]
