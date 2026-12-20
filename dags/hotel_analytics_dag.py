import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

SCRIPTS_DIR = os.path.join(os.path.dirname(__file__), "..", "scripts")
sys.path.insert(0, SCRIPTS_DIR)

OUTPUT_DIR = os.environ.get("HOTEL_OUTPUT_DIR", "/opt/airflow/output")

QUERY_FILES = {
    "q1": [
        "q1_1_avg_nights_by_year_month.csv",
        "q1_2_moving_avg_3m.csv",
        "q1_3_min_max_months.csv",
        "q1_4_avg_nights_by_room_type.csv",
    ],
    "q2": ["q2_top3_cancel_months_2025.csv"],
    "q3": ["q3_1_lead_time_by_year_month.csv", "q3_2_lead_time_by_segment.csv"],
    "q4": ["q4_1_avg_revenue_by_year_month.csv", "q4_2_revenue_pivot.csv"],
    "q5": ["q5_1_repeated_totals.csv", "q5_2_top5_repeated_bookings.csv", "q5_3_top5_vs_stats.csv"],
    "q6": [
        "q6_1_date_bounds.csv",
        "q6_3_4_daily_occupancy.csv",
        "q6_5_aggregates.csv",
        "q6_6_top5_max_min.csv",
    ],
}


def _run_script(script_name: str):
    import importlib
    mod = importlib.import_module(script_name)
    mod.run()


def _check_results(query_key: str):
    missing_or_empty = []
    for fname in QUERY_FILES[query_key]:
        path = os.path.join(OUTPUT_DIR, fname)
        if not os.path.exists(path):
            missing_or_empty.append(f"{fname} (нет файла)")
            continue
        with open(path, "r", encoding="utf-8") as f:
            lines = [l for l in f.read().splitlines() if l.strip()]
        if len(lines) < 2:
            missing_or_empty.append(f"{fname} (пустой результат)")
    if missing_or_empty:
        raise ValueError(f"[{query_key}] Нет данных в пункте: {', '.join(missing_or_empty)}")
    print(f"[{query_key}] OK: все файлы существуют и содержат данные")


def _final_status(**context):
    dag_run = context["dag_run"]
    current_task_id = context["ti"].task_id
    failed = []
    for ti in dag_run.get_task_instances():
        if ti.task_id == current_task_id:
            continue
        if ti.state not in ("success", "skipped"):
            failed.append(f"{ti.task_id}={ti.state}")
    if failed:
        raise ValueError(f"DAG завершился НЕУСПЕШНО. Проблемные задачи: {', '.join(failed)}")
    print("DAG успешно выполнен: все задачи завершились успешно, проверки пройдены.")


default_args = {
    "owner": "student",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="hotel_analytics_daily",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["hotel", "spark", "analytics"],
) as dag:

    prepare = PythonOperator(
        task_id="prepare_data",
        python_callable=_run_script,
        op_args=["prepare_data"],
    )

    checks = {}
    for key, script in [
        ("q1", "query1_stay_duration"),
        ("q2", "query2_cancellations"),
        ("q3", "query3_lead_time"),
        ("q4", "query4_revenue_pivot"),
        ("q5", "query5_repeated_guests"),
        ("q6", "query6_occupancy"),
    ]:
        q = PythonOperator(
            task_id=f"run_{key}",
            python_callable=_run_script,
            op_args=[script],
        )
        c = PythonOperator(
            task_id=f"check_{key}",
            python_callable=_check_results,
            op_args=[key],
        )
        prepare >> q >> c
        checks[key] = c

    final = PythonOperator(
        task_id="final_status",
        python_callable=_final_status,
        provide_context=True,
        trigger_rule="all_done",
    )
    for c in checks.values():
        c >> final
