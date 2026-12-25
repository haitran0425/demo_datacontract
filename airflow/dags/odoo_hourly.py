# /opt/airflow/dags/odoo_hourly.py
import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from task_groups.bronze import ODOO_BRONZE_TABLES, bronze_ingestion_group
from task_groups.dbt_wap import dbt_wap_group
from utils.alerts import build_freshness_deadline_alert
from utils.common import DEFAULT_ARGS, LOCAL_TZ, build_bronze_params
from utils.contracts import load_contract_sla
from utils.openmetadata import create_sync_openmetadata_task

GOLD_SLA = load_contract_sla(layer="gold", table_name="fact_sales")

with DAG(
    dag_id="odoo_bronze_hourly",
    schedule=CronDataIntervalTimetable("0 * * * *", timezone=LOCAL_TZ),
    start_date=pendulum.datetime(2026, 11, 18, 0, 0, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,  # Keep 1 global parallelism slot free for SyncCallback deadline alerts
    default_args=DEFAULT_ARGS,
    params=build_bronze_params(ODOO_BRONZE_TABLES),
    deadline=build_freshness_deadline_alert(
        interval=GOLD_SLA.budget,
        slo_name=GOLD_SLA.slo_name,
        severity="CRITICAL",
    ),
    tags=["odoo", "bronze", "silver", "wap"],
):
    bronze_group = bronze_ingestion_group()
    silver_group = dbt_wap_group(
        layer="silver",
        group_id="silver_odoo_wap",
        select=["path:models/silver"],
        exclude=["tag:test"],
        tables=[cfg.table_name for cfg in ODOO_BRONZE_TABLES],
        dbt_vars={
            "silver_processing_time": (
                "{{ (dag_run.data_interval_start or dag_run.logical_date or dag_run.run_after).isoformat() }}"
            ),
        },
    )
    gold_group = dbt_wap_group(
        layer="gold",
        group_id="gold_wap",
        select=["path:models/gold"],
        dbt_vars={
            "gold_processing_time": (
                "{{ (dag_run.data_interval_start or dag_run.logical_date or dag_run.run_after).isoformat() }}"
            ),
        },
        tables=[
            "dim_date",
            "dim_customer",
            "dim_product",
            "fact_sales",
            "fact_product_sales",
        ],
    )

    sync_openmetadata = create_sync_openmetadata_task(
        layers=("silver", "gold"),
        run_profiler=True,
    )

    bronze_group >> silver_group >> gold_group >> sync_openmetadata
