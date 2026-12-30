"""Reusable Cosmos + Iceberg Write-Audit-Publish (WAP) task group gated by OpenMetadata DQ.

1. write_wap  : dbt writes selected models into isolated Iceberg branch `audit_<run_id>` (no `dbt test`).
2. audit_om   : Pre-publish gate — OpenMetadata executes Blocking DQ tests on HTTPS Trino views
                `iceberg.wap_<layer>.*` (pointing to `audit_<run_id>`). Fail-closed before publish.
3. publish_wap: dbt fast-forwards Iceberg `main` -> `audit_<run_id>` only after `audit_om` passes.

Post-publish Warning monitoring runs independently via per-table OpenMetadata Data Quality
pipelines (`{layer}_{table}_dq_pipeline`, initialized by
`scripts/init_openmetadata_warning_pipeline.py`) without custom monitor code in ETL DAGs.
"""

from __future__ import annotations

import json
import os
import subprocess
from datetime import timedelta
from pathlib import Path
from typing import Any

from airflow.sdk import task, task_group
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, LoadMode, TestBehavior

from utils.alerts import OM_GATE_REPORT_ROOT, build_wap_audit_failure_callback
from utils.common import LakehouseBashOperator

DBT_PROJECT = Path("/opt/lakehouse/dbt")
DBT_EXECUTABLE = "/home/airflow/dbt-venv/bin/dbt"
OM_GATE_SCRIPT = "/opt/lakehouse/om-dq/om_gate.py"
DQ_FAILED_EXIT_CODE = 1
DEFAULT_WAP_BRANCH_TEMPLATE = (
    "audit_{{ run_id | replace('-', '_') | replace(':', '_') | replace('.', '_') | replace('+', '_') }}"
)
DEFAULT_PROCESSING_TIME_TEMPLATE = (
    "{{ (dag_run.data_interval_start or dag_run.logical_date or dag_run.run_after).isoformat() }}"
)


def dbt_wap_group(
    layer: str,
    group_id: str | None = None,
    select: list[str] | None = None,
    exclude: list[str] | None = None,
    tables: list[str] | None = None,
    wap_branch: str = DEFAULT_WAP_BRANCH_TEMPLATE,
    operator_args: dict | None = None,
    dbt_vars: dict | None = None,
    enable_om_audit: bool = True,
):
    """Create a reusable Write -> OpenMetadata Audit -> Publish TaskGroup for a dbt layer."""
    resolved_group_id = group_id or f"{layer}_dbt_wap"
    resolved_select = [f"path:models/{layer}"] if select is None else select
    resolved_exclude = ["tag:test"] if exclude is None else exclude

    resolved_operator_args: dict = {
        "install_deps": False,
        "vars": {"wap_branch": wap_branch, **(dbt_vars or {})},
    }
    if operator_args:
        resolved_operator_args.update(operator_args)

    exclude_tags = [
        item.split(":", 1)[1]
        for item in resolved_exclude
        if item.startswith("tag:")
    ]
    report_path_template = (
        f"{OM_GATE_REPORT_ROOT}/"
        "{{ ti.dag_id }}/{{ ti.task_id }}/{{ run_id }}/{{ ti.try_number }}/verdict.json"
    )

    @task_group(group_id=resolved_group_id)
    def _wap_group() -> None:
        write_wap = DbtTaskGroup(
            group_id="write_wap",
            project_config=ProjectConfig(dbt_project_path=DBT_PROJECT),
            profile_config=ProfileConfig(
                profile_name="lakehouse",
                target_name="dev",
                profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
            ),
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.LOCAL,
                dbt_executable_path=DBT_EXECUTABLE,
            ),
            render_config=RenderConfig(
                load_method=LoadMode.DBT_LS,
                select=resolved_select,
                exclude=resolved_exclude,
                test_behavior=TestBehavior.NONE,
                emit_datasets=False,
            ),
            operator_args=resolved_operator_args,
        )

        tables_flag = f"--tables '{','.join(tables)}' " if tables else ""

        @task(
            task_id="publish_wap",
            execution_timeout=timedelta(minutes=5),
        )
        def publish_wap_task(
            wap_branch_resolved: str,
            ti=None,
            run_id: str | None = None,
        ) -> None:
            publish_args: dict[str, Any] = {
                "layer": layer,
                "branch": wap_branch_resolved,
            }
            if tables is not None:
                publish_args["tables"] = tables
            elif exclude_tags:
                publish_args["exclude_tags"] = exclude_tags

            env = os.environ.copy()
            env["DBT_TARGET_PATH"] = (
                f"/tmp/dbt/publish_wap/{ti.dag_id}/{ti.task_id}/{run_id}/{ti.try_number}"
                if ti is not None
                else f"/tmp/dbt/publish_wap/{layer}/{run_id}"
            )
            cmd = [
                DBT_EXECUTABLE,
                "run-operation",
                "publish_wap_branches",
                "--project-dir",
                str(DBT_PROJECT),
                "--profiles-dir",
                str(DBT_PROJECT),
                "--profile",
                "lakehouse",
                "--target",
                "dev",
                "--args",
                json.dumps(publish_args),
            ]
            proc = subprocess.run(cmd, env=env, check=False)
            if proc.returncode != 0:
                raise RuntimeError(
                    f"dbt publish_wap_branches failed with exit code {proc.returncode}"
                )

        publish_wap = publish_wap_task(wap_branch_resolved=wap_branch)

        if enable_om_audit:
            audit_om = LakehouseBashOperator(
                task_id="audit_om",
                execution_timeout=timedelta(minutes=20),
                do_xcom_push=False,
                no_retry_exit_codes=(DQ_FAILED_EXIT_CODE,),
                no_retry_reason="OpenMetadata WAP DQ gate blocked publish",
                on_failure_callback=build_wap_audit_failure_callback(layer=layer),
                bash_command=(
                    f"exec python {OM_GATE_SCRIPT} "
                    f"--layer {layer} "
                    f"--branch '{wap_branch}' "
                    f"--processing-time '{DEFAULT_PROCESSING_TIME_TEMPLATE}' "
                    f"--run-id '{{{{ run_id }}}}' "
                    f"{tables_flag}"
                    f"--report-path '{report_path_template}'"
                ),
            )
            write_wap >> audit_om >> publish_wap
        else:
            write_wap >> publish_wap

    return _wap_group()
