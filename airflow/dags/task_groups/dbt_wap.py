"""Reusable Cosmos + Iceberg Write-Audit-Publish (WAP) task group for dbt layers.

All dbt data quality tests remain inside `audit_wap` (executing on the isolated Iceberg
WAP branch via Spark Thrift). Both `manifest.json` and `run_results.json` are copied to
the shared `DBT_ARTIFACTS_DIR/<layer>/` volume so OpenMetadata ingests test results,
lineage, and soft warnings after the DAG completes.
"""

import json
import os
import shlex
import subprocess
from datetime import timedelta
from pathlib import Path
from typing import Any

from airflow.sdk import task, task_group
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, LoadMode, TestBehavior

from utils.alerts import build_wap_audit_failure_callback
from utils.common import LakehouseBashOperator

DBT_PROJECT = Path("/opt/lakehouse/dbt")
DBT_EXECUTABLE = "/home/airflow/dbt-venv/bin/dbt"
DBT_TEST_FAILURE_EXIT_CODE = 1
DEFAULT_DBT_ARTIFACTS_DIR = "/opt/lakehouse/dbt-artifacts"
DEFAULT_WAP_BRANCH_TEMPLATE = (
    "audit_{{ run_id | replace('-', '_') | replace(':', '_') | replace('.', '_') | replace('+', '_') }}"
)


def _format_dbt_flag_list(flag: str, values: list[str]) -> str:
    if not values:
        return ""
    joined = " ".join(shlex.quote(value) for value in values)
    return f"{flag} {joined} "


def dbt_wap_group(
    layer: str,
    group_id: str | None = None,
    select: list[str] | None = None,
    exclude: list[str] | None = None,
    tables: list[str] | None = None,
    wap_branch: str = DEFAULT_WAP_BRANCH_TEMPLATE,
    operator_args: dict | None = None,
    dbt_vars: dict | None = None,
):
    """Create a reusable Write -> Audit -> Publish TaskGroup for any dbt layer.

    1. write_wap: Cosmos DbtTaskGroup executing selected dbt models on `wap_branch`.
    2. audit_wap: Runs `dbt test` on `wap_branch`, snapshots `manifest.json` +
       `run_results.json` to `DBT_ARTIFACTS_DIR/<layer>/` for OpenMetadata ingestion,
       and fails without retry on test failures (exit 1) while alerting Discord.
    3. publish_wap: Fast-forwards Iceberg `main` -> `wap_branch` and drops `wap_branch`.
    """
    resolved_group_id = group_id or f"{layer}_dbt_wap"
    resolved_select = [f"path:models/{layer}"] if select is None else select
    resolved_exclude = ["tag:test"] if exclude is None else exclude

    resolved_operator_args: dict = {
        "install_deps": False,
        "vars": {"wap_branch": wap_branch, **(dbt_vars or {})},
    }
    if operator_args:
        resolved_operator_args.update(operator_args)

    audit_vars_json = json.dumps({"wap_branch": wap_branch, **(dbt_vars or {})})
    select_flags = _format_dbt_flag_list("--select", resolved_select)
    exclude_flags = _format_dbt_flag_list("--exclude", resolved_exclude)

    exclude_tags = [
        item.split(":", 1)[1]
        for item in resolved_exclude
        if item.startswith("tag:")
    ]
    artifacts_layer_dir = f"${{DBT_ARTIFACTS_DIR:-{DEFAULT_DBT_ARTIFACTS_DIR}}}/{layer}"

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

        audit_wap = LakehouseBashOperator(
            task_id="audit_wap",
            execution_timeout=timedelta(minutes=5),
            do_xcom_push=False,
            no_retry_exit_codes=(DBT_TEST_FAILURE_EXIT_CODE,),
            no_retry_reason="dbt WAP audit test failure",
            on_failure_callback=build_wap_audit_failure_callback(layer=layer),
            env={
                "DBT_TARGET_PATH": (
                    "/tmp/dbt/audit_wap/"
                    "{{ ti.dag_id }}/{{ ti.task_id }}/{{ run_id }}/{{ ti.try_number }}"
                ),
                "DBT_WAP_BRANCH": wap_branch,
            },
            append_env=True,
            bash_command=(
                f"set +e; "
                f"{DBT_EXECUTABLE} test "
                f"{select_flags}"
                f"{exclude_flags}"
                f"--project-dir {DBT_PROJECT} "
                f"--profiles-dir {DBT_PROJECT} "
                f"--profile lakehouse "
                f"--target wap_audit "
                f"--vars '{audit_vars_json}'; "
                f"rc=$?; "
                f'mkdir -p "{artifacts_layer_dir}" && '
                f'[ -f "$DBT_TARGET_PATH/manifest.json" ] && cp -f "$DBT_TARGET_PATH/manifest.json" "{artifacts_layer_dir}/manifest.json" || true; '
                f'[ -f "$DBT_TARGET_PATH/run_results.json" ] && cp -f "$DBT_TARGET_PATH/run_results.json" "{artifacts_layer_dir}/run_results.json" || true; '
                f"exit $rc"
            ),
        )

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

        write_wap >> audit_wap >> publish_wap

    return _wap_group()
