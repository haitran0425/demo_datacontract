# /opt/airflow/dags/wap_discard_branch.py
"""Manually discard an unmerged failed audit_* WAP branch without touching Iceberg main.

Bronze retains the raw batch; Silver/Gold main remains untouched.
"""

from __future__ import annotations

import json
import subprocess

from airflow.sdk import DAG, Param, task
from airflow.sdk.exceptions import AirflowFailException

from task_groups.dbt_wap import DBT_EXECUTABLE, DBT_PROJECT
from utils.wap_guard import find_pending_branches

with DAG(
    dag_id="wap_discard_branch",
    schedule=None,
    catchup=False,
    params={
        "branch": Param(
            "",
            type="string",
            title="Pending WAP branch name",
            description="Example: audit_manual__2026_12_24T10_00_00_00_00",
        )
    },
    tags=["wap", "openmetadata"],
    doc_md=__doc__,
):

    @task(retries=0)
    def discard(params: dict | None = None) -> None:
        branch = (params or {}).get("branch", "").strip()
        pending = find_pending_branches()
        if branch not in pending:
            raise AirflowFailException(
                f"Branch '{branch}' is not among pending branches: {sorted(pending)}"
            )
        subprocess.run(
            [
                DBT_EXECUTABLE,
                "run-operation",
                "discard_wap_branch",
                "--project-dir",
                str(DBT_PROJECT),
                "--profiles-dir",
                str(DBT_PROJECT),
                "--target-path",
                "/tmp/dbt/discard",
                "--args",
                json.dumps({"branch": branch, "tables": pending[branch]}),
            ],
            check=True,
        )

    discard()
