# /opt/airflow/dags/utils/wap_guard.py
"""Block new DAG runs while an unmerged failed audit_* WAP branch is still pending."""

from __future__ import annotations

from airflow.sdk import task
from airflow.sdk.exceptions import AirflowFailException

from utils.alerts import format_wap_branch_name
from utils.trino_client import query_trino
from utils.wap_branches import WAP_TABLES, pending_branches


def find_pending_branches() -> dict[str, list[str]]:
    """Query Iceberg table $refs via HTTPS Trino and return {branch: ['layer.table', ...]}."""
    existing = {
        (row["table_schema"], row["table_name"])
        for row in query_trino(
            "SELECT table_schema, table_name FROM iceberg.information_schema.tables "
            "WHERE table_schema IN ('silver', 'gold')"
        )
    }
    found: dict[str, list[str]] = {}
    for layer, tables in WAP_TABLES.items():
        for table in tables:
            if (layer, table) not in existing:
                continue
            refs = query_trino(f'SELECT name, snapshot_id FROM iceberg.{layer}."{table}$refs"')
            for branch in pending_branches(refs):
                found.setdefault(branch, []).append(f"{layer}.{table}")
    return found


@task(task_id="check_pending_branch", retries=0)
def check_pending_branch(run_id: str | None = None) -> None:
    pending = find_pending_branches()
    # Allow re-running the failed run itself after fixing branch data or OM rules.
    pending.pop(format_wap_branch_name(run_id or ""), None)
    if pending:
        detail = "\n".join(
            f"  - {branch}: {', '.join(tables)}"
            for branch, tables in sorted(pending.items())
        )
        raise AirflowFailException(
            f"Pending unmerged WAP audit branch(es) detected:\n{detail}\n"
            "Fix data/rules and Clear `audit_om` on the failed run, "
            "or discard the branch using DAG `wap_discard_branch`."
        )
    print("No pending unmerged WAP audit branches found.")
