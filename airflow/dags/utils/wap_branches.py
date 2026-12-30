# /opt/airflow/dags/utils/wap_branches.py
"""Pure-Python Iceberg WAP branch helpers (safe to import without Airflow installed)."""

from __future__ import annotations

WAP_TABLES: dict[str, list[str]] = {
    "silver": [
        "sale_order",
        "sale_order_line",
        "product_product",
        "res_partner",
        "product_template",
    ],
    "gold": [
        "dim_date",
        "dim_customer",
        "dim_product",
        "fact_sales",
        "fact_product_sales",
    ],
}


def pending_branches(refs: list[dict]) -> set[str]:
    """Return audit_* branch names pointing to a snapshot different from main."""
    main_snapshot = next((r["snapshot_id"] for r in refs if r["name"] == "main"), None)
    return {
        r["name"]
        for r in refs
        if r["name"].startswith("audit_") and r["snapshot_id"] != main_snapshot
    }
