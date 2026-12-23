# /opt/airflow/dags/utils/contracts.py
"""Lightweight ODCS v3.2.0 reader for Airflow DAG SLA and support metadata."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONTRACTS_ROOT = (
    Path(os.environ["LAKEHOUSE_CONTRACTS_DIR"])
    if os.environ.get("LAKEHOUSE_CONTRACTS_DIR")
    else (
        Path("/opt/lakehouse/contracts")
        if Path("/opt/lakehouse/contracts").exists()
        else Path(__file__).resolve().parents[3] / "contracts"
    )
)

DEFAULT_BUDGET_MINUTES = 15
DEFAULT_LATENCY_MINUTES = 75
DEFAULT_SLO_NAME = "75m freshness SLO (60m hourly + 5m source + 10m pipeline)"


@dataclass(frozen=True)
class ContractSLA:
    budget: timedelta
    latency_minutes: int
    slo_name: str
    contract_path: Path | None = None


def _to_minutes(value: Any, unit: str | None) -> int | None:
    if value is None:
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    normalized_unit = (unit or "minutes").strip().lower()
    if normalized_unit in ("s", "sec", "second", "seconds"):
        return max(1, int(round(numeric / 60.0)))
    if normalized_unit in ("m", "min", "minute", "minutes"):
        return max(1, int(round(numeric)))
    if normalized_unit in ("h", "hr", "hour", "hours"):
        return max(1, int(round(numeric * 60.0)))
    if normalized_unit in ("d", "day", "days"):
        return max(1, int(round(numeric * 1440.0)))
    return max(1, int(round(numeric)))


def load_contract_sla(
    layer: str,
    table_name: str,
    contracts_root: Path | None = None,
) -> ContractSLA:
    """Read pipeline_budget and latency SLA from contracts/<layer>/<table>.odcs.yaml."""
    root = contracts_root if contracts_root is not None else DEFAULT_CONTRACTS_ROOT
    contract_path = root / layer / f"{table_name}.odcs.yaml"
    if not contract_path.exists():
        return ContractSLA(
            budget=timedelta(minutes=DEFAULT_BUDGET_MINUTES),
            latency_minutes=DEFAULT_LATENCY_MINUTES,
            slo_name=DEFAULT_SLO_NAME,
            contract_path=None,
        )

    with contract_path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}

    budget_minutes = DEFAULT_BUDGET_MINUTES
    latency_minutes = DEFAULT_LATENCY_MINUTES
    slo_name = DEFAULT_SLO_NAME

    for entry in raw.get("slaProperties") or []:
        if not isinstance(entry, dict):
            continue
        prop = str(entry.get("property", "")).strip().lower()
        minutes = _to_minutes(entry.get("value"), entry.get("unit"))
        if prop == "pipeline_budget" and minutes is not None:
            budget_minutes = minutes
        elif prop in ("latency", "freshness") and minutes is not None:
            latency_minutes = minutes
            if entry.get("description"):
                slo_name = str(entry["description"]).strip()
            else:
                slo_name = f"{latency_minutes}m freshness SLO"

    return ContractSLA(
        budget=timedelta(minutes=budget_minutes),
        latency_minutes=latency_minutes,
        slo_name=slo_name,
        contract_path=contract_path,
    )
