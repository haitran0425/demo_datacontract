#!/usr/bin/env python3
"""Declarative initializer for per-table OpenMetadata Data Quality Pipelines (Warning tests).

Creates and deploys a native OpenMetadata `TestSuite` IngestionPipeline directly on each
published Iceberg Silver/Gold table that has ODCS `severity: warning` rules, so each table's
own `Data Observability -> Data Quality -> Pipelines` tab shows `Pipelines (1)` with
one-click Run, Schedule editing, and Airflow Logs.

Tables covered (from contracts/{silver,gold}/*.odcs.yaml):
  - silver.res_partner        (2 Warning tests)
  - silver.sale_order         (1 Warning test)
  - gold.dim_customer         (1 Warning test)
  - gold.dim_product          (1 Warning test)
  - gold.fact_sales           (1 Warning test)
  - gold.fact_product_sales   (2 Warning tests)

Usage:
  python scripts/init_openmetadata_warning_pipeline.py --dry-run
  python scripts/init_openmetadata_warning_pipeline.py
  python scripts/init_openmetadata_warning_pipeline.py --trigger
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.parse
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
OM_DQ_DIR = REPO_ROOT / "openmetadata"
DEFAULT_CONTRACTS_DIR = REPO_ROOT / "contracts"
DEFAULT_ENV_PATH = REPO_ROOT / ".env"
DEFAULT_OM_API_URL = "http://127.0.0.1:8585/api"

DEFAULT_LAYERS = ("silver", "gold")
DEFAULT_SCHEDULE: str | None = None  # Manual (on-demand) via OpenMetadata UI -> Run button

if str(OM_DQ_DIR) not in sys.path:
    sys.path.insert(0, str(OM_DQ_DIR))

from om_client import SERVICE, OpenMetadata, table_fqn  # noqa: E402
from om_sync import ensure_post_publish_tests, ensure_tags  # noqa: E402
from test_catalog import load_warning_specs  # noqa: E402


def load_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        values[key.strip()] = val.strip()
    return values


def pipeline_name_for_table(layer: str, table: str) -> str:
    return f"{layer}_{table}_dq_pipeline"


def build_table_test_suite_pipeline_payload(
    layer: str,
    table: str,
    test_suite_id: str,
    schedule: str | None = None,
    service_name: str = SERVICE,
    start_date: str = "2026-12-29T00:00:00.000000Z",
) -> dict[str, Any]:
    """Build PUT /v1/services/ingestionPipelines payload bound to a table's Basic TestSuite."""
    fqn = table_fqn(layer, table, service_name=service_name)
    resolved_schedule = DEFAULT_SCHEDULE if schedule is None else schedule

    airflow_config: dict[str, Any] = {
        "pausePipeline": False,
        "concurrency": 1,
        "startDate": start_date,
        "pipelineTimezone": "UTC",
        "retries": 1,
        "retryDelay": 300,
        "pipelineCatchup": False,
        "maxActiveRuns": 1,
    }
    if resolved_schedule:
        airflow_config["scheduleInterval"] = resolved_schedule

    return {
        "name": pipeline_name_for_table(layer, table),
        "displayName": f"{layer}.{table} Data Quality Pipeline",
        "description": (
            f"Runs post-publish ODCS Warning quality tests on published table iceberg.{layer}.{table}."
        ),
        "pipelineType": "TestSuite",
        "service": {
            "id": test_suite_id,
            "type": "testSuite",
        },
        "sourceConfig": {
            "config": {
                "type": "TestSuite",
                "entityFullyQualifiedName": fqn,
            }
        },
        "airflowConfig": airflow_config,
        "loggerLevel": "INFO",
        "raiseOnError": False,
    }


def list_warning_tables(
    contracts_dir: Path = DEFAULT_CONTRACTS_DIR,
    layers: tuple[str, ...] = DEFAULT_LAYERS,
) -> list[tuple[str, str, list[str]]]:
    """Return [(layer, table, [warning_test_names...]), ...] for tables with Warning rules."""
    targets: list[tuple[str, str, list[str]]] = []
    for layer in layers:
        for table, specs in load_warning_specs(contracts_dir, layer).items():
            if specs:
                targets.append((layer, table, [s.name for s in specs]))
    return targets


def _resolve_basic_test_suite_id(om: OpenMetadata, fqn: str) -> str:
    entity = om.table(fqn)
    if entity is None:
        raise RuntimeError(f"Table entity {fqn} not found in OpenMetadata.")
    test_suite = entity.get("testSuite")
    if isinstance(test_suite, dict) and test_suite.get("id"):
        return str(test_suite["id"])

    suite_fqn = urllib.parse.quote(f"{fqn}.testSuite", safe="")
    suite = om.call("GET", f"/v1/dataQuality/testSuites/name/{suite_fqn}", missing_ok=True)
    if isinstance(suite, dict) and suite.get("id"):
        return str(suite["id"])

    raise RuntimeError(f"Basic TestSuite not found for table {fqn} after syncing Warning tests.")


def setup_warning_pipelines(
    om: OpenMetadata,
    contracts_dir: Path = DEFAULT_CONTRACTS_DIR,
    schedule_override: str | None = None,
    deploy: bool = True,
    trigger: bool = False,
) -> list[dict[str, Any]]:
    """Idempotently create Warning tests and per-table native OpenMetadata DQ pipelines."""
    import om_sync

    om_sync.CONTRACTS_DIR = contracts_dir
    ensure_tags(om)
    for layer in DEFAULT_LAYERS:
        warning_by_table = load_warning_specs(contracts_dir, layer)
        ensure_post_publish_tests(om, layer, list(warning_by_table))

    results: list[dict[str, Any]] = []
    for layer, table, test_names in list_warning_tables(contracts_dir):
        fqn = table_fqn(layer, table)
        suite_id = _resolve_basic_test_suite_id(om, fqn)
        payload = build_table_test_suite_pipeline_payload(
            layer=layer,
            table=table,
            test_suite_id=suite_id,
            schedule=schedule_override,
        )
        pipeline = om.call("PUT", "/v1/services/ingestionPipelines", payload)
        pipeline_id = str(pipeline["id"])
        pipeline_name = payload["name"]
        schedule = payload["airflowConfig"].get("scheduleInterval") or "manual"
        print(
            f"[om-dq-pipeline] {layer}.{table}: pipeline '{pipeline_name}' ready "
            f"(tests={len(test_names)}, schedule={schedule!r}, id={pipeline_id})",
            flush=True,
        )

        if deploy:
            om.call("POST", f"/v1/services/ingestionPipelines/deploy/{pipeline_id}")
            print(f"[om-dq-pipeline]   deployed '{pipeline_name}' to Airflow", flush=True)

        if trigger:
            om.call("POST", f"/v1/services/ingestionPipelines/trigger/{pipeline_id}")
            print(f"[om-dq-pipeline]   triggered '{pipeline_name}' on Airflow", flush=True)

        results.append(
            {
                "layer": layer,
                "table": table,
                "fqn": fqn,
                "test_suite_id": suite_id,
                "pipeline_id": pipeline_id,
                "pipeline_name": pipeline_name,
                "test_count": len(test_names),
            }
        )
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Configure per-table OpenMetadata Data Quality pipelines for ODCS Warning tests."
    )
    parser.add_argument("--contracts-dir", type=Path, default=DEFAULT_CONTRACTS_DIR)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_PATH)
    parser.add_argument("--api-url", default=None)
    parser.add_argument("--token", default=None)
    parser.add_argument(
        "--schedule",
        default=None,
        help="Optional cron schedule for all pipelines (default: manual / on-demand).",
    )
    parser.add_argument("--no-deploy", action="store_true")
    parser.add_argument("--trigger", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    env = dict(os.environ)
    env.update(load_dotenv(args.env_file))

    api_url = args.api_url or env.get("OPENMETADATA_API_URL") or DEFAULT_OM_API_URL
    token = args.token or env.get("OPENMETADATA_JWT_TOKEN", "")

    if args.dry_run:
        targets = list_warning_tables(args.contracts_dir)
        print(f"[DRY-RUN] Would create {len(targets)} per-table Data Quality pipeline(s):")
        for layer, table, test_names in targets:
            payload = build_table_test_suite_pipeline_payload(
                layer=layer,
                table=table,
                test_suite_id=f"<{layer}.{table}.testSuite-uuid>",
                schedule=args.schedule,
            )
            print(f"\n--- {layer}.{table} ({len(test_names)} warning test(s): {test_names}) ---")
            print(json.dumps(payload, indent=2))
        return 0

    if not token:
        print("ERROR: Set OPENMETADATA_JWT_TOKEN in .env or pass --token.", file=sys.stderr)
        return 1

    om = OpenMetadata(api_url=api_url, jwt_token=token)
    setup_warning_pipelines(
        om=om,
        contracts_dir=args.contracts_dir,
        schedule_override=args.schedule,
        deploy=not args.no_deploy,
        trigger=args.trigger,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
