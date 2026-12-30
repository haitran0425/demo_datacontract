"""Prepare OpenMetadata views, tags, and contract test cases for WAP gate & post-publish monitoring.

  Pre-publish WAP Gate (`sync` / `ensure_tests`):
    1. Point iceberg.wap_<layer>.<table> views (SECURITY INVOKER) to the isolated audit_<run_id> branch.
    2. Ingest wap_silver/wap_gold views into OpenMetadata via HTTPS Trino when missing or schema changed
       (markDeletedTables=false so bronze/silver/gold real tables remain untouched).
    3. Ensure DQGate tags, sync ONLY Blocking ODCS test cases onto wap_<layer>.* views (preserving UI edits),
       and prune any legacy ODCS Warning tests previously created on wap_<layer>.* views.

  Post-publish Monitoring (`ensure_post_publish_tests`):
    - Ensure Warning ODCS test cases exist on real published tables iceberg.<layer>.* (preserving UI edits).
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import yaml

from om_client import SERVICE, InfraError, OpenMetadata, query_trino, table_fqn, view_fqn
from test_catalog import TestSpec, load_specs

CONTRACTS_DIR = Path(os.environ.get("LAKEHOUSE_CONTRACTS_DIR", "/opt/lakehouse/contracts"))
OPENMETADATA_CLI = shutil.which("metadata") or "/home/airflow/.local/bin/metadata"
CLASSIFICATION = "DQGate"
BLOCKING_TAG = f"{CLASSIFICATION}.Blocking"
WARNING_TAG = f"{CLASSIFICATION}.Warning"


def point_views(
    layer: str,
    tables: list[str],
    branch: str,
    processing_time: str,
    run_id: str,
) -> None:
    """Step 1: Point wap_<layer> views strictly to the isolated WAP branch (never main)."""
    if not re.fullmatch(r"audit_\w+", branch):
        raise InfraError(f"Invalid WAP branch name: {branch}")

    wap_schema = f"wap_{layer}"
    existing_schemas = query_trino(
        "SELECT schema_name FROM iceberg.information_schema.schemata "
        f"WHERE schema_name = '{wap_schema}'"
    )
    if not existing_schemas:
        query_trino(f"CREATE SCHEMA IF NOT EXISTS iceberg.{wap_schema}")
    for table in tables:
        refs = query_trino(
            f'SELECT name FROM iceberg.{layer}."{table}$refs" '
            f"WHERE type = 'BRANCH' AND name = '{branch}'"
        )
        if not refs:
            raise InfraError(f"WAP branch '{branch}' not found on iceberg.{layer}.{table}")
        query_trino(
            f"CREATE OR REPLACE VIEW iceberg.wap_{layer}.{table} SECURITY INVOKER AS "
            f"SELECT * FROM iceberg.{layer}.{table} FOR VERSION AS OF '{branch}'"
        )

    escaped_ts = processing_time.replace("'", "''")
    escaped_run = run_id.replace("'", "''")
    query_trino(
        f"CREATE OR REPLACE VIEW iceberg.wap_{layer}.current_batch SECURITY INVOKER AS SELECT "
        f"CAST(date_trunc('hour', from_iso8601_timestamp('{escaped_ts}')) "
        "AS timestamp(6) with time zone) AS processing_time, "
        f"'{branch}' AS branch, '{escaped_run}' AS run_id"
    )
    print(f"[om-sync] Pointed {len(tables)} wap_{layer}.* view(s) to branch '{branch}'", flush=True)


def views_changed(om: OpenMetadata, layer: str, tables: list[str]) -> bool:
    """Return True if any wap_<layer> view is missing in OpenMetadata or its columns changed."""
    actual: dict[str, set[str]] = {}
    rows = query_trino(
        "SELECT table_name, column_name FROM iceberg.information_schema.columns "
        f"WHERE table_schema = 'wap_{layer}'"
    )
    for row in rows:
        actual.setdefault(row["table_name"], set()).add(row["column_name"].lower())
    for table in tables:
        entity = om.table(view_fqn(layer, table))
        if entity is None:
            return True
        om_cols = {c["name"].lower() for c in entity.get("columns") or []}
        if om_cols != actual.get(table):
            return True
    return False


def build_wap_trino_ingest_config(om: OpenMetadata) -> dict:
    """Build OpenMetadata Trino ingestion config for wap_* views using HTTPS + Ranger OM account."""
    trino_user = os.environ.get("TRINO_OM_USER", "openmetadata").strip()
    trino_password = os.environ.get("TRINO_OM_PASSWORD", "").strip()
    trino_ca_cert = os.environ.get("TRINO_CA_CERT", "/opt/airflow/certs/trino.crt").strip()
    trino_host_port = os.environ.get("TRINO_HOST_PORT", "trino:8443").strip()

    if not trino_password:
        raise InfraError("TRINO_OM_PASSWORD is not set; required for OpenMetadata Trino ingestion.")

    return {
        "source": {
            "type": "trino",
            "serviceName": SERVICE,
            "serviceConnection": {
                "config": {
                    "type": "Trino",
                    "hostPort": trino_host_port,
                    "username": trino_user,
                    "authType": {"password": trino_password},
                    "catalog": "iceberg",
                    "connectionArguments": {
                        "http_scheme": "https",
                        "verify": trino_ca_cert,
                    },
                }
            },
            "sourceConfig": {
                "config": {
                    "type": "DatabaseMetadata",
                    "includeTables": True,
                    "includeViews": True,
                    "markDeletedTables": False,
                    "schemaFilterPattern": {"includes": ["^wap_silver$", "^wap_gold$"]},
                    "tableFilterPattern": {"excludes": ["^current_batch$"]},
                }
            },
        },
        "sink": {"type": "metadata-rest", "config": {}},
        "workflowConfig": {
            "loggerLevel": "WARN",
            "openMetadataServerConfig": {
                "hostPort": om.api_url,
                "authProvider": "openmetadata",
                "securityConfig": {"jwtToken": om.bot_token},
                "storeServiceConnection": True,
            },
        },
    }


def ingest_views(om: OpenMetadata) -> None:
    """Step 2: Ingest wap_silver and wap_gold views without removing real Iceberg tables."""
    config = build_wap_trino_ingest_config(om)
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "trino_wap.yaml"
        path.touch(mode=0o600)
        path.write_text(yaml.safe_dump(config), encoding="utf-8")
        proc = subprocess.run([OPENMETADATA_CLI, "ingest", "-c", str(path)], check=False)
        if proc.returncode != 0:
            raise InfraError(
                f"OpenMetadata WAP view ingestion failed with exit code {proc.returncode}"
            )


def ensure_tags(om: OpenMetadata) -> None:
    """Ensure DQGate classification and Blocking/Warning tags exist in OpenMetadata."""
    om.call(
        "PUT",
        "/v1/classifications",
        {
            "name": CLASSIFICATION,
            "mutuallyExclusive": True,
            "description": (
                "Severity tags for OpenMetadata WAP publish gate. "
                "Untagged tests default to Blocking."
            ),
        },
    )
    for name, description in (
        ("Blocking", "Pre-publish WAP gate: blocks Iceberg publish on wap_* views when failed; main remains untouched."),
        ("Warning", "Post-publish monitor: runs on real tables after publish; records alerts without blocking."),
    ):
        om.call(
            "PUT",
            "/v1/tags",
            {
                "name": name,
                "classification": CLASSIFICATION,
                "description": description,
            },
        )


def create_test(om: OpenMetadata, spec: TestSpec, target_fqn: str | None = None) -> None:
    fqn = target_fqn or view_fqn(spec.layer, spec.table)
    entity_link = (
        f"<#E::table::{fqn}::columns::{spec.column}>"
        if spec.column
        else f"<#E::table::{fqn}>"
    )
    om.call(
        "POST",
        "/v1/dataQuality/testCases",
        {
            "name": spec.name,
            "entityLink": entity_link,
            "testDefinition": spec.definition,
            "description": spec.description,
            "parameterValues": [
                {"name": k, "value": v} for k, v in spec.parameters.items()
            ],
            "tags": [
                {
                    "tagFQN": BLOCKING_TAG if spec.blocking else WARNING_TAG,
                    "source": "Classification",
                    "labelType": "Manual",
                    "state": "Confirmed",
                }
            ],
        },
    )


def ensure_tests(om: OpenMetadata, layer: str, tables: list[str]) -> None:
    """Step 3: Sync ONLY Blocking contract tests onto wap_<layer> views (preserve UI edits).

    Also prunes legacy ODCS Warning tests that previously lived on wap_<layer> views,
    since Warning monitoring now runs post-publish on real iceberg.<layer>.* tables.
    """
    specs = load_specs(CONTRACTS_DIR, layer)
    created = 0
    pruned = 0
    for table in tables:
        fqn = view_fqn(layer, table)
        if om.table(fqn) is None:
            raise InfraError(f"OpenMetadata still missing view entity {fqn} after ingestion")
        existing_cases = om.test_cases(fqn)
        existing_by_name = {case["name"]: case for case in existing_cases}
        table_specs = specs.get(table, [])
        blocking_specs = [spec for spec in table_specs if spec.blocking]
        warning_names = {spec.name for spec in table_specs if not spec.blocking}

        for warning_name in sorted(warning_names):
            legacy = existing_by_name.get(warning_name)
            if legacy and legacy.get("id"):
                om.delete_test_case(str(legacy["id"]))
                pruned += 1

        for spec in blocking_specs:
            if spec.name not in existing_by_name:
                create_test(om, spec, target_fqn=fqn)
                created += 1
    print(
        f"[om-sync] Layer '{layer}' WAP views: created {created} Blocking test(s), "
        f"pruned {pruned} legacy Warning test(s)",
        flush=True,
    )


def ensure_post_publish_tests(om: OpenMetadata, layer: str, tables: list[str]) -> None:
    """Create missing Warning contract test cases on real iceberg.<layer>.* tables (preserve UI edits)."""
    specs = load_specs(CONTRACTS_DIR, layer)
    created = 0
    for table in tables:
        warning_specs = [spec for spec in specs.get(table, []) if not spec.blocking]
        if not warning_specs:
            continue
        fqn = table_fqn(layer, table)
        if om.table(fqn) is None:
            raise InfraError(
                f"OpenMetadata missing published table entity {fqn}; run Trino metadata ingestion first."
            )
        existing = {case["name"] for case in om.test_cases(fqn)}
        for spec in warning_specs:
            if spec.name not in existing:
                create_test(om, spec, target_fqn=fqn)
                created += 1
    print(
        f"[om-sync] Layer '{layer}' main tables: created {created} missing Warning test(s)",
        flush=True,
    )


def sync(
    om: OpenMetadata,
    layer: str,
    tables: list[str],
    branch: str,
    processing_time: str,
    run_id: str,
) -> None:
    point_views(layer, tables, branch, processing_time, run_id)
    if views_changed(om, layer, tables):
        ingest_views(om)
    ensure_tags(om)
    ensure_tests(om, layer, tables)


def resolve_tables(layer: str, requested_tables: str | None = None) -> list[str]:
    """Return ordered target tables for a layer, optionally filtered by --tables."""
    contract_tables = list(load_specs(CONTRACTS_DIR, layer))
    if requested_tables is None:
        return contract_tables
    requested = [name.strip() for name in requested_tables.split(",") if name.strip()]
    if not requested:
        raise InfraError(
            f"--tables was provided for layer '{layer}' but contained no table names."
        )
    unknown = [name for name in requested if name not in contract_tables]
    if unknown:
        raise InfraError(
            f"Requested table(s) {unknown} have no ODCS contract in layer '{layer}' "
            f"(available: {contract_tables})."
        )
    return list(dict.fromkeys(requested))


def parse_args(description: str) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--layer", required=True, choices=["silver", "gold"])
    parser.add_argument("--branch", required=True)
    parser.add_argument("--processing-time", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--tables",
        default=None,
        help="Optional comma-separated subset of tables in the layer to sync/audit.",
    )
    parser.add_argument("--report-path", type=Path, default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args(__doc__ or "")
    sync(
        OpenMetadata(),
        args.layer,
        resolve_tables(args.layer, args.tables),
        args.branch,
        args.processing_time,
        args.run_id,
    )
