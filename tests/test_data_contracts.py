from __future__ import annotations

import json
import sys
from datetime import timedelta
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
CONTRACTS_DIR = REPO_ROOT / "contracts"

# Make repo modules importable for host-side unit tests.
for extra_path in (
    REPO_ROOT,
    REPO_ROOT / "spark" / "jobs",
    REPO_ROOT / "airflow" / "dags",
    REPO_ROOT / "scripts",
):
    path_str = str(extra_path)
    if path_str not in sys.path:
        sys.path.insert(0, path_str)

import init_ranger  # noqa: E402
import sync_contracts  # noqa: E402
from common.schema_contract import (  # noqa: E402
    _check_pinned_columns,
    _diff_schemas,
    load_bronze_contract,
)
from utils.contracts import load_contract_sla  # noqa: E402


EXPECTED_BRONZE_TABLES = {
    "sale_order",
    "sale_order_line",
    "res_partner",
    "product_product",
    "product_template",
    "test",
}
EXPECTED_SILVER_TABLES = {
    "sale_order",
    "sale_order_line",
    "res_partner",
    "product_product",
    "product_template",
}
EXPECTED_GOLD_TABLES = {
    "dim_date",
    "dim_customer",
    "dim_product",
    "fact_sales",
    "fact_product_sales",
}


def test_all_odcs_contracts_exist_and_validate() -> None:
    contracts = sync_contracts.load_all_contracts(CONTRACTS_DIR)
    assert len(contracts) == 16

    by_layer = {
        layer: {p.name.removesuffix(".odcs.yaml") for p in (CONTRACTS_DIR / layer).glob("*.odcs.yaml")}
        for layer in ("bronze", "silver", "gold")
    }
    assert by_layer["bronze"] == EXPECTED_BRONZE_TABLES
    assert by_layer["silver"] == EXPECTED_SILVER_TABLES
    assert by_layer["gold"] == EXPECTED_GOLD_TABLES

    errors: list[str] = []
    for path, raw in contracts:
        errors.extend(sync_contracts.validate_contract(path, raw))
        for prop in raw["schema"][0]["properties"]:
            assert (prop.get("businessName") or "").strip(), f"{path}: {prop['name']} missing businessName"
            assert (prop.get("description") or "").strip(), f"{path}: {prop['name']} missing description"
    assert errors == []


def test_gold_dbt_models_yml_in_sync_with_odcs() -> None:
    rc = sync_contracts.main(["--validate", "--check"])
    assert rc == 0

    gold_yml = yaml.safe_load(
        (REPO_ROOT / "dbt" / "models" / "gold" / "_gold__models.yml").read_text(encoding="utf-8")
    )
    models_by_name = {m["name"]: m for m in gold_yml["models"]}
    assert set(models_by_name) == EXPECTED_GOLD_TABLES

    for enforced_model in ("dim_date", "dim_customer", "fact_sales", "fact_product_sales"):
        assert models_by_name[enforced_model]["config"]["contract"]["enforced"] is True
        sql_text = (REPO_ROOT / "dbt" / "models" / "gold" / f"{enforced_model}.sql").read_text(
            encoding="utf-8"
        )
        assert "on_schema_change='fail'" in sql_text

    # No dbt tests in _gold__models.yml: all DQ rules run in OpenMetadata
    for model in gold_yml["models"]:
        for col in model.get("columns") or []:
            assert "tests" not in col and "data_tests" not in col

    # dim_product emits transient _is_deleted column in incremental branch for merge_with_delete.sql
    assert models_by_name["dim_product"]["config"]["contract"]["enforced"] is False
    dim_product_sql = (REPO_ROOT / "dbt" / "models" / "gold" / "dim_product.sql").read_text(
        encoding="utf-8"
    )
    assert "on_schema_change='ignore'" in dim_product_sql


@pytest.mark.parametrize("table_name", sorted(EXPECTED_BRONZE_TABLES))
def test_spark_load_bronze_contract_from_odcs(table_name: str) -> None:
    contract = load_bronze_contract(
        f"iceberg.bronze.{table_name}",
        contracts_dir=CONTRACTS_DIR / "bronze",
    )
    assert contract is not None
    assert contract.table == table_name
    assert contract.version == "1.1.0"
    assert contract.columns == "evolve"
    assert contract.data_type == "freeze"
    assert contract.missing_columns == "freeze"
    assert contract.quarantine is True
    assert "id" in contract.pinned_columns
    assert "write_date" in contract.pinned_columns
    assert "_processing_time" not in contract.pinned_columns
    assert "_ingestion_ts" not in contract.pinned_columns
    assert "_ingestion_run_id" not in contract.pinned_columns


def test_spark_pinned_column_and_diff_checks() -> None:
    contract = load_bronze_contract("iceberg.bronze.sale_order", contracts_dir=CONTRACTS_DIR / "bronze")
    assert contract is not None

    incoming_ok = dict(contract.pinned_columns)
    incoming_ok["extra_col"] = "string"
    violations, _ = _check_pinned_columns(incoming_ok, contract)
    assert violations == []

    diff = _diff_schemas(incoming_ok, contract.pinned_columns)
    assert diff.new_columns == {"extra_col": "string"}
    assert diff.missing_columns == {}
    assert diff.type_mismatches == {}

    incoming_bad = dict(contract.pinned_columns)
    incoming_bad["amount_total"] = "string"
    del incoming_bad["partner_id"]
    violations_bad, violated_cols = _check_pinned_columns(incoming_bad, contract)
    assert len(violations_bad) == 2
    assert violated_cols == {"amount_total", "partner_id"}


def test_simulator_loads_odcs_bronze_contract() -> None:
    try:
        from simulator.db_client import load_bronze_odcs_contract
    except ModuleNotFoundError as exc:
        pytest.skip(f"Optional simulator runtime dependency not installed on host: {exc}")

    loaded = load_bronze_odcs_contract(CONTRACTS_DIR / "bronze", "sale_order")
    assert loaded is not None
    assert loaded["table"] == "sale_order"
    assert loaded["version"] == "1.1.0"
    assert loaded["columns"] == "evolve"
    assert loaded["pinned_columns"]["id"] == "int"
    assert loaded["pinned_columns"]["amount_total"] == "decimal(38,18)"


def test_airflow_contract_sla_reader() -> None:
    gold_sla = load_contract_sla("gold", "fact_sales", contracts_root=CONTRACTS_DIR)
    assert gold_sla.budget == timedelta(minutes=30)
    assert gold_sla.latency_minutes == 75
    assert "75m freshness SLO" in gold_sla.slo_name
    assert gold_sla.contract_path == CONTRACTS_DIR / "gold" / "fact_sales.odcs.yaml"

    fallback_sla = load_contract_sla("gold", "nonexistent_table", contracts_root=CONTRACTS_DIR)
    assert fallback_sla.budget == timedelta(minutes=30)
    assert fallback_sla.contract_path is None


def test_ranger_pii_tags_extracted_from_odcs_without_hardcoded_duplicates() -> None:
    ranger_cfg = json.loads(
        (REPO_ROOT / "infrastructure" / "ranger" / "ranger_config.json").read_text(encoding="utf-8")
    )
    assert ranger_cfg["tags"]["tagged_columns"] == []

    valid_tags = {t["name"] for t in ranger_cfg["tags"]["definitions"]}
    bindings = init_ranger.collect_tagged_columns_from_contracts(CONTRACTS_DIR, valid_tags)
    extracted = {
        (b["tag"], b["catalog"], b["schema"], b["table"], b["column"]) for b in bindings
    }
    assert extracted == {
        ("PII_Hash", "iceberg", "silver", "res_partner", "email"),
        ("PII_Hash", "iceberg", "silver", "res_partner", "email_normalized"),
        ("PII_ShowLast4", "iceberg", "silver", "res_partner", "phone"),
        ("PII_ShowLast4", "iceberg", "silver", "res_partner", "phone_sanitized"),
        ("PII_Hash", "iceberg", "gold", "dim_customer", "email"),
        ("PII_ShowLast4", "iceberg", "gold", "dim_customer", "phone"),
    }


def test_legacy_contract_json_and_junk_files_removed() -> None:
    assert not (REPO_ROOT / "spark" / "jobs" / "contracts").exists()
    assert not (REPO_ROOT / "grep.exe.stackdump").exists()
    assert not (REPO_ROOT / "update_simulator.py").exists()
