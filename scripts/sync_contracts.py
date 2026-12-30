#!/usr/bin/env python3
"""Validate ODCS v3.2.0 contracts and sync Gold dbt model contracts from Git.

Single Source of Truth workflow:
  contracts/gold/*.odcs.yaml  --->  dbt/models/gold/_gold__models.yml

Usage:
  python scripts/sync_contracts.py --validate
  python scripts/sync_contracts.py --sync-dbt
  python scripts/sync_contracts.py --validate --check
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONTRACTS_DIR = REPO_ROOT / "contracts"
DEFAULT_GOLD_MODELS_YML = REPO_ROOT / "dbt" / "models" / "gold" / "_gold__models.yml"

VALID_LOGICAL_TYPES = frozenset(
    {"string", "date", "timestamp", "time", "number", "integer", "object", "array", "boolean"}
)
VALID_STATUSES = frozenset({"proposed", "draft", "active", "deprecated", "retired"})
GOLD_MODEL_ORDER = (
    "dim_date",
    "dim_customer",
    "dim_product",
    "fact_sales",
    "fact_product_sales",
)


def _custom_props_map(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        str(entry["property"]): entry.get("value")
        for entry in (raw.get("customProperties") or [])
        if isinstance(entry, dict) and "property" in entry
    }


def load_all_contracts(contracts_dir: Path = DEFAULT_CONTRACTS_DIR) -> list[tuple[Path, dict[str, Any]]]:
    """Load all *.odcs.yaml files under contracts_dir in deterministic sorted order."""
    paths = sorted(contracts_dir.rglob("*.odcs.yaml"))
    loaded: list[tuple[Path, dict[str, Any]]] = []
    for path in paths:
        with path.open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
        if not isinstance(data, dict):
            raise ValueError(f"{path}: expected YAML mapping at root.")
        loaded.append((path, data))
    return loaded


def validate_contract(path: Path, raw: dict[str, Any]) -> list[str]:
    """Validate core ODCS v3.2.0 structural requirements without requiring external binaries."""
    errors: list[str] = []

    api_version = str(raw.get("apiVersion", ""))
    if not api_version.startswith("v3."):
        errors.append(f"{path}: apiVersion must start with 'v3.' (got {api_version!r}).")

    if raw.get("kind") != "DataContract":
        errors.append(f"{path}: kind must be 'DataContract' (got {raw.get('kind')!r}).")

    for req_field in ("id", "name", "version", "status"):
        if not raw.get(req_field):
            errors.append(f"{path}: missing required root field '{req_field}'.")

    status = str(raw.get("status", ""))
    if status and status not in VALID_STATUSES:
        errors.append(f"{path}: invalid status {status!r}; expected one of {sorted(VALID_STATUSES)}.")

    schemas = raw.get("schema")
    if not isinstance(schemas, list) or not schemas:
        errors.append(f"{path}: 'schema' must be a non-empty list.")
        return errors

    for table_obj in schemas:
        if not isinstance(table_obj, dict) or not table_obj.get("name"):
            errors.append(f"{path}: every schema entry must have a 'name'.")
            continue
        props = table_obj.get("properties")
        if not isinstance(props, list) or not props:
            errors.append(f"{path}: schema '{table_obj['name']}' must define non-empty 'properties'.")
            continue
        seen_cols: set[str] = set()
        for prop in props:
            col_name = prop.get("name") if isinstance(prop, dict) else None
            if not col_name:
                errors.append(f"{path}: property missing 'name' in schema '{table_obj['name']}'.")
                continue
            if col_name in seen_cols:
                errors.append(f"{path}: duplicate column '{col_name}' in schema '{table_obj['name']}'.")
            seen_cols.add(col_name)

            ltype = prop.get("logicalType")
            if ltype not in VALID_LOGICAL_TYPES:
                errors.append(
                    f"{path}: column '{col_name}' has invalid logicalType {ltype!r}."
                )
            if not prop.get("physicalType"):
                errors.append(f"{path}: column '{col_name}' missing 'physicalType'.")

        for idx, rule in enumerate(table_obj.get("quality") or []):
            if not isinstance(rule, dict):
                errors.append(f"{path}: quality[{idx}] must be a mapping.")
                continue
            rule_name = str(rule.get("name") or "").strip()
            if not rule_name:
                errors.append(f"{path}: quality[{idx}] missing 'name'.")
            if rule.get("type") != "sql":
                errors.append(f"{path}: quality '{rule_name or idx}' must have type='sql' (got {rule.get('type')!r}).")
            if not str(rule.get("query") or "").strip():
                errors.append(f"{path}: quality '{rule_name or idx}' missing inline 'query'.")
            if rule.get("severity") not in {"error", "warning"}:
                errors.append(f"{path}: quality '{rule_name or idx}' has invalid severity {rule.get('severity')!r}.")

    return errors


def _build_dbt_model_entry(raw: dict[str, Any]) -> dict[str, Any]:
    """Convert one Gold ODCS v3.2.0 contract into a dbt schema.yml model definition."""
    table_obj = (raw.get("schema") or [{}])[0]
    custom = _custom_props_map(raw)
    enforced = bool(custom.get("dbt_contract_enforced", False))

    model_entry: dict[str, Any] = {
        "name": str(table_obj["name"]),
    }
    if table_obj.get("description"):
        model_entry["description"] = str(table_obj["description"]).strip()

    model_entry["config"] = {
        "contract": {
            "enforced": enforced,
        }
    }

    columns: list[dict[str, Any]] = []
    for prop in table_obj.get("properties") or []:
        col: dict[str, Any] = {
            "name": str(prop["name"]),
            "data_type": str(prop["physicalType"]),
        }
        if prop.get("description"):
            col["description"] = str(prop["description"]).strip()

        columns.append(col)

    model_entry["columns"] = columns
    return model_entry


def render_gold_models_yml(contracts_dir: Path = DEFAULT_CONTRACTS_DIR) -> str:
    """Render dbt/models/gold/_gold__models.yml deterministically from contracts/gold/*.odcs.yaml."""
    gold_dir = contracts_dir / "gold"
    raw_by_name: dict[str, dict[str, Any]] = {}
    for path in sorted(gold_dir.glob("*.odcs.yaml")):
        with path.open("r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh)
        if not isinstance(raw, dict):
            continue
        table_name = str((raw.get("schema") or [{}])[0].get("name") or path.stem.replace(".odcs", ""))
        raw_by_name[table_name] = raw

    ordered_names = [n for n in GOLD_MODEL_ORDER if n in raw_by_name] + [
        n for n in sorted(raw_by_name) if n not in GOLD_MODEL_ORDER
    ]
    models = [_build_dbt_model_entry(raw_by_name[name]) for name in ordered_names]

    payload = {
        "version": 2,
        "models": models,
    }
    header = (
        "# AUTO-GENERATED FROM contracts/gold/*.odcs.yaml BY scripts/sync_contracts.py\n"
        "# Edit the ODCS v3.2.0 contracts in contracts/gold/ and re-run:\n"
        "#   python scripts/sync_contracts.py --sync-dbt\n"
        "# No dbt tests here: every data quality rule executes in OpenMetadata (openmetadata/test_catalog.py).\n\n"
    )
    body = yaml.safe_dump(
        payload,
        sort_keys=False,
        allow_unicode=True,
        width=120,
    )
    return header + body


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate ODCS contracts and sync Gold dbt YAML.")
    parser.add_argument("--contracts-dir", type=Path, default=DEFAULT_CONTRACTS_DIR)
    parser.add_argument("--gold-models-yml", type=Path, default=DEFAULT_GOLD_MODELS_YML)
    parser.add_argument("--validate", action="store_true", help="Validate all *.odcs.yaml contracts.")
    parser.add_argument("--sync-dbt", action="store_true", help="Write dbt/models/gold/_gold__models.yml from Gold ODCS.")
    parser.add_argument("--check", action="store_true", help="Fail if _gold__models.yml differs from Gold ODCS.")
    args = parser.parse_args(argv)

    if not (args.validate or args.sync_dbt or args.check):
        args.validate = True

    contracts = load_all_contracts(args.contracts_dir)
    if not contracts:
        print(f"ERROR: No *.odcs.yaml contracts found in {args.contracts_dir}", file=sys.stderr)
        return 1

    if args.validate:
        all_errors: list[str] = []
        for path, raw in contracts:
            all_errors.extend(validate_contract(path, raw))
        if all_errors:
            print("Contract validation FAILED:", file=sys.stderr)
            for err in all_errors:
                print(f"  - {err}", file=sys.stderr)
            return 1
        print(f"Validated {len(contracts)} ODCS v3.2.0 contract(s) in {args.contracts_dir}.")

    rendered = render_gold_models_yml(args.contracts_dir)

    if args.sync_dbt:
        args.gold_models_yml.write_text(rendered, encoding="utf-8", newline="\n")
        print(f"Synced {args.gold_models_yml} from {args.contracts_dir / 'gold'}.")

    if args.check:
        current = (
            args.gold_models_yml.read_text(encoding="utf-8").replace("\r\n", "\n")
            if args.gold_models_yml.exists()
            else ""
        )
        if current != rendered:
            print(
                f"ERROR: {args.gold_models_yml} is out of sync with {args.contracts_dir / 'gold'}.\n"
                "Run: python scripts/sync_contracts.py --sync-dbt",
                file=sys.stderr,
            )
            return 1
        print(f"Verified {args.gold_models_yml} matches Gold ODCS contracts.")

    return 0


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")
    sys.exit(main())
