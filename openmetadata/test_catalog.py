"""Read ODCS v3.2.0 contracts and derive OpenMetadata Data Quality test specs.

contracts/<layer>/<table>.odcs.yaml is the Single Source of Truth for contract-backed tests:
  - Pre-publish WAP Gate (Blocking -> iceberg.wap_<layer>.* via om_gate.py):
      required: true           -> columnValuesToBeNotNull (Blocking)
      unique: true             -> columnValuesToBeUnique  (Blocking)
      composite primaryKey     -> tableCustomSQLQuery uniqueness check (Blocking)
      relationships            -> tableCustomSQLQuery FK existence check (Blocking)
      quality[] (severity=error)   -> inline Trino SQL query on wap_<layer>.* (Blocking)
  - Post-publish Monitoring (Warning -> iceberg.<layer>.* via OpenMetadata TestSuite pipeline):
      quality[] (severity=warning) -> inline Trino SQL query on main tables (Warning)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml


@dataclass(frozen=True)
class TestSpec:
    layer: str
    table: str
    name: str
    definition: str
    blocking: bool
    description: str
    column: str | None = None
    parameters: dict = field(default_factory=dict)


def _sql_test(
    layer: str,
    table: str,
    name: str,
    sql: str,
    blocking: bool,
    description: str,
    threshold: int = 0,
) -> TestSpec:
    """Custom SQL test: returned row count must equal threshold (default 0 rows = pass)."""
    return TestSpec(
        layer,
        table,
        name,
        "tableCustomSQLQuery",
        blocking,
        description,
        parameters={
            "sqlExpression": sql.strip(),
            "strategy": "ROWS",
            "operator": "==",
            "threshold": str(threshold),
        },
    )


def load_table_specs(contract: dict, layer: str) -> list[TestSpec]:
    schema = contract["schema"][0]
    table = schema["name"]
    specs: list[TestSpec] = []
    view = f"iceberg.wap_{layer}.{table}"

    for prop in schema["properties"]:
        column = prop["name"]
        if prop.get("required"):
            specs.append(
                TestSpec(
                    layer,
                    table,
                    f"{table}_{column}_not_null",
                    "columnValuesToBeNotNull",
                    True,
                    f"{column} must not be null.",
                    column,
                )
            )
        if prop.get("unique"):
            specs.append(
                TestSpec(
                    layer,
                    table,
                    f"{table}_{column}_unique",
                    "columnValuesToBeUnique",
                    True,
                    f"{column} must be unique.",
                    column,
                )
            )
        for relation in prop.get("relationships") or []:
            parent, parent_column = relation["to"].split(".")
            sql = (
                f"SELECT c.{column} FROM {view} c\n"
                f"LEFT JOIN iceberg.wap_{layer}.{parent} p ON p.{parent_column} = c.{column}\n"
                f"WHERE c.{column} IS NOT NULL AND p.{parent_column} IS NULL"
            )
            specs.append(
                _sql_test(
                    layer,
                    table,
                    f"{table}_{column}_fk_{parent}",
                    sql,
                    True,
                    f"{column} must reference an existing {parent}.{parent_column}.",
                )
            )

    keys = [p["name"] for p in schema["properties"] if p.get("primaryKey")]
    if len(keys) > 1:
        columns = ", ".join(keys)
        sql = (
            f"SELECT {columns}, count(*) AS duplicate_count FROM {view}\n"
            f"GROUP BY {columns} HAVING count(*) > 1"
        )
        specs.append(
            _sql_test(
                layer,
                table,
                f"{table}_primary_key_unique",
                sql,
                True,
                f"Composite primary key ({columns}) must be unique.",
            )
        )

    for rule in schema.get("quality") or []:
        name = str(rule.get("name") or rule.get("implementation") or "").strip()
        sql = str(rule.get("query") or "").strip()
        if not name or not sql:
            raise ValueError(
                f"Quality rule on {layer}.{table} must define non-empty 'name' and inline 'query': {rule!r}"
            )
        threshold = int(rule.get("mustBe", 0))
        specs.append(
            _sql_test(
                layer,
                table,
                name,
                sql,
                rule["severity"] == "error",
                rule["description"],
                threshold=threshold,
            )
        )
    return specs


def load_specs(contracts_dir: Path, layer: str) -> dict[str, list[TestSpec]]:
    """Return {table_name: [TestSpec, ...]} for all contracts in a layer."""
    result: dict[str, list[TestSpec]] = {}
    for path in sorted((Path(contracts_dir) / layer).glob("*.odcs.yaml")):
        contract = yaml.safe_load(path.read_text(encoding="utf-8"))
        result[contract["schema"][0]["name"]] = load_table_specs(contract, layer)
    return result


def load_blocking_specs(contracts_dir: Path, layer: str) -> dict[str, list[TestSpec]]:
    """Return only pre-publish Blocking specs per table (executed on wap_<layer>.* views)."""
    return {
        table: [spec for spec in specs if spec.blocking]
        for table, specs in load_specs(contracts_dir, layer).items()
    }


def load_warning_specs(contracts_dir: Path, layer: str) -> dict[str, list[TestSpec]]:
    """Return only post-publish Warning specs per table (executed on real <layer>.* tables)."""
    return {
        table: [spec for spec in specs if not spec.blocking]
        for table, specs in load_specs(contracts_dir, layer).items()
    }
