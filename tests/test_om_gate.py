"""Unit tests for the fail-closed OpenMetadata WAP DQ gate and HTTPS Trino/Ranger sync."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
for extra_path in (ROOT / "openmetadata", ROOT / "airflow" / "dags", ROOT / "scripts"):
    path_str = str(extra_path)
    if path_str not in sys.path:
        sys.path.insert(0, path_str)

import init_openmetadata_warning_pipeline  # noqa: E402
from om_client import InfraError, OpenMetadata, view_fqn  # noqa: E402
from om_gate import DQ_FAILED, INCONCLUSIVE, PASSED, judge  # noqa: E402
from om_sync import (  # noqa: E402
    build_wap_trino_ingest_config,
    ensure_post_publish_tests,
    ensure_tests,
    resolve_tables,
)
from test_catalog import (  # noqa: E402
    load_blocking_specs,
    load_specs,
    load_warning_specs,
)
from utils.wap_branches import pending_branches  # noqa: E402

START = 1_000


def _case(name="t", status="Success", timestamp=START, tag="DQGate.Blocking"):
    result = (
        {"testCaseStatus": status, "timestamp": timestamp, "result": "details"}
        if status
        else None
    )
    return {
        "name": name,
        "tags": [{"tagFQN": tag}] if tag else [],
        "testCaseResult": result,
    }


def _code(*cases):
    return judge({"table_a": list(cases)}, START).exit_code


def test_all_blocking_pass() -> None:
    assert _code(_case("a"), _case("b")) == PASSED


def test_blocking_failure_stops_publish() -> None:
    assert _code(_case("a"), _case("b", "Failed")) == DQ_FAILED


def test_warning_failure_still_publishes() -> None:
    verdict = judge(
        {"table_a": [_case("a"), _case("b", "Failed", tag="DQGate.Warning")]},
        START,
    )
    assert verdict.exit_code == PASSED
    assert len(verdict.warned) == 1


def test_untagged_test_from_ui_is_blocking() -> None:
    assert _code(_case("a"), _case("b", "Failed", tag=None)) == DQ_FAILED


@pytest.mark.parametrize(
    "bad",
    [
        _case("b", status=None),
        _case("b", timestamp=START - 1),
        _case("b", "Aborted"),
        _case("b", "Queued"),
    ],
)
def test_unknown_or_stale_result_never_publishes(bad) -> None:
    assert _code(_case("a"), bad) == INCONCLUSIVE


def test_table_without_blocking_test_never_publishes() -> None:
    assert judge({"ok": [_case()], "empty": []}, START).exit_code == INCONCLUSIVE
    assert _code(_case(tag="DQGate.Warning")) == INCONCLUSIVE


def test_no_tables_never_publishes() -> None:
    assert judge({}, START).exit_code == INCONCLUSIVE


@pytest.mark.parametrize(
    ("layer", "expected_blocking", "expected_warning"),
    [("silver", 30, 3), ("gold", 39, 5)],
)
def test_specs_split_blocking_wap_vs_warning_main(
    layer: str, expected_blocking: int, expected_warning: int
) -> None:
    assert not (ROOT / "openmetadata" / "tests").exists()
    specs = load_specs(ROOT / "contracts", layer)
    blocking = load_blocking_specs(ROOT / "contracts", layer)
    warning = load_warning_specs(ROOT / "contracts", layer)

    assert len(specs) == 5
    assert sum(len(tests) for tests in blocking.values()) == expected_blocking
    assert sum(len(tests) for tests in warning.values()) == expected_warning
    assert sum(len(tests) for tests in specs.values()) == expected_blocking + expected_warning

    for table, tests in specs.items():
        assert any(t.blocking for t in tests), table
        assert len({t.name for t in tests}) == len(tests), table
        for spec in tests:
            sql = spec.parameters.get("sqlExpression", "")
            if spec.blocking:
                assert "iceberg.silver." not in sql and "iceberg.gold." not in sql, (
                    f"Blocking test {spec.name} reads main directly instead of iceberg.wap_{layer}.*"
                )
            else:
                assert f"iceberg.{layer}." in sql, (
                    f"Warning test {spec.name} must read published table iceberg.{layer}.*"
                )
                sql_without_batch_ref = sql.replace(f"iceberg.wap_{layer}.current_batch", "")
                assert f"iceberg.wap_{layer}." not in sql_without_batch_ref, (
                    f"Warning test {spec.name} must not read WAP data views iceberg.wap_{layer}.*"
                )


def test_ensure_tests_syncs_only_blocking_and_prunes_legacy_warnings(monkeypatch) -> None:
    """WAP sync creates only Blocking tests on wap_* views and removes legacy ODCS Warning tests."""
    created_calls: list[dict] = []
    deleted_ids: list[str] = []

    class FakeOM:
        def table(self, fqn: str) -> dict:
            return {"id": f"id-{fqn}"}

        def test_cases(self, fqn: str) -> list[dict]:
            if fqn.endswith(".res_partner"):
                return [
                    {"id": "warn-1", "name": "assert_res_partner_email_completeness"},
                    {"id": "warn-2", "name": "assert_res_partner_phone_format"},
                    {"id": "custom-ui", "name": "custom_ui_check"},
                ]
            return []

        def delete_test_case(self, test_case_id: str) -> None:
            deleted_ids.append(test_case_id)

        def call(self, method: str, path: str, body=None, **_kwargs):
            created_calls.append({"method": method, "path": path, "body": body})
            return {}

    monkeypatch.setattr("om_sync.CONTRACTS_DIR", ROOT / "contracts")
    ensure_tests(FakeOM(), "silver", ["res_partner"])

    assert sorted(deleted_ids) == ["warn-1", "warn-2"]
    created_names = {c["body"]["name"] for c in created_calls}
    assert "assert_res_partner_email_completeness" not in created_names
    assert "assert_res_partner_phone_format" not in created_names
    assert len(created_names) == 5
    assert all(
        f"<#E::table::{view_fqn('silver', 'res_partner')}" in c["body"]["entityLink"]
        for c in created_calls
    )


def test_ensure_post_publish_tests_creates_only_warnings_on_main_tables(monkeypatch) -> None:
    created_calls: list[dict] = []

    class FakeOM:
        def table(self, fqn: str) -> dict:
            return {"id": f"id-{fqn}"}

        def test_cases(self, fqn: str) -> list[dict]:
            return []

        def call(self, method: str, path: str, body=None, **_kwargs):
            created_calls.append({"method": method, "path": path, "body": body})
            return {}

    monkeypatch.setattr("om_sync.CONTRACTS_DIR", ROOT / "contracts")
    ensure_post_publish_tests(
        FakeOM(),
        "gold",
        ["dim_date", "dim_customer", "dim_product", "fact_sales", "fact_product_sales"],
    )

    assert len(created_calls) == 5
    for call in created_calls:
        body = call["body"]
        assert body["tags"][0]["tagFQN"] == "DQGate.Warning"
        assert ".iceberg.gold." in body["entityLink"]
        assert ".wap_gold." not in body["entityLink"]


def test_warning_per_table_pipelines_initializer() -> None:
    assert init_openmetadata_warning_pipeline.main(["--dry-run"]) == 0

    targets = init_openmetadata_warning_pipeline.list_warning_tables(ROOT / "contracts")
    assert [(layer, table) for layer, table, _ in targets] == [
        ("silver", "res_partner"),
        ("silver", "sale_order"),
        ("gold", "dim_customer"),
        ("gold", "dim_product"),
        ("gold", "fact_product_sales"),
        ("gold", "fact_sales"),
    ]
    assert sum(len(names) for _, _, names in targets) == 8

    pipe_payload = init_openmetadata_warning_pipeline.build_table_test_suite_pipeline_payload(
        layer="gold",
        table="dim_customer",
        test_suite_id="suite-uuid-cust",
    )
    assert pipe_payload["name"] == "gold_dim_customer_dq_pipeline"
    assert pipe_payload["pipelineType"] == "TestSuite"
    assert pipe_payload["service"] == {"id": "suite-uuid-cust", "type": "testSuite"}
    assert pipe_payload["sourceConfig"] == {
        "config": {
            "type": "TestSuite",
            "entityFullyQualifiedName": "lakehouse_trino.iceberg.gold.dim_customer",
        }
    }
    assert "scheduleInterval" not in pipe_payload["airflowConfig"]
    assert pipe_payload["airflowConfig"]["pausePipeline"] is False

    scheduled_payload = init_openmetadata_warning_pipeline.build_table_test_suite_pipeline_payload(
        layer="gold",
        table="dim_customer",
        test_suite_id="suite-uuid-cust",
        schedule="27 * * * *",
    )
    assert scheduled_payload["airflowConfig"]["scheduleInterval"] == "27 * * * *"

    calls: list[tuple[str, str, dict | None]] = []

    class FakeOM:
        def table(self, fqn: str) -> dict:
            return {"id": f"tbl-{fqn}", "testSuite": {"id": f"ts-{fqn}"}}

        def test_cases(self, fqn: str) -> list[dict]:
            table_name = fqn.rsplit(".", 1)[-1]
            layer = fqn.rsplit(".", 2)[-2]
            specs = load_warning_specs(ROOT / "contracts", layer).get(table_name, [])
            return [{"id": f"tc-{table_name}-{s.name}", "name": s.name} for s in specs]

        def call(self, method: str, path: str, body=None, **_kwargs):
            calls.append((method, path, body))
            if path == "/v1/services/ingestionPipelines" and body is not None:
                return {"id": f"pipe-{body['name']}"}
            return {}

    results = init_openmetadata_warning_pipeline.setup_warning_pipelines(
        om=FakeOM(),
        contracts_dir=ROOT / "contracts",
        deploy=True,
        trigger=False,
    )
    assert len(results) == 6
    assert sum(r["test_count"] for r in results) == 8
    deployed = [c[1] for c in calls if c[1].startswith("/v1/services/ingestionPipelines/deploy/")]
    assert len(deployed) == 6


def test_wap_trino_ingest_config_uses_https_and_preserves_real_tables(monkeypatch) -> None:
    monkeypatch.setenv("TRINO_OM_USER", "openmetadata")
    monkeypatch.setenv("TRINO_OM_PASSWORD", "test-om-secret")
    monkeypatch.setenv("TRINO_CA_CERT", "/opt/airflow/certs/trino.crt")

    om = OpenMetadata(api_url="http://openmetadata-server:8585/api", jwt_token="fake-jwt")
    cfg = build_wap_trino_ingest_config(om)

    conn = cfg["source"]["serviceConnection"]["config"]
    assert conn["hostPort"] == "trino:8443"
    assert conn["username"] == "openmetadata"
    assert conn["authType"]["password"] == "test-om-secret"
    assert conn["connectionArguments"]["http_scheme"] == "https"
    assert conn["connectionArguments"]["verify"] == "/opt/airflow/certs/trino.crt"

    src_cfg = cfg["source"]["sourceConfig"]["config"]
    assert src_cfg["includeViews"] is True
    assert src_cfg["markDeletedTables"] is False
    assert src_cfg["schemaFilterPattern"]["includes"] == ["^wap_silver$", "^wap_gold$"]
    assert "^current_batch$" in src_cfg["tableFilterPattern"]["excludes"]


def test_pending_branches_detects_unmerged_audit_branches() -> None:
    refs = [
        {"name": "main", "snapshot_id": 100},
        {"name": "audit_published", "snapshot_id": 100},
        {"name": "audit_failed_run", "snapshot_id": 200},
        {"name": "other_branch", "snapshot_id": 300},
    ]
    assert pending_branches(refs) == {"audit_failed_run"}


def test_resolve_tables_filters_subset_and_fails_closed_on_unknown(monkeypatch) -> None:
    monkeypatch.setattr("om_sync.CONTRACTS_DIR", ROOT / "contracts")
    all_silver = resolve_tables("silver")
    assert len(all_silver) == 5
    assert resolve_tables("silver", "sale_order, res_partner, sale_order") == [
        "sale_order",
        "res_partner",
    ]
    with pytest.raises(InfraError):
        resolve_tables("silver", "test")
    with pytest.raises(InfraError):
        resolve_tables("silver", "   ")

    test_dag = (ROOT / "airflow" / "dags" / "load_odoo_test.py").read_text(encoding="utf-8")
    wap_tg = (ROOT / "airflow" / "dags" / "task_groups" / "dbt_wap.py").read_text(encoding="utf-8")
    assert "enable_om_audit=False" in test_dag
    assert "--tables" in wap_tg
