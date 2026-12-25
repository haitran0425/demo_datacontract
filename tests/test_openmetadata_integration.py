from __future__ import annotations

import json
import sys
from pathlib import Path
from unittest.mock import MagicMock

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
CONTRACTS_DIR = REPO_ROOT / "contracts"
OM_CONFIG_DIR = REPO_ROOT / "infrastructure" / "openmetadata"

for extra_path in (REPO_ROOT / "scripts", REPO_ROOT / "airflow" / "dags"):
    path_str = str(extra_path)
    if path_str not in sys.path:
        sys.path.insert(0, path_str)

import init_openmetadata_alerts  # noqa: E402
import sync_odcs_to_openmetadata  # noqa: E402


def test_openmetadata_compose_is_lean_and_tuned_for_16gb_host() -> None:
    compose = yaml.safe_load(
        (REPO_ROOT / "compose" / "openmetadata_compose.yml").read_text(encoding="utf-8")
    )
    services = compose["services"]
    assert set(services) == {
        "openmetadata-db",
        "openmetadata-opensearch",
        "openmetadata-server",
    }
    assert services["openmetadata-db"]["mem_limit"] == "256m"
    assert services["openmetadata-opensearch"]["mem_limit"] == "896m"
    assert services["openmetadata-server"]["mem_limit"] == "1536m"

    server_env = services["openmetadata-server"]["environment"]
    assert services["openmetadata-server"]["image"] == "openmetadata/server:${OPENMETADATA_VERSION:-2.1.2}"
    assert server_env["DB_SCHEME"] == "postgresql"
    assert server_env["SEARCH_TYPE"] == "opensearch"
    assert server_env["PIPELINE_SERVICE_CLIENT_ENABLED"] == "true"
    assert server_env["PIPELINE_SERVICE_CLIENT_ENDPOINT"] == "http://airflow-api-server:8080"
    assert server_env["SERVER_HOST_API_URL"] == "http://openmetadata-server:8585/api"


def test_openmetadata_ingestion_yaml_configs_valid() -> None:
    expected = {
        "trino_metadata.yaml",
        "postgres_metadata.yaml",
        "dbt_ingestion.yaml",
        "trino_profiler.yaml",
    }
    actual = {p.name for p in OM_CONFIG_DIR.glob("*.yaml")}
    assert actual == expected

    trino_meta = yaml.safe_load((OM_CONFIG_DIR / "trino_metadata.yaml").read_text(encoding="utf-8"))
    trino_conn = trino_meta["source"]["serviceConnection"]["config"]
    assert trino_meta["source"]["serviceName"] == "lakehouse_trino"
    assert trino_conn["catalog"] == "iceberg"
    assert trino_conn["connectionArguments"]["http_scheme"] == "https"
    assert trino_conn["connectionArguments"]["verify"] == "${TRINO_CA_CERT}"

    profiler = yaml.safe_load((OM_CONFIG_DIR / "trino_profiler.yaml").read_text(encoding="utf-8"))
    profiler_cfg = profiler["source"]["sourceConfig"]["config"]
    assert profiler_cfg["computeMetrics"] is True
    assert profiler_cfg["computeTableMetrics"] is True
    assert profiler_cfg["computeColumnMetrics"] is False
    assert profiler_cfg["threadCount"] == 1
    assert "generateSampleData" not in profiler_cfg
    assert "^bench_.*" in profiler_cfg["tableFilterPattern"]["excludes"]

    dbt_cfg = yaml.safe_load((OM_CONFIG_DIR / "dbt_ingestion.yaml").read_text(encoding="utf-8"))
    dbt_pipeline = dbt_cfg["source"]["sourceConfig"]["config"]
    dbt_src = dbt_pipeline["dbtConfigSource"]
    assert dbt_src["dbtConfigType"] == "local"
    assert dbt_src["dbtManifestFilePath"] == "${DBT_MANIFEST_PATH}"
    assert dbt_src["dbtRunResultsFilePath"] == "${DBT_RUN_RESULTS_PATH}"
    assert dbt_pipeline["searchAcrossDatabases"] is True


def test_odcs_to_openmetadata_dry_run_and_mock_upsert() -> None:
    dry_client = sync_odcs_to_openmetadata.OpenMetadataClient(
        api_url="http://127.0.0.1:8585/api",
        jwt_token="",
        dry_run=True,
    )
    dry_counts = sync_odcs_to_openmetadata.sync_contracts(CONTRACTS_DIR, dry_client)
    assert dry_counts == {"synced": 16, "missing_table": 0, "skipped": 0}

    mock_client = MagicMock(spec=sync_odcs_to_openmetadata.OpenMetadataClient)
    mock_client.dry_run = False
    mock_client.get_table_by_fqn.return_value = {"id": "00000000-0000-0000-0000-000000000001"}

    gold_counts = sync_odcs_to_openmetadata.sync_contracts(
        CONTRACTS_DIR,
        mock_client,
        layer="gold",
    )
    assert gold_counts == {"synced": 5, "missing_table": 0, "skipped": 0}
    assert mock_client.upsert_odcs_contract_yaml.call_count == 5

    queried_fqns = {call.args[0] for call in mock_client.get_table_by_fqn.call_args_list}
    assert queried_fqns == {
        "lakehouse_trino.iceberg.gold.dim_date",
        "lakehouse_trino.iceberg.gold.dim_customer",
        "lakehouse_trino.iceberg.gold.dim_product",
        "lakehouse_trino.iceberg.gold.fact_sales",
        "lakehouse_trino.iceberg.gold.fact_product_sales",
    }

    # Verify ODCS v3.2.0 -> OpenMetadata 1.12.5 v3.1.0 adapter produces alias-free YAML
    raw_fact = yaml.safe_load((CONTRACTS_DIR / "gold" / "fact_sales.odcs.yaml").read_text(encoding="utf-8"))
    adapted_yaml = sync_odcs_to_openmetadata.adapt_odcs_for_openmetadata(raw_fact)
    assert "&id" not in adapted_yaml and "*id" not in adapted_yaml
    adapted = yaml.safe_load(adapted_yaml)
    assert adapted["apiVersion"] == "v3.1.0"
    assert adapted["servers"][0]["environment"] == "prod"
    assert adapted["support"][0]["scope"] == "announcements"
    assert all(isinstance(s["value"], str) for s in adapted["slaProperties"])
    assert isinstance(adapted.get("quality"), list) and len(adapted["quality"]) >= 1


def test_openmetadata_discord_slack_alert_payload() -> None:
    base_url = "https://discord.com/api/webhooks/123456/secret-token"
    assert (
        init_openmetadata_alerts.to_discord_slack_webhook(base_url)
        == f"{base_url}/slack"
    )
    assert (
        init_openmetadata_alerts.to_discord_slack_webhook(f"{base_url}/slack/")
        == f"{base_url}/slack"
    )

    payload = init_openmetadata_alerts.build_alert_payload(base_url)
    assert payload["alertType"] == "Observability"
    assert payload["enabled"] is True
    assert set(payload["resources"]) == {"testCase", "dataContract", "table"}
    dest = payload["destinations"][0]
    assert dest["type"] == "Slack"
    assert dest["config"]["endpoint"] == f"{base_url}/slack"


def test_ranger_has_read_only_openmetadata_role() -> None:
    ranger_cfg = json.loads(
        (REPO_ROOT / "infrastructure" / "ranger" / "ranger_config.json").read_text(encoding="utf-8")
    )
    users = {u["name"] for u in ranger_cfg["users"]}
    assert "openmetadata" in users

    job_roles = {r["name"]: r for r in ranger_cfg["job_roles"]}
    om_role = job_roles["job_openmetadata"]
    assert om_role["users"] == ["openmetadata"]
    assert set(om_role["functions"]) == {
        "fn_trino_access",
        "fn_bronze_read",
        "fn_bronze_quarantine_read",
        "fn_silver_read",
        "fn_gold_read",
    }
    assert all("_write" not in fn for fn in om_role["functions"])


def test_legacy_custom_observability_removed_and_replaced() -> None:
    assert not (REPO_ROOT / "spark" / "jobs" / "common" / "observability.py").exists()
    assert not (REPO_ROOT / "dbt" / "macros" / "observability.sql").exists()
    assert not (REPO_ROOT / "airflow" / "dags" / "utils" / "observability.py").exists()

    assert (REPO_ROOT / "airflow" / "dags" / "utils" / "trino_client.py").exists()
    assert (REPO_ROOT / "airflow" / "dags" / "utils" / "openmetadata.py").exists()

    bronze_tg = (REPO_ROOT / "airflow" / "dags" / "task_groups" / "bronze.py").read_text(encoding="utf-8")
    wap_tg = (REPO_ROOT / "airflow" / "dags" / "task_groups" / "dbt_wap.py").read_text(encoding="utf-8")
    assert "emit_asset" not in bronze_tg
    assert "emit_assets" not in wap_tg
    assert "run_results.json" in wap_tg
    assert "manifest.json" in wap_tg
