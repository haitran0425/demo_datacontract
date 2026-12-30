from __future__ import annotations

import json
import sys
from pathlib import Path
from unittest.mock import MagicMock

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
CONTRACTS_DIR = REPO_ROOT / "contracts"
OM_CONFIG_DIR = REPO_ROOT / "infrastructure" / "openmetadata"

for extra_path in (REPO_ROOT / "scripts", REPO_ROOT / "airflow" / "dags", REPO_ROOT / "spark" / "jobs"):
    path_str = str(extra_path)
    if path_str not in sys.path:
        sys.path.insert(0, path_str)

import init_openmetadata_alerts  # noqa: E402
import init_openmetadata_openlineage  # noqa: E402
import sync_odcs_to_openmetadata  # noqa: E402
from common import openlineage as spark_openlineage  # noqa: E402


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
    }
    actual = {p.name for p in OM_CONFIG_DIR.glob("*.yaml")}
    assert actual == expected

    trino_meta = yaml.safe_load((OM_CONFIG_DIR / "trino_metadata.yaml").read_text(encoding="utf-8"))
    trino_conn = trino_meta["source"]["serviceConnection"]["config"]
    trino_src = trino_meta["source"]["sourceConfig"]["config"]
    assert trino_meta["source"]["serviceName"] == "lakehouse_trino"
    assert trino_conn["catalog"] == "iceberg"
    assert trino_conn["connectionArguments"]["http_scheme"] == "https"
    assert trino_conn["connectionArguments"]["verify"] == "${TRINO_CA_CERT}"
    assert trino_src["includeViews"] is True
    assert "^wap_silver$" in trino_src["schemaFilterPattern"]["includes"]
    assert "^wap_gold$" in trino_src["schemaFilterPattern"]["includes"]
    assert "^current_batch$" in trino_src["tableFilterPattern"]["excludes"]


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
    mock_client.ensure_domain.return_value = "11111111-1111-1111-1111-111111111111"
    mock_client.get_table_by_fqn.return_value = {
        "id": "00000000-0000-0000-0000-000000000001",
        "description": None,
        "tags": [],
        "domains": [],
        "certification": None,
        "columns": [
            {"name": "email", "description": None, "tags": []},
            {"name": "street", "description": None, "tags": []},
            {"name": "city", "description": None, "tags": []},
        ],
    }

    gold_counts = sync_odcs_to_openmetadata.sync_contracts(
        CONTRACTS_DIR,
        mock_client,
        layer="gold",
    )
    assert gold_counts == {"synced": 5, "missing_table": 0, "skipped": 0}
    assert mock_client.upsert_odcs_contract_yaml.call_count == 5
    assert mock_client.ensure_domain.call_count == 1
    assert mock_client.patch_table.call_count == 5

    queried_fqns = {call.args[0] for call in mock_client.get_table_by_fqn.call_args_list}
    assert queried_fqns == {
        "lakehouse_trino.iceberg.gold.dim_date",
        "lakehouse_trino.iceberg.gold.dim_customer",
        "lakehouse_trino.iceberg.gold.dim_product",
        "lakehouse_trino.iceberg.gold.fact_sales",
        "lakehouse_trino.iceberg.gold.fact_product_sales",
    }

    # Verify Catalog patch generation + idempotency on dim_customer (restricted + confidential PII)
    raw_customer = yaml.safe_load((CONTRACTS_DIR / "gold" / "dim_customer.odcs.yaml").read_text(encoding="utf-8"))
    sample_table = {
        "id": "00000000-0000-0000-0000-000000000001",
        "description": None,
        "tags": [{"tagFQN": "dbtTags.test", "source": "Classification"}],
        "domains": [],
        "certification": None,
        "columns": [
            {"name": "email", "description": None, "tags": [{"tagFQN": "dbtTags.test", "source": "Classification"}]},
            {"name": "street", "description": None, "tags": []},
            {"name": "city", "description": None, "tags": []},
        ],
    }
    ops = sync_odcs_to_openmetadata.build_table_catalog_patch(
        table_entity=sample_table,
        raw_contract=raw_customer,
        schema_name="gold",
        domain_id="11111111-1111-1111-1111-111111111111",
    )
    ops_by_path = {op["path"]: op["value"] for op in ops}
    assert "/description" in ops_by_path
    assert ops_by_path["/certification"]["tagLabel"]["tagFQN"] == "Certification.Gold"
    assert {t["tagFQN"] for t in ops_by_path["/tags"]} == {"dbtTags.test", "Tier.Tier1"}
    assert ops_by_path["/domains"] == [{"id": "11111111-1111-1111-1111-111111111111", "type": "domain"}]
    assert "/columns/0/description" in ops_by_path
    assert {t["tagFQN"] for t in ops_by_path["/columns/0/tags"]} == {
        "dbtTags.test",
        "PII.Sensitive",
        "PersonalData.Personal",
    }
    assert {t["tagFQN"] for t in ops_by_path["/columns/1/tags"]} == {
        "PII.NonSensitive",
        "PersonalData.Personal",
    }
    assert "/columns/2/tags" not in ops_by_path
    assert all("displayName" not in op["path"] for op in ops)

    # Re-running against already-synced state produces zero patch ops (idempotent)
    synced_table = {
        "id": sample_table["id"],
        "description": ops_by_path["/description"],
        "tags": ops_by_path["/tags"],
        "domains": ops_by_path["/domains"],
        "certification": ops_by_path["/certification"],
        "columns": [
            {"name": "email", "description": ops_by_path["/columns/0/description"], "tags": ops_by_path["/columns/0/tags"]},
            {"name": "street", "description": ops_by_path["/columns/1/description"], "tags": ops_by_path["/columns/1/tags"]},
            {"name": "city", "description": ops_by_path["/columns/2/description"], "tags": []},
        ],
    }
    assert sync_odcs_to_openmetadata.build_table_catalog_patch(
        table_entity=synced_table,
        raw_contract=raw_customer,
        schema_name="gold",
        domain_id="11111111-1111-1111-1111-111111111111",
    ) == []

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


def test_ranger_has_read_only_openmetadata_role_and_least_privilege_wap_zone() -> None:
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
        "fn_wap_read",
    }
    assert all("_write" not in fn for fn in om_role["functions"])

    airflow_role = job_roles["job_airflow"]
    assert {"fn_wap_read", "fn_wap_write", "fn_silver_read", "fn_gold_read"} <= set(
        airflow_role["functions"]
    )
    assert "fn_silver_write" not in airflow_role["functions"]
    assert "fn_gold_write" not in airflow_role["functions"]

    for consumer_role in ("job_data_analyst", "job_bi_lead"):
        assert not any("wap" in fn for fn in job_roles[consumer_role]["functions"])

    zones = {z["name"]: z for z in ranger_cfg["security_zones"]}
    assert set(zones["WAP"]["trino_schemas"]) == {"wap_silver", "wap_gold"}

    minio_trino = json.loads(
        (REPO_ROOT / "infrastructure" / "minio" / "policies" / "trino.json").read_text(encoding="utf-8")
    )
    wap_write_stmts = [
        s for s in minio_trino["Statement"] if "s3:PutObject" in s.get("Action", [])
    ]
    assert len(wap_write_stmts) == 1
    assert set(wap_write_stmts[0]["Resource"]) == {
        "arn:aws:s3:::lakehouse/warehouse/wap_silver/*",
        "arn:aws:s3:::lakehouse/warehouse/wap_gold/*",
    }


def test_legacy_custom_observability_and_dbt_tests_removed() -> None:
    assert not (REPO_ROOT / "spark" / "jobs" / "common" / "observability.py").exists()
    assert not (REPO_ROOT / "dbt" / "macros" / "observability.sql").exists()
    assert not (REPO_ROOT / "airflow" / "dags" / "utils" / "observability.py").exists()
    assert not (REPO_ROOT / "dbt" / "tests").exists()
    assert not (REPO_ROOT / "dbt" / "models" / "silver" / "_silver__models.yml").exists()

    assert not (REPO_ROOT / "airflow" / "dags" / "utils" / "openmetadata.py").exists()
    assert not (OM_CONFIG_DIR / "dbt_ingestion.yaml").exists()
    assert not (OM_CONFIG_DIR / "trino_profiler.yaml").exists()

    assert (REPO_ROOT / "airflow" / "dags" / "utils" / "trino_client.py").exists()
    assert (REPO_ROOT / "airflow" / "dags" / "utils" / "wap_guard.py").exists()
    assert (REPO_ROOT / "airflow" / "dags" / "wap_discard_branch.py").exists()

    bronze_tg = (REPO_ROOT / "airflow" / "dags" / "task_groups" / "bronze.py").read_text(encoding="utf-8")
    wap_tg = (REPO_ROOT / "airflow" / "dags" / "task_groups" / "dbt_wap.py").read_text(encoding="utf-8")
    hourly_dag = (REPO_ROOT / "airflow" / "dags" / "odoo_hourly.py").read_text(encoding="utf-8")
    test_dag = (REPO_ROOT / "airflow" / "dags" / "load_odoo_test.py").read_text(encoding="utf-8")
    assert "emit_asset" not in bronze_tg
    assert "emit_assets" not in wap_tg
    assert not (REPO_ROOT / "openmetadata" / "om_monitor.py").exists()
    assert (REPO_ROOT / "scripts" / "init_openmetadata_warning_pipeline.py").exists()
    assert "om_gate.py" in wap_tg
    assert "audit_om" in wap_tg
    assert "om_monitor.py" not in wap_tg
    assert "monitor_om" not in wap_tg
    assert "write_wap >> audit_om >> publish_wap" in wap_tg
    assert "--target wap_audit" not in wap_tg
    assert "{DBT_EXECUTABLE} test" not in wap_tg
    assert "run_results.json" not in wap_tg
    assert "sync_openmetadata" not in hourly_dag
    assert "sync_openmetadata" not in test_dag


def test_openlineage_settings_and_spark_emitter_configs() -> None:
    payload = init_openmetadata_openlineage.build_openlineage_settings_payload()
    assert payload["config_type"] == "openLineageSettings"
    cfg = payload["config_value"]
    assert cfg["enabled"] is True
    assert cfg["autoCreateEntities"] is False
    assert cfg["eventTypeFilter"] == ["COMPLETE"]
    mapping = cfg["namespaceToServiceMapping"]
    assert mapping["postgres://db:5432"] == "odoo_postgres"
    assert mapping["s3://lakehouse"] == "lakehouse_trino"
    assert mapping["postgres://db:5432/iceberg_catalog"] == "lakehouse_trino"

    assert spark_openlineage.build_openlineage_spark_config({}) == {}
    assert (
        spark_openlineage.build_openlineage_spark_config(
            {"OPENMETADATA_JWT_TOKEN": "tok", "OPENLINEAGE_DISABLED": "true"}
        )
        == {}
    )
    ol_cfg = spark_openlineage.build_openlineage_spark_config(
        {
            "OPENMETADATA_API_URL": "http://openmetadata-server:8585/api/",
            "OPENMETADATA_JWT_TOKEN": "test-jwt",
        }
    )
    assert ol_cfg["spark.extraListeners"] == "io.openlineage.spark.agent.OpenLineageSparkListener"
    assert ol_cfg["spark.openlineage.transport.type"] == "http"
    assert ol_cfg["spark.openlineage.transport.url"] == "http://openmetadata-server:8585"
    assert ol_cfg["spark.openlineage.transport.endpoint"] == "/api/v1/openlineage/lineage"
    assert ol_cfg["spark.openlineage.transport.auth.type"] == "api_key"
    assert ol_cfg["spark.openlineage.transport.auth.apiKey"] == "test-jwt"
    assert ol_cfg["spark.openlineage.columnLineage.datasetLineageEnabled"] == "true"

    spark_compose = yaml.safe_load(
        (REPO_ROOT / "compose" / "spark_standalone_compose.yml").read_text(encoding="utf-8")
    )
    thrift_env = spark_compose["services"]["spark-thrift"]["environment"]
    assert thrift_env["OPENMETADATA_API_URL"] == "http://openmetadata-server:8585/api"
    assert "OPENMETADATA_JWT_TOKEN" in thrift_env

    airflow_df = (REPO_ROOT / "infrastructure" / "airflow" / "Dockerfile").read_text(encoding="utf-8")
    thrift_df = (REPO_ROOT / "infrastructure" / "spark-thrift" / "Dockerfile").read_text(encoding="utf-8")
    submit_sh = (REPO_ROOT / "spark" / "jobs" / "airflow_spark_submit.sh").read_text(encoding="utf-8")
    patch_java = (
        REPO_ROOT
        / "infrastructure"
        / "spark-thrift"
        / "openlineage-patch"
        / "io"
        / "openlineage"
        / "spark3"
        / "agent"
        / "lifecycle"
        / "plan"
        / "catalog"
        / "iceberg"
        / "HiveCatalogTypeHandler.java"
    )
    assert patch_java.exists()
    assert "formatJdbcNamespace" in patch_java.read_text(encoding="utf-8")
    emitter_patch = (
        REPO_ROOT
        / "infrastructure"
        / "spark-thrift"
        / "openlineage-patch"
        / "io"
        / "openlineage"
        / "spark"
        / "agent"
        / "EventEmitter.java"
    )
    assert emitter_patch.exists()
    assert "stripSelfInputs" in emitter_patch.read_text(encoding="utf-8")
    assert "openlineage-spark_2.12" in airflow_df
    assert "openlineage-spark_2.12" in thrift_df
    assert "HiveCatalogTypeHandler.java" in airflow_df
    assert "HiveCatalogTypeHandler.java" in thrift_df
    assert "EventEmitter.java" in airflow_df
    assert "EventEmitter.java" in thrift_df
    assert "iceberg-spark-runtime-3.5_2.12-1.10.0.jar" in airflow_df
    assert "--driver-class-path" in submit_sh
    assert "ICEBERG_RUNTIME_JAR" in submit_sh


def test_layer_governance_config_and_sync_helpers() -> None:
    layers_path = CONTRACTS_DIR / "_layers.yaml"
    assert layers_path.exists()
    raw = yaml.safe_load(layers_path.read_text(encoding="utf-8"))
    assert raw["catalog"] == "iceberg"
    assert set(raw["layers"]) == {
        "bronze",
        "silver",
        "gold",
        "quarantine",
        "wap_silver",
        "wap_gold",
    }

    dry_client = sync_odcs_to_openmetadata.OpenMetadataClient(
        api_url="http://127.0.0.1:8585/api",
        jwt_token="",
        dry_run=True,
    )
    dry_counts = sync_odcs_to_openmetadata.sync_layer_governance(layers_path, dry_client)
    assert dry_counts == {"schemas_synced": 6, "contracts_synced": 3, "missing_schema": 0}

    gold_cfg = raw["layers"]["gold"]
    schema_entity = {"id": "22222222-2222-2222-2222-222222222222", "description": "", "domains": []}
    ops = sync_odcs_to_openmetadata.build_schema_catalog_patch(
        schema_entity=schema_entity,
        layer_cfg=gold_cfg,
        domain_id="11111111-1111-1111-1111-111111111111",
    )
    ops_by_path = {op["path"]: op["value"] for op in ops}
    assert "/description" in ops_by_path
    assert ops_by_path["/domains"] == [{"id": "11111111-1111-1111-1111-111111111111", "type": "domain"}]

    # Idempotency check
    synced_schema = {
        "id": schema_entity["id"],
        "description": ops_by_path["/description"],
        "domains": ops_by_path["/domains"],
    }
    assert (
        sync_odcs_to_openmetadata.build_schema_catalog_patch(
            schema_entity=synced_schema,
            layer_cfg=gold_cfg,
            domain_id="11111111-1111-1111-1111-111111111111",
        )
        == []
    )

    payload = sync_odcs_to_openmetadata.build_schema_contract_payload(schema_entity, gold_cfg)
    assert payload is not None
    assert payload["name"] == "gold_layer_contract"
    assert payload["entity"] == {"id": schema_entity["id"], "type": "databaseSchema"}
    assert payload["entityStatus"] == "Approved"
    assert len(payload["semantics"]) == 3
    for rule in payload["semantics"]:
        assert isinstance(json.loads(rule["rule"]), dict)
    assert (
        sync_odcs_to_openmetadata.build_schema_contract_payload(
            schema_entity, raw["layers"]["quarantine"]
        )
        is None
    )
