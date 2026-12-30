#!/usr/bin/env python3
"""One-way sync of ODCS v3.2.0 contracts from Git (contracts/) into OpenMetadata.

Git (*.odcs.yaml) remains the Single Source of Truth (because OpenMetadata maps ODCS
partially). For each contract, this script resolves the target table UUID in OpenMetadata and:
  1. Upserts the ODCS contract:
     PUT /api/v1/dataContracts/odcs/yaml?entityId=<uuid>&entityType=table&mode=replace
  2. Synchronizes Catalog table & column metadata (table description, certification,
     tier, domain, column descriptions, and column PII/PersonalData tags):
     PATCH /api/v1/tables/<uuid>

Usage:
  python scripts/sync_odcs_to_openmetadata.py --dry-run
  python scripts/sync_odcs_to_openmetadata.py
  python scripts/sync_odcs_to_openmetadata.py --layer gold
  python scripts/sync_odcs_to_openmetadata.py --skip-catalog
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONTRACTS_DIR = REPO_ROOT / "contracts"
DEFAULT_LAYERS_PATH = DEFAULT_CONTRACTS_DIR / "_layers.yaml"
DEFAULT_ENV_PATH = REPO_ROOT / ".env"
DEFAULT_OM_API_URL = "http://127.0.0.1:8585/api"
DEFAULT_TRINO_SERVICE = "lakehouse_trino"
OM_MAX_ODCS_API_VERSION = "v3.1.0"

_SERVER_ENV_MAP = {
    "production": "prod",
    "staging": "preprod",
    "development": "dev",
}
_SUPPORT_SCOPE_MAP = {
    "notifications": "announcements",
}
_LAYER_CERTIFICATION_MAP = {
    "bronze": "Certification.Bronze",
    "silver": "Certification.Silver",
    "gold": "Certification.Gold",
}
_LAYER_TIER_MAP = {
    "bronze": "Tier.Tier3",
    "silver": "Tier.Tier2",
    "gold": "Tier.Tier1",
}
_DOMAIN_DESCRIPTIONS = {
    "sales": "Odoo ERP sales, customer, and product datasets across Bronze, Silver, and Gold.",
    "sandbox": "Sandbox and schema-evolution verification datasets.",
}
_MANAGED_COLUMN_TAG_PREFIXES = ("PII.", "PersonalData.")


def _tag_label(tag_fqn: str) -> dict[str, str]:
    return {
        "tagFQN": tag_fqn,
        "source": "Classification",
        "labelType": "Manual",
        "state": "Confirmed",
    }


def build_table_description(raw_contract: dict[str, Any]) -> str:
    """Format a markdown Catalog table description from ODCS contract metadata."""
    desc = raw_contract.get("description")
    parts: list[str] = []
    if isinstance(desc, dict):
        if desc.get("purpose"):
            parts.append(str(desc["purpose"]).strip())
        if desc.get("usage"):
            parts.append(f"**Usage:** {str(desc['usage']).strip()}")
        if desc.get("limitations"):
            parts.append(f"**Limitations:** {str(desc['limitations']).strip()}")
    elif isinstance(desc, str) and desc.strip():
        parts.append(desc.strip())
    if not parts:
        schemas = raw_contract.get("schema") or []
        if schemas and isinstance(schemas[0], dict) and schemas[0].get("description"):
            parts.append(str(schemas[0]["description"]).strip())
    return "\n\n".join(parts)


def desired_column_tag_fqns(prop: dict[str, Any]) -> list[str]:
    """Map ODCS column classification/tags onto built-in OpenMetadata PII/PersonalData tags."""
    classification = str(prop.get("classification") or "").strip().lower()
    prop_tags = [str(t) for t in (prop.get("tags") or [])]
    if classification == "restricted" or any(t.startswith("PII_") for t in prop_tags):
        return ["PII.Sensitive", "PersonalData.Personal"]
    if classification == "confidential":
        return ["PII.NonSensitive", "PersonalData.Personal"]
    return []


def build_table_catalog_patch(
    table_entity: dict[str, Any],
    raw_contract: dict[str, Any],
    schema_name: str,
    domain_id: str | None = None,
) -> list[dict[str, Any]]:
    """Build an idempotent RFC 6902 JSON Patch updating Catalog table & column metadata.

    Note: ``displayName`` is intentionally excluded because OpenMetadata's default
    ``IngestionBotRole`` denies ``EditDisplayName`` (``DisplayName-Deny``).
    """
    ops: list[dict[str, Any]] = []
    layer_key = schema_name.strip().lower()

    desired_desc = build_table_description(raw_contract)
    current_desc = table_entity.get("description")
    if desired_desc and (current_desc or "").strip() != desired_desc:
        ops.append(
            {
                "op": "replace" if current_desc is not None else "add",
                "path": "/description",
                "value": desired_desc,
            }
        )

    desired_cert = _LAYER_CERTIFICATION_MAP.get(layer_key)
    if desired_cert:
        current_cert = table_entity.get("certification")
        current_cert_fqn = (
            (current_cert.get("tagLabel") or {}).get("tagFQN")
            if isinstance(current_cert, dict)
            else None
        )
        if current_cert_fqn != desired_cert:
            ops.append(
                {
                    "op": "replace" if current_cert is not None else "add",
                    "path": "/certification",
                    "value": {"tagLabel": _tag_label(desired_cert)},
                }
            )

    desired_tier = _LAYER_TIER_MAP.get(layer_key)
    if desired_tier:
        existing_tags = [
            t for t in (table_entity.get("tags") or []) if isinstance(t, dict) and t.get("tagFQN")
        ]
        preserved_tags = [
            t for t in existing_tags if not str(t["tagFQN"]).startswith("Tier.")
        ]
        merged_tags = [*preserved_tags, _tag_label(desired_tier)]
        existing_fqns = sorted(str(t["tagFQN"]) for t in existing_tags)
        merged_fqns = sorted(str(t["tagFQN"]) for t in merged_tags)
        if existing_fqns != merged_fqns:
            ops.append(
                {
                    "op": "replace" if table_entity.get("tags") is not None else "add",
                    "path": "/tags",
                    "value": merged_tags,
                }
            )

    if domain_id:
        existing_domains = [
            d for d in (table_entity.get("domains") or []) if isinstance(d, dict) and d.get("id")
        ]
        existing_domain_ids = {str(d["id"]) for d in existing_domains}
        if domain_id not in existing_domain_ids:
            merged_domains = [
                {"id": str(d["id"]), "type": str(d.get("type") or "domain")}
                for d in existing_domains
            ]
            merged_domains.append({"id": domain_id, "type": "domain"})
            ops.append(
                {
                    "op": "replace" if table_entity.get("domains") is not None else "add",
                    "path": "/domains",
                    "value": merged_domains,
                }
            )

    schemas = raw_contract.get("schema") or []
    props = (
        schemas[0].get("properties") or []
        if schemas and isinstance(schemas[0], dict)
        else []
    )
    props_by_name = {
        str(p["name"]): p for p in props if isinstance(p, dict) and p.get("name")
    }

    for idx, col in enumerate(table_entity.get("columns") or []):
        if not isinstance(col, dict):
            continue
        col_name = str(col.get("name") or "")
        prop = props_by_name.get(col_name)
        if not prop:
            continue

        desired_col_desc = str(prop.get("description") or "").strip()
        current_col_desc = col.get("description")
        if desired_col_desc and (current_col_desc or "").strip() != desired_col_desc:
            ops.append(
                {
                    "op": "replace" if current_col_desc is not None else "add",
                    "path": f"/columns/{idx}/description",
                    "value": desired_col_desc,
                }
            )

        existing_col_tags = [
            t for t in (col.get("tags") or []) if isinstance(t, dict) and t.get("tagFQN")
        ]
        preserved_col_tags = [
            t
            for t in existing_col_tags
            if not str(t["tagFQN"]).startswith(_MANAGED_COLUMN_TAG_PREFIXES)
        ]
        merged_col_tags = [
            *preserved_col_tags,
            *(_tag_label(fqn) for fqn in desired_column_tag_fqns(prop)),
        ]
        if sorted(str(t["tagFQN"]) for t in existing_col_tags) != sorted(
            str(t["tagFQN"]) for t in merged_col_tags
        ):
            ops.append(
                {
                    "op": "replace" if col.get("tags") is not None else "add",
                    "path": f"/columns/{idx}/tags",
                    "value": merged_col_tags,
                }
            )

    return ops


def build_schema_catalog_patch(
    schema_entity: dict[str, Any],
    layer_cfg: dict[str, Any],
    domain_id: str | None = None,
) -> list[dict[str, Any]]:
    """Build an idempotent JSON Patch updating Database Schema description & domain."""
    ops: list[dict[str, Any]] = []

    desired_desc = str(layer_cfg.get("description") or "").strip()
    current_desc = schema_entity.get("description")
    if desired_desc and (current_desc or "").strip() != desired_desc:
        ops.append(
            {
                "op": "replace" if current_desc is not None else "add",
                "path": "/description",
                "value": desired_desc,
            }
        )

    if domain_id:
        existing_domains = [
            d for d in (schema_entity.get("domains") or []) if isinstance(d, dict) and d.get("id")
        ]
        existing_domain_ids = {str(d["id"]) for d in existing_domains}
        if domain_id not in existing_domain_ids:
            merged_domains = [
                {"id": str(d["id"]), "type": str(d.get("type") or "domain")}
                for d in existing_domains
            ]
            merged_domains.append({"id": domain_id, "type": "domain"})
            ops.append(
                {
                    "op": "replace" if schema_entity.get("domains") is not None else "add",
                    "path": "/domains",
                    "value": merged_domains,
                }
            )

    return ops


def build_schema_contract_payload(
    schema_entity: dict[str, Any],
    layer_cfg: dict[str, Any],
) -> dict[str, Any] | None:
    """Build OpenMetadata PUT /v1/dataContracts payload for a Database Schema Contract."""
    contract_cfg = layer_cfg.get("contract")
    if not isinstance(contract_cfg, dict) or not contract_cfg.get("name"):
        return None

    payload: dict[str, Any] = {
        "name": str(contract_cfg["name"]),
        "entity": {
            "id": str(schema_entity["id"]),
            "type": "databaseSchema",
        },
        "entityStatus": str(contract_cfg.get("entityStatus") or "Approved"),
    }
    if contract_cfg.get("displayName"):
        payload["displayName"] = str(contract_cfg["displayName"])
    if contract_cfg.get("description"):
        payload["description"] = str(contract_cfg["description"]).strip()
    if contract_cfg.get("termsOfUse"):
        payload["termsOfUse"] = str(contract_cfg["termsOfUse"]).strip()
    if isinstance(contract_cfg.get("security"), dict):
        payload["security"] = contract_cfg["security"]
    if isinstance(contract_cfg.get("sla"), dict):
        payload["sla"] = contract_cfg["sla"]
    if isinstance(contract_cfg.get("semantics"), list):
        payload["semantics"] = [
            {
                "name": str(rule["name"]),
                "description": str(rule.get("description") or "").strip(),
                "rule": str(rule["rule"]),
                "enabled": bool(rule.get("enabled", True)),
            }
            for rule in contract_cfg["semantics"]
            if isinstance(rule, dict) and rule.get("name") and rule.get("rule")
        ]
    return payload


def adapt_odcs_for_openmetadata(raw_contract: dict[str, Any]) -> str:
    """Adapt an ODCS v3.2.0 contract dict into YAML accepted by OpenMetadata 1.12.x.

    Git (*.odcs.yaml) remains pure ODCS v3.2.0 as Single Source of Truth; this one-way
    adapter normalizes enum/type differences enforced by OpenMetadata 1.12.5's Java parser.
    """
    import copy

    adapted = copy.deepcopy(raw_contract)

    api_version = str(adapted.get("apiVersion") or "")
    if api_version.startswith("v3.2"):
        adapted["apiVersion"] = OM_MAX_ODCS_API_VERSION

    for srv in adapted.get("servers") or []:
        if isinstance(srv, dict) and "environment" in srv:
            env_val = str(srv["environment"]).lower()
            srv["environment"] = _SERVER_ENV_MAP.get(env_val, env_val)

    for ch in adapted.get("support") or []:
        if isinstance(ch, dict):
            if "scope" in ch:
                scope_val = str(ch["scope"]).lower()
                ch["scope"] = _SUPPORT_SCOPE_MAP.get(scope_val, scope_val)
            url_val = str(ch.get("url") or "")
            if not url_val.startswith(("http://", "https://", "mailto:")):
                ch["url"] = "https://discord.com"

    for sla in adapted.get("slaProperties") or []:
        if isinstance(sla, dict) and "value" in sla and sla["value"] is not None:
            sla["value"] = str(sla["value"])

    for prop in adapted.get("customProperties") or []:
        if isinstance(prop, dict) and "value" in prop and prop["value"] is not None:
            prop["value"] = str(prop["value"])

    # Lift table-level quality rules to top-level quality when top-level is unset
    if not adapted.get("quality"):
        lifted_quality: list[dict[str, Any]] = []
        for tbl in adapted.get("schema") or []:
            if isinstance(tbl, dict) and isinstance(tbl.get("quality"), list):
                lifted_quality.extend(copy.deepcopy(tbl.pop("quality")))
        if lifted_quality:
            adapted["quality"] = lifted_quality

    class _NoAliasDumper(yaml.SafeDumper):
        def ignore_aliases(self, data: Any) -> bool:
            return True

    return yaml.dump(adapted, Dumper=_NoAliasDumper, sort_keys=False, allow_unicode=True)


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


def resolve_table_fqn(
    raw_contract: dict[str, Any],
    service_name: str = DEFAULT_TRINO_SERVICE,
) -> tuple[str, str] | None:
    """Resolve (table_fqn, object_name) for OpenMetadata from an ODCS contract."""
    trino_server = next(
        (
            srv
            for srv in (raw_contract.get("servers") or [])
            if isinstance(srv, dict) and str(srv.get("type", "")).lower() == "trino"
        ),
        None,
    )
    if not trino_server:
        return None

    catalog = str(trino_server.get("catalog") or "iceberg")
    schema_name = str(trino_server.get("schema") or "")
    schemas = raw_contract.get("schema") or []
    if not schema_name or not schemas or not isinstance(schemas[0], dict):
        return None

    table_obj = schemas[0]
    table_name = str(table_obj.get("physicalName") or table_obj.get("name") or "")
    object_name = str(table_obj.get("name") or table_name)
    if not table_name:
        return None

    return f"{service_name}.{catalog}.{schema_name}.{table_name}", object_name


class OpenMetadataClient:
    def __init__(self, api_url: str, jwt_token: str, dry_run: bool = False) -> None:
        self.api_url = api_url.rstrip("/")
        self.dry_run = dry_run
        self._headers = {
            "Authorization": f"Bearer {jwt_token}",
            "Accept": "application/json",
        }

    def get_table_by_fqn(self, fqn: str) -> dict[str, Any] | None:
        encoded = urllib.parse.quote(fqn, safe="")
        url = f"{self.api_url}/v1/tables/name/{encoded}?fields=columns,tags,domains,certification"
        req = urllib.request.Request(url, headers=self._headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"GET {url} failed (HTTP {exc.code}): {body}") from exc

    def ensure_domain(self, domain_name: str) -> str | None:
        url = f"{self.api_url}/v1/domains"
        if self.dry_run:
            print(f"  [DRY-RUN] PUT {url} (name={domain_name})")
            return None

        payload = {
            "name": domain_name,
            "displayName": domain_name.replace("-", " ").replace("_", " ").title(),
            "description": _DOMAIN_DESCRIPTIONS.get(
                domain_name, f"{domain_name} lakehouse data domain."
            ),
            "domainType": "Source-aligned",
        }
        headers = {**self._headers, "Content-Type": "application/json"}
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="PUT",
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                return str(data["id"]) if data.get("id") else None
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"PUT {url} failed (HTTP {exc.code}): {body}") from exc

    def patch_table(
        self,
        entity_id: str,
        patch_ops: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        if not patch_ops:
            return None
        url = f"{self.api_url}/v1/tables/{entity_id}"
        if self.dry_run:
            print(f"  [DRY-RUN] PATCH {url} ({len(patch_ops)} ops)")
            return None

        headers = {**self._headers, "Content-Type": "application/json-patch+json"}
        req = urllib.request.Request(
            url,
            data=json.dumps(patch_ops).encode("utf-8"),
            headers=headers,
            method="PATCH",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8").strip()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"PATCH {url} failed (HTTP {exc.code}): {body}") from exc

    def get_database_schema_by_fqn(self, fqn: str) -> dict[str, Any] | None:
        encoded = urllib.parse.quote(fqn, safe="")
        url = f"{self.api_url}/v1/databaseSchemas/name/{encoded}?fields=domains,owners"
        req = urllib.request.Request(url, headers=self._headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"GET {url} failed (HTTP {exc.code}): {body}") from exc

    def patch_database_schema(
        self,
        entity_id: str,
        patch_ops: list[dict[str, Any]],
    ) -> dict[str, Any] | None:
        if not patch_ops:
            return None
        url = f"{self.api_url}/v1/databaseSchemas/{entity_id}"
        if self.dry_run:
            print(f"  [DRY-RUN] PATCH {url} ({len(patch_ops)} ops)")
            return None

        headers = {**self._headers, "Content-Type": "application/json-patch+json"}
        req = urllib.request.Request(
            url,
            data=json.dumps(patch_ops).encode("utf-8"),
            headers=headers,
            method="PATCH",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8").strip()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"PATCH {url} failed (HTTP {exc.code}): {body}") from exc

    def upsert_data_contract(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        url = f"{self.api_url}/v1/dataContracts"
        if self.dry_run:
            print(f"  [DRY-RUN] PUT {url} (name={payload.get('name')})")
            return None

        headers = {**self._headers, "Content-Type": "application/json"}
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="PUT",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8").strip()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"PUT {url} failed (HTTP {exc.code}): {body}") from exc

    def upsert_odcs_contract_yaml(
        self,
        entity_id: str,
        yaml_text: str,
        object_name: str | None = None,
        create_test_cases: bool = False,
        mode: str = "replace",
    ) -> dict[str, Any] | None:
        params: dict[str, str] = {
            "entityId": entity_id,
            "entityType": "table",
            "mode": mode,
            "createTestCases": "true" if create_test_cases else "false",
        }
        if object_name:
            params["objectName"] = object_name
        qs = urllib.parse.urlencode(params)
        url = f"{self.api_url}/v1/dataContracts/odcs/yaml?{qs}"

        if self.dry_run:
            print(f"  [DRY-RUN] PUT {url}")
            return None

        headers = {**self._headers, "Content-Type": "application/yaml"}
        req = urllib.request.Request(
            url,
            data=yaml_text.encode("utf-8"),
            headers=headers,
            method="PUT",
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8").strip()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"PUT {url} failed (HTTP {exc.code}): {body}") from exc


def sync_layer_governance(
    layers_path: Path,
    client: OpenMetadataClient,
    service_name: str = DEFAULT_TRINO_SERVICE,
    layer: str | None = None,
    sync_catalog: bool = True,
) -> dict[str, int]:
    """Sync Database Schema descriptions/domains and native Schema-level Governance Contracts."""
    counts = {"schemas_synced": 0, "contracts_synced": 0, "missing_schema": 0}
    if not layers_path.exists():
        return counts

    raw = yaml.safe_load(layers_path.read_text(encoding="utf-8")) or {}
    catalog = str(raw.get("catalog") or "iceberg")
    layers = raw.get("layers") or {}
    if not isinstance(layers, dict):
        return counts

    domain_cache: dict[str, str | None] = {}
    for schema_name, layer_cfg in layers.items():
        if layer and schema_name != layer:
            continue
        if not isinstance(layer_cfg, dict):
            continue

        schema_fqn = f"{service_name}.{catalog}.{schema_name}"
        has_contract = isinstance(layer_cfg.get("contract"), dict) and bool(
            layer_cfg["contract"].get("name")
        )
        if client.dry_run:
            suffix = " + schema contract" if has_contract else ""
            print(f"  [DRY-RUN] Would sync layer {schema_name} -> {schema_fqn}{suffix}")
            counts["schemas_synced"] += 1
            if has_contract:
                counts["contracts_synced"] += 1
            continue

        schema_entity = client.get_database_schema_by_fqn(schema_fqn)
        if not schema_entity or not schema_entity.get("id"):
            print(f"  [WARN] Schema not found in OpenMetadata yet: {schema_fqn}")
            counts["missing_schema"] += 1
            continue

        schema_ops_count = 0
        if sync_catalog:
            domain_name = str(layer_cfg.get("domain") or "").strip()
            domain_id: str | None = None
            if domain_name:
                if domain_name not in domain_cache:
                    ensured = client.ensure_domain(domain_name)
                    domain_cache[domain_name] = (
                        ensured if isinstance(ensured, str) and ensured else None
                    )
                domain_id = domain_cache[domain_name]

            patch_ops = build_schema_catalog_patch(
                schema_entity=schema_entity,
                layer_cfg=layer_cfg,
                domain_id=domain_id,
            )
            if patch_ops:
                client.patch_database_schema(str(schema_entity["id"]), patch_ops)
                schema_ops_count = len(patch_ops)

        contract_payload = build_schema_contract_payload(schema_entity, layer_cfg)
        if contract_payload is not None:
            client.upsert_data_contract(contract_payload)
            counts["contracts_synced"] += 1

        print(
            f"  [LAYER] {schema_fqn} (schema_ops={schema_ops_count}, "
            f"schema_contract={'yes' if contract_payload else 'no'})"
        )
        counts["schemas_synced"] += 1

    return counts


def sync_contracts(
    contracts_dir: Path,
    client: OpenMetadataClient,
    service_name: str = DEFAULT_TRINO_SERVICE,
    layer: str | None = None,
    create_test_cases: bool = False,
    sync_catalog: bool = True,
) -> dict[str, int]:
    search_root = contracts_dir / layer if layer else contracts_dir
    paths = sorted(search_root.rglob("*.odcs.yaml"))
    counts = {"synced": 0, "missing_table": 0, "skipped": 0}
    domain_cache: dict[str, str | None] = {}

    for path in paths:
        yaml_text = path.read_text(encoding="utf-8")
        raw = yaml.safe_load(yaml_text)
        if not isinstance(raw, dict):
            counts["skipped"] += 1
            continue

        resolved = resolve_table_fqn(raw, service_name=service_name)
        if not resolved:
            print(f"  [SKIP] {path.name}: no Trino server/schema mapping found.")
            counts["skipped"] += 1
            continue

        fqn, object_name = resolved
        if client.dry_run:
            suffix = " + catalog metadata" if sync_catalog else ""
            print(f"  [DRY-RUN] Would sync {path.relative_to(contracts_dir)} -> {fqn}{suffix}")
            counts["synced"] += 1
            continue

        table_entity = client.get_table_by_fqn(fqn)
        if not table_entity or not table_entity.get("id"):
            print(f"  [WARN] Table not found in OpenMetadata yet: {fqn} (run Trino metadata ingestion first)")
            counts["missing_table"] += 1
            continue

        adapted_yaml = adapt_odcs_for_openmetadata(raw)
        client.upsert_odcs_contract_yaml(
            entity_id=str(table_entity["id"]),
            yaml_text=adapted_yaml,
            object_name=object_name,
            create_test_cases=create_test_cases,
        )

        catalog_ops_count = 0
        if sync_catalog:
            domain_name = str(raw.get("domain") or "").strip()
            domain_id: str | None = None
            if domain_name:
                if domain_name not in domain_cache:
                    ensured = client.ensure_domain(domain_name)
                    domain_cache[domain_name] = ensured if isinstance(ensured, str) and ensured else None
                domain_id = domain_cache[domain_name]

            fqn_parts = fqn.split(".")
            schema_name = fqn_parts[2] if len(fqn_parts) > 2 else ""
            patch_ops = build_table_catalog_patch(
                table_entity=table_entity,
                raw_contract=raw,
                schema_name=schema_name,
                domain_id=domain_id,
            )
            if patch_ops:
                client.patch_table(str(table_entity["id"]), patch_ops)
                catalog_ops_count = len(patch_ops)

        print(
            f"  [SYNCED] {path.relative_to(contracts_dir)} -> {fqn} "
            f"(entityId={table_entity['id']}, catalog_ops={catalog_ops_count})"
        )
        counts["synced"] += 1

    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync ODCS v3.2.0 contracts one-way from Git to OpenMetadata.")
    parser.add_argument("--contracts-dir", type=Path, default=DEFAULT_CONTRACTS_DIR)
    parser.add_argument("--layers-file", type=Path, default=DEFAULT_LAYERS_PATH)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_PATH)
    parser.add_argument("--api-url", default=None, help="OpenMetadata API URL (default: http://127.0.0.1:8585/api)")
    parser.add_argument("--token", default=None, help="OpenMetadata JWT token (overrides OPENMETADATA_JWT_TOKEN)")
    parser.add_argument("--service-name", default=DEFAULT_TRINO_SERVICE)
    parser.add_argument("--layer", choices=("bronze", "silver", "gold"), default=None)
    parser.add_argument("--create-test-cases", action="store_true", help="Also generate native OM test cases from ODCS rules.")
    parser.add_argument("--skip-catalog", action="store_true", help="Only sync Data Contracts without patching Catalog table/column metadata.")
    parser.add_argument("--skip-layers", action="store_true", help="Skip syncing Database Schema descriptions and Schema-level Governance Contracts.")
    parser.add_argument("--dry-run", action="store_true", help="Print planned sync operations without calling OM.")
    args = parser.parse_args(argv)

    env = dict(os.environ)
    env.update(load_dotenv(args.env_file))

    api_url = args.api_url or env.get("OPENMETADATA_API_URL") or DEFAULT_OM_API_URL
    token = args.token or env.get("OPENMETADATA_JWT_TOKEN", "")
    if not token and not args.dry_run:
        print("ERROR: Set OPENMETADATA_JWT_TOKEN in .env or pass --token.", file=sys.stderr)
        return 1

    client = OpenMetadataClient(api_url=api_url, jwt_token=token, dry_run=args.dry_run)
    layer_counts = {"schemas_synced": 0, "contracts_synced": 0, "missing_schema": 0}
    if not args.skip_layers:
        layer_counts = sync_layer_governance(
            layers_path=args.layers_file,
            client=client,
            service_name=args.service_name,
            layer=args.layer,
            sync_catalog=not args.skip_catalog,
        )

    counts = sync_contracts(
        contracts_dir=args.contracts_dir,
        client=client,
        service_name=args.service_name,
        layer=args.layer,
        create_test_cases=args.create_test_cases,
        sync_catalog=not args.skip_catalog,
    )
    print(
        f"\nODCS -> OpenMetadata sync complete: "
        f"layers={layer_counts['schemas_synced']} (schema_contracts={layer_counts['contracts_synced']}), "
        f"tables_synced={counts['synced']}, missing_table={counts['missing_table']}, skipped={counts['skipped']}"
    )
    return 0 if counts["missing_table"] == 0 and layer_counts["missing_schema"] == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
