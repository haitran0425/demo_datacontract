#!/usr/bin/env python3
"""One-way sync of ODCS v3.2.0 contracts from Git (contracts/) into OpenMetadata.

Git (*.odcs.yaml) remains the Single Source of Truth (because OpenMetadata maps ODCS
partially). For each contract, this script resolves the target table UUID in OpenMetadata
and calls:
  PUT /api/v1/dataContracts/odcs/yaml?entityId=<uuid>&entityType=table&mode=replace

Usage:
  python scripts/sync_odcs_to_openmetadata.py --dry-run
  python scripts/sync_odcs_to_openmetadata.py
  python scripts/sync_odcs_to_openmetadata.py --layer gold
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
        url = f"{self.api_url}/v1/tables/name/{encoded}"
        req = urllib.request.Request(url, headers=self._headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"GET {url} failed (HTTP {exc.code}): {body}") from exc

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


def sync_contracts(
    contracts_dir: Path,
    client: OpenMetadataClient,
    service_name: str = DEFAULT_TRINO_SERVICE,
    layer: str | None = None,
    create_test_cases: bool = False,
) -> dict[str, int]:
    search_root = contracts_dir / layer if layer else contracts_dir
    paths = sorted(search_root.rglob("*.odcs.yaml"))
    counts = {"synced": 0, "missing_table": 0, "skipped": 0}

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
            print(f"  [DRY-RUN] Would sync {path.relative_to(contracts_dir)} -> {fqn}")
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
        print(f"  [SYNCED] {path.relative_to(contracts_dir)} -> {fqn} (entityId={table_entity['id']})")
        counts["synced"] += 1

    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync ODCS v3.2.0 contracts one-way from Git to OpenMetadata.")
    parser.add_argument("--contracts-dir", type=Path, default=DEFAULT_CONTRACTS_DIR)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_PATH)
    parser.add_argument("--api-url", default=None, help="OpenMetadata API URL (default: http://127.0.0.1:8585/api)")
    parser.add_argument("--token", default=None, help="OpenMetadata JWT token (overrides OPENMETADATA_JWT_TOKEN)")
    parser.add_argument("--service-name", default=DEFAULT_TRINO_SERVICE)
    parser.add_argument("--layer", choices=("bronze", "silver", "gold"), default=None)
    parser.add_argument("--create-test-cases", action="store_true", help="Also generate native OM test cases from ODCS rules.")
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
    counts = sync_contracts(
        contracts_dir=args.contracts_dir,
        client=client,
        service_name=args.service_name,
        layer=args.layer,
        create_test_cases=args.create_test_cases,
    )
    print(
        f"\nODCS -> OpenMetadata sync complete: "
        f"synced={counts['synced']}, missing_table={counts['missing_table']}, skipped={counts['skipped']}"
    )
    return 0 if counts["missing_table"] == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
