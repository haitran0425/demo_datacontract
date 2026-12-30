#!/usr/bin/env python3
"""Declarative initializer for OpenMetadata 2.1.x OpenLineage HTTP API settings.

Configures OpenMetadata's built-in `openLineageSettings` so OpenLineage RunEvents
emitted by Spark Bronze (`odoo_db` -> `iceberg.bronze`) and Spark Thrift (`dbt`
`iceberg.bronze` -> `iceberg.silver` -> `iceberg.gold`) resolve directly onto the
existing `odoo_postgres` and `lakehouse_trino` services without creating duplicate
or auto-generated tables (`autoCreateEntities: false`).

Usage:
  python scripts/init_openmetadata_openlineage.py --dry-run
  python scripts/init_openmetadata_openlineage.py
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_PATH = REPO_ROOT / ".env"
DEFAULT_OM_API_URL = "http://127.0.0.1:8585/api"
DEFAULT_ADMIN_EMAIL = "admin@open-metadata.org"
DEFAULT_ADMIN_PASSWORD = "admin"

DEFAULT_NAMESPACE_TO_SERVICE_MAPPING: dict[str, str] = {
    "postgres://db:5432": "odoo_postgres",
    "postgresql://db:5432": "odoo_postgres",
    "s3://lakehouse": "lakehouse_trino",
    "s3a://lakehouse": "lakehouse_trino",
    "postgres://db:5432/iceberg_catalog": "lakehouse_trino",
    "postgresql://db:5432/iceberg_catalog": "lakehouse_trino",
}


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


def build_openlineage_settings_payload(
    namespace_mapping: dict[str, str] | None = None,
    auto_create_entities: bool = False,
    default_pipeline_service: str = "openlineage",
) -> dict[str, Any]:
    """Build the OpenMetadata PUT /v1/system/settings payload for openLineageSettings."""
    mapping = dict(DEFAULT_NAMESPACE_TO_SERVICE_MAPPING)
    if namespace_mapping:
        mapping.update(namespace_mapping)
    return {
        "config_type": "openLineageSettings",
        "config_value": {
            "enabled": True,
            "autoCreateEntities": auto_create_entities,
            "eventTypeFilter": ["COMPLETE"],
            "ownershipUpdateMode": "replace",
            "defaultPipelineService": default_pipeline_service,
            "namespaceToServiceMapping": mapping,
        },
    }


def login_admin(api_url: str, email: str, password: str) -> str:
    """Authenticate an OpenMetadata admin user to obtain a JWT for /v1/system/settings."""
    url = f"{api_url.rstrip('/')}/v1/users/login"
    payload = {
        "email": email,
        "password": base64.b64encode(password.encode("utf-8")).decode("ascii"),
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"POST {url} failed (HTTP {exc.code}): {body}") from exc

    token = str(data.get("accessToken") or "").strip()
    if not token:
        raise RuntimeError("OpenMetadata admin login succeeded but returned no accessToken.")
    return token


def upsert_openlineage_settings(
    api_url: str,
    admin_token: str,
    payload: dict[str, Any],
    dry_run: bool = False,
) -> dict[str, Any] | None:
    url = f"{api_url.rstrip('/')}/v1/system/settings"
    if dry_run:
        print(f"  [DRY-RUN] PUT {url}")
        print(json.dumps(payload, indent=2))
        return None

    headers = {
        "Authorization": f"Bearer {admin_token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers=headers,
        method="PUT",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read().decode("utf-8").strip()
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"PUT {url} failed (HTTP {exc.code}): {body}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Configure OpenMetadata 2.1.x OpenLineage HTTP API & namespace mapping."
    )
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_PATH)
    parser.add_argument("--api-url", default=None)
    parser.add_argument("--admin-token", default=None)
    parser.add_argument("--admin-email", default=None)
    parser.add_argument("--admin-password", default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    env = dict(os.environ)
    env.update(load_dotenv(args.env_file))

    api_url = args.api_url or env.get("OPENMETADATA_API_URL") or DEFAULT_OM_API_URL
    payload = build_openlineage_settings_payload()

    if args.dry_run:
        upsert_openlineage_settings(api_url=api_url, admin_token="", payload=payload, dry_run=True)
        return 0

    admin_token = (args.admin_token or env.get("OPENMETADATA_ADMIN_JWT_TOKEN") or "").strip()
    if not admin_token:
        email = args.admin_email or env.get("OPENMETADATA_ADMIN_EMAIL") or DEFAULT_ADMIN_EMAIL
        password = (
            args.admin_password
            or env.get("OPENMETADATA_ADMIN_PASSWORD")
            or DEFAULT_ADMIN_PASSWORD
        )
        admin_token = login_admin(api_url=api_url, email=email, password=password)

    result = upsert_openlineage_settings(
        api_url=api_url,
        admin_token=admin_token,
        payload=payload,
        dry_run=False,
    )
    mapping_count = len(payload["config_value"]["namespaceToServiceMapping"])
    print(
        f"Configured OpenMetadata openLineageSettings (enabled=True, "
        f"autoCreateEntities=False, namespaces={mapping_count})."
    )
    if result:
        print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
