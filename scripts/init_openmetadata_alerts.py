#!/usr/bin/env python3
"""Declarative initializer for OpenMetadata Observability Alerts -> Discord (/slack).

Discord natively accepts Slack incoming webhook payloads when `/slack` is appended
to the standard Discord webhook URL. This script configures an idempotent
OpenMetadata EventSubscription alerting on dbt/OpenMetadata TestCase failures,
DataContract breaches, and Table schema changes.

Usage:
  python scripts/init_openmetadata_alerts.py --dry-run
  python scripts/init_openmetadata_alerts.py
"""

from __future__ import annotations

import argparse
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
ALERT_NAME = "lakehouse_discord_observability_alerts"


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


def to_discord_slack_webhook(discord_webhook_url: str) -> str:
    """Normalize a Discord webhook URL to its Slack-compatible endpoint."""
    cleaned = discord_webhook_url.strip().rstrip("/")
    if not cleaned:
        raise ValueError("DISCORD_WEBHOOK_URL is empty.")
    if cleaned.endswith("/slack"):
        return cleaned
    return f"{cleaned}/slack"


def build_alert_payload(discord_webhook_url: str, name: str = ALERT_NAME) -> dict[str, Any]:
    """Build an OpenMetadata EventSubscription payload routing alerts to Discord via Slack format."""
    slack_endpoint = to_discord_slack_webhook(discord_webhook_url)
    return {
        "name": name,
        "displayName": "Lakehouse Data Quality & Contract Alerts (Discord)",
        "description": (
            "Forwards failed/aborted dbt & OpenMetadata test cases, Data Contract failures, "
            "and table schema changes to the Lakehouse Discord channel."
        ),
        "alertType": "Observability",
        "enabled": True,
        "resources": ["testCase", "dataContract", "table"],
        "input": {
            "filters": [
                {
                    "name": "filterByTestCaseStatus",
                    "effect": "include",
                    "arguments": [
                        {
                            "name": "testResultList",
                            "input": ["Failed", "Aborted"],
                        }
                    ],
                }
            ]
        },
        "destinations": [
            {
                "name": "lakehouse_discord_slack_webhook",
                "type": "Slack",
                "category": "External",
                "config": {
                    "endpoint": slack_endpoint,
                    "sendToAdmins": False,
                    "sendToOwners": False,
                    "sendToFollowers": False,
                },
            }
        ],
        "trigger": {
            "triggerType": "RealTime",
        },
    }


def upsert_event_subscription(
    api_url: str,
    jwt_token: str,
    payload: dict[str, Any],
    dry_run: bool = False,
) -> dict[str, Any] | None:
    url = f"{api_url.rstrip('/')}/v1/events/subscriptions"
    if dry_run:
        print(f"  [DRY-RUN] PUT {url}")
        print(json.dumps(payload, indent=2))
        return None

    headers = {
        "Authorization": f"Bearer {jwt_token}",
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
    parser = argparse.ArgumentParser(description="Configure OpenMetadata Observability Alert -> Discord (/slack).")
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_PATH)
    parser.add_argument("--api-url", default=None)
    parser.add_argument("--token", default=None)
    parser.add_argument("--discord-webhook", default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    env = dict(os.environ)
    env.update(load_dotenv(args.env_file))

    api_url = args.api_url or env.get("OPENMETADATA_API_URL") or DEFAULT_OM_API_URL
    token = args.token or env.get("OPENMETADATA_JWT_TOKEN", "")
    webhook = args.discord_webhook or env.get("DISCORD_WEBHOOK_URL", "")

    if not webhook:
        print("ERROR: Set DISCORD_WEBHOOK_URL in .env or pass --discord-webhook.", file=sys.stderr)
        return 1
    if not token and not args.dry_run:
        print("ERROR: Set OPENMETADATA_JWT_TOKEN in .env or pass --token.", file=sys.stderr)
        return 1

    payload = build_alert_payload(webhook)
    upsert_event_subscription(api_url=api_url, jwt_token=token, payload=payload, dry_run=args.dry_run)
    print(f"Configured OpenMetadata alert '{ALERT_NAME}' -> {to_discord_slack_webhook(webhook)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
