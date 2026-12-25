# /opt/airflow/dags/utils/trino_client.py
"""Minimal stdlib-only HTTPS Trino client used for security/Ranger verification drills."""

from __future__ import annotations

import json
import os
import ssl
import urllib.error
import urllib.request
from urllib.parse import urlsplit

DEFAULT_TRINO_URL = "https://trino:8443/v1/statement"


def query_trino(
    sql: str,
    trino_url: str | None = None,
    user: str = "airflow",
    catalog: str = "iceberg",
    timeout_seconds: int = 15,
) -> list[dict]:
    """Execute a SQL statement via Trino's HTTP REST API (stdlib-only, TLS verified)."""
    endpoint = trino_url or os.environ.get("TRINO_URL", DEFAULT_TRINO_URL)
    login_user = os.environ.get("TRINO_USER", user)
    password = os.environ["TRINO_PASSWORD"]
    ca_cert = os.environ["TRINO_CA_CERT"]

    server = urlsplit(endpoint)
    if server.scheme != "https":
        raise ValueError("Trino authentication requires an HTTPS endpoint.")

    ssl_context = ssl.create_default_context(cafile=ca_cert)

    password_manager = urllib.request.HTTPPasswordMgrWithDefaultRealm()
    password_manager.add_password(
        None,
        f"{server.scheme}://{server.netloc}/",
        login_user,
        password,
    )

    opener = urllib.request.build_opener(
        urllib.request.HTTPSHandler(context=ssl_context),
        urllib.request.HTTPBasicAuthHandler(password_manager),
    )
    request = urllib.request.Request(
        endpoint,
        data=sql.encode("utf-8"),
        headers={
            "X-Trino-User": login_user,
            "X-Trino-Catalog": catalog,
        },
        method="POST",
    )

    try:
        with opener.open(request, timeout=timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Unable to reach Trino at {endpoint}: {exc}") from exc

    columns: list[str] | None = None
    rows: list[list] = []

    while True:
        if payload.get("error"):
            err = payload["error"]
            raise RuntimeError(
                f"Trino query failed ({err.get('errorName')}): {err.get('message')}"
            )
        if payload.get("columns") and columns is None:
            columns = [col["name"] for col in payload["columns"]]
        if payload.get("data"):
            rows.extend(payload["data"])

        next_uri = payload.get("nextUri")
        if not next_uri:
            break
        with opener.open(next_uri, timeout=timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))

    if not columns:
        return []
    return [dict(zip(columns, row)) for row in rows]
