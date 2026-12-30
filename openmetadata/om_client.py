"""OpenMetadata REST and HTTPS Trino client shared by om_sync.py, om_gate.py, and bootstrap scripts (stdlib-only)."""

from __future__ import annotations

import json
import os
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from urllib.parse import urlsplit

DEFAULT_OM_API_URL = "http://openmetadata-server:8585/api"
DEFAULT_TRINO_URL = "https://trino:8443/v1/statement"
SERVICE = os.environ.get("OPENMETADATA_TRINO_SERVICE", "lakehouse_trino")


class InfraError(RuntimeError):
    """OpenMetadata or Trino did not respond cleanly: cannot conclude pass/fail."""


def view_fqn(layer: str, table: str, service_name: str = SERVICE) -> str:
    """OpenMetadata FQN of the WAP view reading the isolated Iceberg branch."""
    return f"{service_name}.iceberg.wap_{layer}.{table}"


def table_fqn(layer: str, table: str, service_name: str = SERVICE) -> str:
    """OpenMetadata FQN of the published Iceberg table on main."""
    return f"{service_name}.iceberg.{layer}.{table}"


class OpenMetadata:
    def __init__(
        self,
        api_url: str | None = None,
        jwt_token: str | None = None,
    ) -> None:
        self.api_url = (
            api_url
            or os.environ.get("OPENMETADATA_API_URL")
            or DEFAULT_OM_API_URL
        ).rstrip("/")
        token = (
            jwt_token
            if jwt_token is not None
            else os.environ.get("OPENMETADATA_JWT_TOKEN", "")
        ).strip()
        if not token:
            raise InfraError(
                "OPENMETADATA_JWT_TOKEN is not set; configure ingestion-bot JWT in .env."
            )
        self.bot_token = token

    def call(
        self,
        method: str,
        path: str,
        body=None,
        token: str | None = None,
        content_type: str = "application/json",
        missing_ok: bool = False,
    ):
        """Invoke an OpenMetadata REST API endpoint and return parsed JSON."""
        headers = {"Content-Type": content_type, "Accept": "application/json"}
        auth_token = token or self.bot_token
        if auth_token:
            headers["Authorization"] = f"Bearer {auth_token}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        request = urllib.request.Request(
            self.api_url + path,
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                text = response.read().decode("utf-8")
        except urllib.error.HTTPError as error:
            if error.code == 404 and missing_ok:
                return None
            detail = error.read().decode("utf-8", errors="replace")[:500]
            raise InfraError(
                f"{method} {path.split('?')[0]} -> HTTP {error.code}: {detail}"
            ) from error
        except OSError as error:
            raise InfraError(
                f"Unable to reach OpenMetadata at {self.api_url}: {error}"
            ) from error
        return json.loads(text) if text else None

    def table(self, fqn: str) -> dict | None:
        encoded = urllib.parse.quote(fqn, safe="")
        return self.call(
            "GET",
            f"/v1/tables/name/{encoded}?fields=columns,testSuite",
            missing_ok=True,
        )

    def test_cases(self, table_fqn: str) -> list[dict]:
        """Return all test cases on a table/view, including column tests and UI-created tests."""
        found: list[dict] = []
        after: str | None = None
        while True:
            query: dict[str, str] = {
                "entityLink": f"<#E::table::{table_fqn}>",
                "includeAllTests": "true",
                "fields": "testCaseResult,tags,testDefinition",
                "limit": "100",
            }
            if after:
                query["after"] = after
            page = self.call(
                "GET",
                "/v1/dataQuality/testCases?" + urllib.parse.urlencode(query),
            )
            found += page.get("data") or []
            after = (page.get("paging") or {}).get("after")
            if not after:
                return found

    def delete_test_case(self, test_case_id: str) -> None:
        """Hard-delete a test case by UUID (used when pruning legacy Warning tests from WAP views)."""
        self.call(
            "DELETE",
            f"/v1/dataQuality/testCases/{test_case_id}?hardDelete=true&recursive=true",
            missing_ok=True,
        )


def query_trino(
    sql: str,
    trino_url: str | None = None,
    user: str | None = None,
    catalog: str = "iceberg",
    timeout_seconds: int = 60,
) -> list[dict]:
    """Execute a SQL statement via Trino HTTPS REST API (Basic Auth + CA verification)."""
    endpoint = trino_url or os.environ.get("TRINO_URL", DEFAULT_TRINO_URL)
    login_user = user or os.environ.get("TRINO_USER", "airflow")
    password = os.environ.get("TRINO_PASSWORD", "")
    ca_cert = os.environ.get("TRINO_CA_CERT", "")

    if not password:
        raise InfraError("TRINO_PASSWORD is not set for HTTPS Trino connection.")
    if not ca_cert:
        raise InfraError("TRINO_CA_CERT is not set for HTTPS Trino connection.")

    server = urlsplit(endpoint)
    if server.scheme != "https":
        raise InfraError(f"Trino authentication requires an HTTPS endpoint (got {endpoint!r}).")

    try:
        ssl_context = ssl.create_default_context(cafile=ca_cert)
    except OSError as error:
        raise InfraError(f"Unable to load TRINO_CA_CERT at {ca_cert}: {error}") from error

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

    headers = {
        "X-Trino-User": login_user,
        "X-Trino-Catalog": catalog,
    }
    request = urllib.request.Request(
        endpoint,
        data=sql.encode("utf-8"),
        headers=headers,
        method="POST",
    )

    columns: list[str] = []
    rows: list[list] = []
    try:
        while True:
            with opener.open(request, timeout=timeout_seconds) as response:
                payload = json.loads(response.read().decode("utf-8"))
            if payload.get("error"):
                err = payload["error"]
                raise InfraError(
                    f"Trino ({err.get('errorName')}): {err.get('message')}\nSQL: {sql}"
                )
            if payload.get("columns") and not columns:
                columns = [c["name"] for c in payload["columns"]]
            if payload.get("data"):
                rows.extend(payload["data"])
            next_uri = payload.get("nextUri")
            if not next_uri:
                return [dict(zip(columns, row)) for row in rows] if columns else []
            request = urllib.request.Request(next_uri, headers=headers)
            time.sleep(0.05)
    except InfraError:
        raise
    except (urllib.error.URLError, OSError) as error:
        raise InfraError(f"Unable to reach Trino at {endpoint}: {error}") from error
