"""Stdlib-only helper building Spark OpenLineage HTTP transport config for OpenMetadata."""

from __future__ import annotations

import os
from collections.abc import Mapping

DEFAULT_OPENMETADATA_API_URL = "http://openmetadata-server:8585/api"
OPENLINEAGE_ENDPOINT = "/api/v1/openlineage/lineage"
OPENLINEAGE_LISTENER_CLASS = "io.openlineage.spark.agent.OpenLineageSparkListener"


def normalize_openmetadata_base_url(api_url: str) -> str:
    """Strip trailing '/api' from OPENMETADATA_API_URL to obtain the server origin."""
    cleaned = api_url.strip().rstrip("/")
    if cleaned.endswith("/api"):
        return cleaned[:-4]
    return cleaned


def build_openlineage_spark_config(
    env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Return Spark OpenLineage HTTP configs targeting OpenMetadata 2.1.x when configured.

    Returns an empty dict when OPENMETADATA_JWT_TOKEN is blank or OPENLINEAGE_DISABLED=true
    so Spark jobs keep running cleanly even when OpenMetadata is offline or unconfigured.
    """
    source_env = os.environ if env is None else env
    if str(source_env.get("OPENLINEAGE_DISABLED", "")).strip().lower() in (
        "1",
        "true",
        "yes",
    ):
        return {}

    token = str(source_env.get("OPENMETADATA_JWT_TOKEN", "")).strip()
    if not token:
        return {}

    raw_api = str(source_env.get("OPENMETADATA_API_URL", DEFAULT_OPENMETADATA_API_URL)).strip()
    base_url = normalize_openmetadata_base_url(raw_api or DEFAULT_OPENMETADATA_API_URL)
    namespace = (
        str(source_env.get("OPENLINEAGE_NAMESPACE", "lakehouse_spark")).strip()
        or "lakehouse_spark"
    )
    timeout_ms = str(source_env.get("OPENLINEAGE_TIMEOUT_MS", "5000")).strip() or "5000"

    return {
        "spark.extraListeners": OPENLINEAGE_LISTENER_CLASS,
        "spark.openlineage.namespace": namespace,
        "spark.openlineage.transport.type": "http",
        "spark.openlineage.transport.url": base_url,
        "spark.openlineage.transport.endpoint": OPENLINEAGE_ENDPOINT,
        "spark.openlineage.transport.auth.type": "api_key",
        "spark.openlineage.transport.auth.apiKey": token,
        "spark.openlineage.transport.timeoutInMillis": timeout_ms,
        "spark.openlineage.columnLineage.datasetLineageEnabled": "true",
        "spark.openlineage.facets.disabled": "[spark_unknown;spark.logicalPlan]",
    }
