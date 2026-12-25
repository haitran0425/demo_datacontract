# /opt/airflow/dags/utils/openmetadata.py
"""Airflow task factory to push dbt WAP artifacts & Trino profiling into OpenMetadata.

Runs at the end of a DAG with `trigger_rule="all_done"` so even failed/warned `audit_wap`
runs publish their `run_results.json` into OpenMetadata (triggering Incidents & Discord alerts)
while gracefully skipping if OpenMetadata is offline or unconfigured.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import urllib.error
import urllib.request
from datetime import timedelta
from pathlib import Path

from airflow.sdk import task

OPENMETADATA_CLI = (
    shutil.which("metadata")
    or "/home/airflow/.local/bin/metadata"
)
DEFAULT_OM_CONFIG_DIR = Path(
    os.environ.get("OPENMETADATA_CONFIG_DIR", "/opt/lakehouse/openmetadata")
)
DEFAULT_DBT_ARTIFACTS_DIR = Path(
    os.environ.get("DBT_ARTIFACTS_DIR", "/opt/lakehouse/dbt-artifacts")
)


def is_openmetadata_reachable(api_url: str, timeout_seconds: int = 5) -> bool:
    """Return True if OpenMetadata /v1/system/version responds with HTTP 2xx."""
    health_url = f"{api_url.rstrip('/')}/v1/system/version"
    try:
        with urllib.request.urlopen(health_url, timeout=timeout_seconds) as resp:
            return 200 <= getattr(resp, "status", 200) < 300
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        print(f"[openmetadata] Server not reachable at {health_url}: {exc}")
        return False


def _run_metadata_cmd(
    subcommand: str,
    config_path: Path,
    extra_env: dict[str, str] | None = None,
) -> bool:
    """Execute `metadata <subcommand> -c <config_path>` without failing the core ETL DAG."""
    if not config_path.exists():
        print(f"[openmetadata] Config not found at {config_path}; skipping.")
        return False

    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)

    cmd = [OPENMETADATA_CLI, subcommand, "-c", str(config_path)]
    print(f"[openmetadata] Running: {' '.join(cmd)}")
    proc = subprocess.run(cmd, env=env, check=False)
    if proc.returncode != 0:
        print(
            f"[openmetadata] Command `{subcommand}` for {config_path.name} "
            f"exited with code {proc.returncode} (non-blocking)."
        )
        return False
    return True


def run_openmetadata_sync(
    layers: tuple[str, ...] = ("silver", "gold"),
    run_profiler: bool = True,
    config_dir: Path | None = None,
    artifacts_dir: Path | None = None,
) -> dict[str, object]:
    """Push dbt WAP artifacts (manifest + run_results) and optionally run Trino profiler."""
    resolved_config_dir = config_dir or DEFAULT_OM_CONFIG_DIR
    resolved_artifacts_dir = artifacts_dir or DEFAULT_DBT_ARTIFACTS_DIR
    api_url = os.environ.get("OPENMETADATA_API_URL", "http://openmetadata-server:8585/api")
    jwt_token = os.environ.get("OPENMETADATA_JWT_TOKEN", "").strip()

    summary: dict[str, object] = {
        "skipped": False,
        "dbt_layers_synced": [],
        "profiler_ran": False,
    }

    if not jwt_token:
        print("[openmetadata] OPENMETADATA_JWT_TOKEN is not set; skipping OpenMetadata sync.")
        summary["skipped"] = True
        return summary

    if not Path(OPENMETADATA_CLI).exists():
        print(f"[openmetadata] CLI not found at {OPENMETADATA_CLI}; rebuild Airflow image first.")
        summary["skipped"] = True
        return summary

    if not is_openmetadata_reachable(api_url):
        print("[openmetadata] OpenMetadata server is unavailable; skipping sync (non-blocking).")
        summary["skipped"] = True
        return summary

    dbt_cfg = resolved_config_dir / "dbt_ingestion.yaml"
    synced_layers: list[str] = []
    for layer in layers:
        layer_dir = resolved_artifacts_dir / layer
        manifest_path = layer_dir / "manifest.json"
        run_results_path = layer_dir / "run_results.json"
        if not (manifest_path.exists() and run_results_path.exists()):
            print(
                f"[openmetadata] No dbt artifacts found for layer '{layer}' in {layer_dir}; skipping."
            )
            continue

        ok = _run_metadata_cmd(
            "ingest",
            dbt_cfg,
            extra_env={
                "OPENMETADATA_JWT_TOKEN": jwt_token,
                "DBT_MANIFEST_PATH": str(manifest_path),
                "DBT_RUN_RESULTS_PATH": str(run_results_path),
            },
        )
        if ok:
            synced_layers.append(layer)
    summary["dbt_layers_synced"] = synced_layers

    if run_profiler:
        trino_pw = os.environ.get("TRINO_OM_PASSWORD", "").strip()
        if not trino_pw:
            print("[openmetadata] TRINO_OM_PASSWORD is not set; skipping Trino profiler.")
        else:
            profiler_cfg = resolved_config_dir / "trino_profiler.yaml"
            summary["profiler_ran"] = _run_metadata_cmd(
                "profile",
                profiler_cfg,
                extra_env={
                    "OPENMETADATA_JWT_TOKEN": jwt_token,
                    "TRINO_OM_PASSWORD": trino_pw,
                },
            )

    print(f"[openmetadata] Sync finished: {summary}")
    return summary


def create_sync_openmetadata_task(
    layers: tuple[str, ...] = ("silver", "gold"),
    run_profiler: bool = True,
    task_id: str = "sync_openmetadata",
):
    """Build a non-blocking end-of-DAG task pushing WAP dbt results & profiling to OpenMetadata."""

    @task(
        task_id=task_id,
        trigger_rule="all_done",
        execution_timeout=timedelta(minutes=8),
    )
    def sync_openmetadata() -> dict[str, object]:
        return run_openmetadata_sync(layers=layers, run_profiler=run_profiler)

    return sync_openmetadata()
