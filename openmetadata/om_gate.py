"""PRE-PUBLISH WAP GATE: OpenMetadata executes Blocking DQ tests on the isolated Iceberg branch.

Post-publish Warning tests run via per-table OpenMetadata Data Quality pipelines
(`{layer}_{table}_dq_pipeline`, configured by scripts/init_openmetadata_warning_pipeline.py).

Exit codes:
  0 = All Blocking (and untagged UI) tests passed with fresh results -> allow publish_wap
  1 = One or more Blocking tests failed -> halt without retry, keep audit_<run_id> branch
  2 = Inconclusive (OpenMetadata/Trino error, Aborted/Queued, stale result, no Blocking test)
      -> fail-closed, halt publish, allow Airflow retry
"""

from __future__ import annotations

import json
import sys
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path

from om_client import InfraError, OpenMetadata, view_fqn
from om_sync import WARNING_TAG, parse_args, resolve_tables, sync

PASSED, DQ_FAILED, INCONCLUSIVE = 0, 1, 2


@dataclass
class Verdict:
    passed: list[str] = field(default_factory=list)
    blocked: list[str] = field(default_factory=list)
    warned: list[str] = field(default_factory=list)
    inconclusive: list[str] = field(default_factory=list)

    @property
    def exit_code(self) -> int:
        if self.blocked:
            return DQ_FAILED
        return INCONCLUSIVE if self.inconclusive or not self.passed else PASSED

    def to_dict(self, layer: str, branch: str) -> dict:
        return {
            "layer": layer,
            "branch": branch,
            "exit_code": self.exit_code,
            "passed_count": len(self.passed),
            "blocked": self.blocked,
            "warned": self.warned,
            "inconclusive": self.inconclusive,
        }


def judge(cases_by_table: dict[str, list[dict]], started_ms: int) -> Verdict:
    """Evaluate every test case result (pure function covered by tests/test_om_gate.py)."""
    verdict = Verdict()
    for table, cases in cases_by_table.items():
        blocking_count = 0
        for case in cases:
            label = f"{table}: {case['name']}"
            is_warning = any(
                tag["tagFQN"] == WARNING_TAG for tag in (case.get("tags") or [])
            )
            blocking_count += not is_warning
            result = case.get("testCaseResult") or {}
            fresh = (result.get("timestamp") or 0) >= started_ms
            status = result.get("testCaseStatus") if fresh else None
            if status == "Success":
                verdict.passed.append(label)
                continue
            detail_msg = result.get("result") or "" if fresh else ""
            detail = f"{label} -> {status or 'no fresh result'}. {detail_msg}".strip()
            if is_warning:
                verdict.warned.append(detail)
            elif status == "Failed":
                verdict.blocked.append(detail)
            else:
                verdict.inconclusive.append(detail)
        if blocking_count == 0:
            verdict.inconclusive.append(f"{table}: no Blocking test case found")
    return verdict


def run_tests(om: OpenMetadata, table_fqn: str) -> None:
    """Execute all OpenMetadata test cases for one WAP view via TestSuiteWorkflow."""
    from metadata.workflow.data_quality import TestSuiteWorkflow

    workflow = TestSuiteWorkflow.create(
        {
            "source": {
                "type": "TestSuite",
                "serviceName": table_fqn.rsplit(".", 1)[-1],
                "sourceConfig": {
                    "config": {
                        "type": "TestSuite",
                        "entityFullyQualifiedName": table_fqn,
                    }
                },
            },
            "processor": {"type": "orm-test-runner", "config": {}},
            "sink": {"type": "metadata-rest", "config": {}},
            "workflowConfig": {
                "loggerLevel": "WARN",
                "openMetadataServerConfig": {
                    "hostPort": om.api_url,
                    "authProvider": "openmetadata",
                    "securityConfig": {"jwtToken": om.bot_token},
                },
            },
        }
    )
    try:
        workflow.execute()
    finally:
        workflow.stop()


def report(layer: str, branch: str, verdict: Verdict) -> None:
    lines = [
        f"\n===== OPENMETADATA DQ GATE RESULT: {layer} / {branch} =====",
        f"Passed: {len(verdict.passed)}",
    ]
    for title, items in (
        ("BLOCKED PUBLISH", verdict.blocked),
        ("INCONCLUSIVE", verdict.inconclusive),
        ("Warnings (publish allowed)", verdict.warned),
    ):
        if items:
            lines.append(f"{title}: {len(items)}")
            lines += [f"  - {item}" for item in items]
    lines.append(
        "=> ALLOW PUBLISH"
        if verdict.exit_code == PASSED
        else f"=> BLOCK PUBLISH. Iceberg main untouched; failed data isolated on '{branch}'."
    )
    print("\n".join(lines), flush=True)


def _write_report(report_path: Path | None, payload: dict) -> None:
    if report_path is None:
        return
    try:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    except OSError as exc:
        print(f"[om-gate] Warning: unable to write report to {report_path}: {exc}", flush=True)


def main() -> int:
    args = parse_args(__doc__ or "")
    tables = resolve_tables(args.layer, args.tables)
    om = OpenMetadata()
    sync(om, args.layer, tables, args.branch, args.processing_time, args.run_id)

    started_ms = int(time.time() * 1000)
    for table in tables:
        print(f"[om-gate] Executing OpenMetadata tests for wap_{args.layer}.{table}", flush=True)
        run_tests(om, view_fqn(args.layer, table))

    verdict = judge(
        {table: om.test_cases(view_fqn(args.layer, table)) for table in tables},
        started_ms,
    )
    report(args.layer, args.branch, verdict)
    _write_report(args.report_path, verdict.to_dict(args.layer, args.branch))
    return verdict.exit_code


if __name__ == "__main__":
    try:
        code = main()
    except InfraError as error:
        print(f"[om-gate] INCONCLUSIVE, publish blocked: {error}", file=sys.stderr, flush=True)
        code = INCONCLUSIVE
    except Exception:
        traceback.print_exc()
        code = INCONCLUSIVE
    sys.exit(code)
