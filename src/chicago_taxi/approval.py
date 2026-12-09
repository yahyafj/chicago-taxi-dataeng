"""File-based human decision for a single Airflow DAG run."""

import argparse
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

from chicago_taxi.config import STATE_ROOT


def decision_path(run_id: str) -> Path:
    safe_id = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    return STATE_ROOT / "approvals" / f"{safe_id}.json"


def task_for_decision(decision: str) -> str:
    """Map an explicit human decision to its only permitted downstream path."""
    if decision == "approve":
        return "build_gold_metrics"
    if decision == "reject":
        return "stop_after_rejection"
    raise ValueError("decision must be approve or reject")


def write_decision(decision: str, run_id: str, reason: str = "") -> Path:
    if decision not in {"approve", "reject"}:
        raise ValueError("decision must be approve or reject")
    path = decision_path(run_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        raise FileExistsError(f"A decision already exists for run {run_id}: {path}")
    payload = {
        "run_id": run_id,
        "decision": decision,
        "reason": reason,
        "decided_at": datetime.now(timezone.utc).isoformat(),
    }
    staged = path.with_suffix(".json.tmp")
    staged.write_text(json.dumps(payload, indent=2) + "\n")
    try:
        os.link(staged, path)
    finally:
        staged.unlink(missing_ok=True)
    print(f"Saved {decision} decision for {run_id} to {path}")
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description="Approve/reject a Silver quality report")
    parser.add_argument("decision", choices=["approve", "reject"])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--reason", default="")
    args = parser.parse_args()
    write_decision(args.decision, args.run_id, args.reason)


if __name__ == "__main__":
    main()
