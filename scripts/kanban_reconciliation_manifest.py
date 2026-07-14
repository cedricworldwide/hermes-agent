#!/usr/bin/env python3
"""Generate a content-free, read-only manifest of stale Kanban work.

This tool deliberately opens SQLite in ``mode=ro`` and enables
``PRAGMA query_only``. It never imports the Kanban migration layer and never
changes task, run, event, or subscription state.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import time
from typing import Any
from urllib.parse import quote


TERMINAL = ("done", "failed", "timed_out", "cancelled", "archived")


def _classification(row: sqlite3.Row) -> tuple[str, str, str]:
    status = str(row["status"])
    failed_parents = int(row["terminal_failed_parents"] or 0)
    unresolved = int(row["unresolved_parents"] or 0)
    parents = int(row["parent_count"] or 0)
    open_runs = int(row["open_runs"] or 0)

    if status == "blocked":
        return "legacy_blocked", "human_input_or_policy_gate", "manual_review"
    if status == "running" and open_runs:
        return (
            "legacy_running_stale_open_run",
            "execution_liveness",
            "verify_process_then_terminalize",
        )
    if status == "running":
        return (
            "legacy_running_orphaned",
            "execution_liveness",
            "verify_process_then_terminalize",
        )
    if status == "todo" and failed_parents:
        return (
            "legacy_todo_terminal_dependency",
            "terminal_dependency",
            "review_then_fail_or_relink",
        )
    if status == "todo" and unresolved:
        return (
            "legacy_todo_dependency",
            "dependency",
            "inspect_dependency_chain",
        )
    if status == "todo" and not parents:
        return "legacy_todo_unlinked", "ownership", "requeue_or_archive"
    if status == "ready":
        return "legacy_ready", "dispatch", "dispatch_or_cancel"
    if status == "triage":
        return "legacy_triage", "specification", "specify_or_archive"
    if status == "scheduled":
        return "legacy_scheduled", "schedule", "verify_schedule"
    return "legacy_nonterminal_other", "unknown", "manual_review"


def build_manifest(
    db_path: Path, *, now: int | None = None, stale_seconds: int = 86400,
) -> dict[str, Any]:
    """Return a review manifest without acquiring a write-capable connection."""
    path = Path(db_path).expanduser().resolve()
    ts = int(time.time()) if now is None else int(now)
    cutoff = ts - max(1, int(stale_seconds))
    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA query_only = ON")
        rows = conn.execute(
            """
            WITH event_activity AS (
                SELECT task_id, MAX(created_at) AS last_event_at
                FROM task_events GROUP BY task_id
            ), run_counts AS (
                SELECT task_id, COUNT(*) AS run_count,
                       SUM(CASE WHEN ended_at IS NULL THEN 1 ELSE 0 END) AS open_runs
                FROM task_runs GROUP BY task_id
            ), subscriptions AS (
                SELECT task_id, COUNT(*) AS subscription_count
                FROM kanban_notify_subs GROUP BY task_id
            ), dependencies AS (
                SELECT l.child_id,
                       COUNT(*) AS parent_count,
                       SUM(CASE WHEN p.status NOT IN ('done', 'archived')
                                THEN 1 ELSE 0 END) AS unresolved_parents,
                       SUM(CASE WHEN p.status IN ('failed', 'timed_out', 'cancelled')
                                THEN 1 ELSE 0 END) AS terminal_failed_parents
                FROM task_links l JOIN tasks p ON p.id = l.parent_id
                GROUP BY l.child_id
            )
            SELECT t.id, t.status, t.created_at,
                   COALESCE(e.last_event_at, t.started_at, t.created_at) AS last_activity_at,
                   COALESCE(r.run_count, 0) AS run_count,
                   COALESCE(r.open_runs, 0) AS open_runs,
                   COALESCE(s.subscription_count, 0) AS subscription_count,
                   COALESCE(d.parent_count, 0) AS parent_count,
                   COALESCE(d.unresolved_parents, 0) AS unresolved_parents,
                   COALESCE(d.terminal_failed_parents, 0) AS terminal_failed_parents
            FROM tasks t
            LEFT JOIN event_activity e ON e.task_id = t.id
            LEFT JOIN run_counts r ON r.task_id = t.id
            LEFT JOIN subscriptions s ON s.task_id = t.id
            LEFT JOIN dependencies d ON d.child_id = t.id
            WHERE t.status NOT IN ('done', 'failed', 'timed_out', 'cancelled', 'archived')
              AND COALESCE(e.last_event_at, t.started_at, t.created_at) < ?
            ORDER BY last_activity_at ASC, t.id ASC
            """,
            (cutoff,),
        ).fetchall()
    finally:
        conn.close()

    entries: list[dict[str, Any]] = []
    for row in rows:
        classification, block_kind, proposed_action = _classification(row)
        entries.append({
            "task_id": row["id"],
            "status": row["status"],
            "inactivity_hours": round((ts - int(row["last_activity_at"])) / 3600, 1),
            "age_hours": round((ts - int(row["created_at"])) / 3600, 1),
            "run_count": int(row["run_count"]),
            "open_run": bool(row["open_runs"]),
            "has_subscription": bool(row["subscription_count"]),
            "parent_count": int(row["parent_count"]),
            "unresolved_parent_count": int(row["unresolved_parents"]),
            "block_kind": block_kind,
            "classification": classification,
            "proposed_action": proposed_action,
        })

    by_status = Counter(entry["status"] for entry in entries)
    by_class = Counter(entry["classification"] for entry in entries)
    return {
        "remediation_plan": "HERMES-7C14",
        "generated_at_utc": datetime.fromtimestamp(ts, timezone.utc).isoformat(),
        "stale_before_utc": datetime.fromtimestamp(cutoff, timezone.utc).isoformat(),
        "criteria": "nonterminal task with no task event for at least 24 hours",
        "read_only": True,
        "mutations_performed": 0,
        "operator_approval_required_for_state_change": True,
        "candidate_count": len(entries),
        "by_status": dict(sorted(by_status.items())),
        "by_classification": dict(sorted(by_class.items())),
        "entries": entries,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("db", type=Path)
    parser.add_argument("--stale-hours", type=float, default=24.0)
    args = parser.parse_args()
    manifest = build_manifest(
        args.db, stale_seconds=max(1, int(args.stale_hours * 3600)),
    )
    print(json.dumps(manifest, indent=2, sort_keys=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
