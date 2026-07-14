from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

from hermes_cli import kanban_db as kb


SCRIPT = Path(__file__).parents[2] / "scripts" / "kanban_reconciliation_manifest.py"


def _load_script():
    spec = importlib.util.spec_from_file_location("reconciliation_manifest", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_manifest_is_content_free_and_read_only(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    db = kb.kanban_db_path()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="PRIVATE TITLE MUST NOT LEAK",
            body="PRIVATE BODY MUST NOT LEAK",
            assignee="worker",
        )
        conn.execute(
            "UPDATE tasks SET status = 'blocked', created_at = 1 WHERE id = ?",
            (tid,),
        )
        conn.execute(
            "UPDATE task_events SET created_at = 1 WHERE task_id = ?",
            (tid,),
        )
        conn.commit()
    finally:
        conn.close()

    before = db.stat().st_mtime_ns
    manifest = _load_script().build_manifest(db, now=100000, stale_seconds=10)
    after = db.stat().st_mtime_ns
    encoded = json.dumps(manifest)
    assert before == after
    assert manifest["read_only"] is True
    assert manifest["mutations_performed"] == 0
    assert manifest["entries"][0]["task_id"] == tid
    assert manifest["entries"][0]["classification"] == "legacy_blocked"
    assert "PRIVATE TITLE" not in encoded
    assert "PRIVATE BODY" not in encoded


def test_cli_emits_json(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    result = subprocess.run(
        [sys.executable, str(SCRIPT), str(kb.kanban_db_path())],
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["read_only"] is True
