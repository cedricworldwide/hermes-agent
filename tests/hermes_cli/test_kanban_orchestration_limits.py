from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import threading

import pytest

from hermes_cli import kanban_db as kb


@pytest.fixture
def bounded_board(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb._INITIALIZED_PATHS.clear()
    kb.init_db()
    return home


def test_concurrent_idempotent_create_returns_one_card(bounded_board):
    workers = 8
    barrier = threading.Barrier(workers)

    def create_once(_index: int) -> str:
        conn = kb.connect()
        try:
            barrier.wait(timeout=5)
            return kb.create_task(
                conn,
                title="same durable unit",
                assignee="worker",
                request_id="request-idempotent",
                root_task_id="root-idempotent",
                idempotency_key="request-idempotent:unit-a",
                request_card_limit=6,
            )
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        ids = list(pool.map(create_once, range(workers)))
    assert len(set(ids)) == 1
    with kb.connect() as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE request_id = ?",
            ("request-idempotent",),
        ).fetchone()[0]
    assert count == 1


def test_concurrent_request_card_limit_is_transactional(bounded_board):
    workers = 10
    barrier = threading.Barrier(workers)

    def create_once(index: int) -> tuple[str, str]:
        conn = kb.connect()
        try:
            barrier.wait(timeout=5)
            task_id = kb.create_task(
                conn,
                title=f"bounded unit {index}",
                assignee="worker",
                request_id="request-bounded",
                root_task_id="root-bounded",
                idempotency_key=f"request-bounded:{index}",
                request_card_limit=6,
            )
            return "created", task_id
        except ValueError as exc:
            assert "card budget exhausted" in str(exc)
            return "limited", ""
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        outcomes = list(pool.map(create_once, range(workers)))
    assert sum(kind == "created" for kind, _ in outcomes) == 6
    assert sum(kind == "limited" for kind, _ in outcomes) == 4


def test_dependency_depth_limit_is_enforced_in_kernel(bounded_board):
    with kb.connect() as conn:
        root = kb.create_task(
            conn,
            title="root",
            assignee="worker",
            request_id="request-depth",
            root_task_id="root-depth",
            request_card_limit=6,
            max_dependency_depth=3,
        )
        parent = root
        for depth in range(1, 4):
            parent = kb.create_task(
                conn,
                title=f"depth {depth}",
                assignee="worker",
                parents=[parent],
                request_card_limit=6,
                max_dependency_depth=3,
            )
            assert kb.get_task(conn, parent).orchestration_depth == depth
        with pytest.raises(ValueError, match="dependency depth"):
            kb.create_task(
                conn,
                title="too deep",
                assignee="worker",
                parents=[parent],
                request_card_limit=6,
                max_dependency_depth=3,
            )
