import asyncio
from pathlib import Path
import time


from gateway.config import Platform
from gateway.platforms.base import SendResult
from gateway.run import GatewayRunner
from hermes_cli import kanban_db as kb


class RecordingAdapter:
    def __init__(self):
        self.sent = []
        self.woken = []

    async def send(self, chat_id, text, metadata=None):
        self.sent.append({"chat_id": chat_id, "text": text, "metadata": metadata or {}})

    async def handle_message(self, event):
        self.woken.append(event)

    @staticmethod
    def extract_local_files(text):
        return [], text


class DisconnectedAdapters(dict):
    """Expose a platform during collection, then simulate disconnect on get()."""

    def get(self, key, default=None):
        return None


async def _run_one_notifier_tick(monkeypatch, runner):
    real_sleep = asyncio.sleep

    async def fake_sleep(delay):
        if delay == 5:
            return None
        runner._running = False
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    await runner._kanban_notifier_watcher(interval=1)


def _make_runner(adapter):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._kanban_sub_fail_counts = {}
    return runner


def _create_completed_subscription(summary="done once"):
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="notify once", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
        kb.complete_task(conn, tid, summary=summary)
        return tid
    finally:
        conn.close()


def _unseen_terminal_events(tid):
    conn = kb.connect()
    try:
        _, events = kb.unseen_events_for_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            kinds=["completed", "blocked", "gave_up", "crashed", "timed_out"],
        )
        return events
    finally:
        conn.close()


def _outbox_rows(tid, chat_id="chat-1"):
    conn = kb.connect()
    try:
        return [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM kanban_report_outbox "
                "WHERE task_id = ? AND chat_id = ? ORDER BY id",
                (tid, chat_id),
            ).fetchall()
        ]
    finally:
        conn.close()


def test_kanban_notifier_dedupes_board_slugs_pointing_to_same_db(tmp_path, monkeypatch):
    db_path = tmp_path / "shared-kanban.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    kb.write_board_metadata("alias-a", name="Alias A")
    kb.write_board_metadata("alias-b", name="Alias B")

    tid = _create_completed_subscription()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1
    assert "Kanban" in adapter.sent[0]["text"]
    assert tid in adapter.sent[0]["text"]


def test_kanban_notifier_claim_prevents_second_watcher_send(tmp_path, monkeypatch):
    db_path = tmp_path / "single-owner.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    tid = _create_completed_subscription()

    adapter1 = RecordingAdapter()
    adapter2 = RecordingAdapter()

    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter1)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter2)))

    assert len(adapter1.sent) == 1
    assert adapter2.sent == []


def test_kanban_notifier_reports_block_loop_escalation(tmp_path, monkeypatch):
    db_path = tmp_path / "block-loop.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn, title="looping task", assignee="worker",
            session_id="discord-origin-session",
        )
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1",
            chat_type="private",
        )
        assert kb.block_task(conn, tid, reason="need review", kind="needs_input")
        assert kb.unblock_task(conn, tid)
        assert kb.block_task(conn, tid, reason="still need review", kind="needs_input")
        assert kb.get_task(conn, tid).status == "triage"
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    texts = [row["text"] for row in adapter.sent]
    assert any("blocked" in text for text in texts)
    assert any("escalated to triage" in text for text in texts)
    assert len(adapter.woken) == 2
    rows = _outbox_rows(tid)
    assert {row["event_kind"] for row in rows} == {"blocked", "block_loop_detected"}
    assert all(row["wake_status"] == "woken" for row in rows)


def test_kanban_notifier_persists_if_adapter_disconnects(tmp_path, monkeypatch):
    db_path = tmp_path / "adapter-disconnect.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = DisconnectedAdapters({Platform.TELEGRAM: RecordingAdapter()})
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert _unseen_terminal_events(tid) == []
    rows = _outbox_rows(tid)
    assert len(rows) == 1
    assert rows[0]["status"] == "pending"
    assert rows[0]["attempts"] == 0


def test_kanban_db_path_is_test_isolated_from_real_home():
    hermes_home = Path(kb.kanban_home())
    production_db = Path.home() / ".hermes" / "kanban.db"
    assert kb.kanban_db_path().resolve() != production_db.resolve()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="x", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
    finally:
        conn.close()

    assert kb.kanban_db_path().resolve().is_relative_to(hermes_home.resolve())
    assert kb.kanban_db_path().resolve() != production_db.resolve()


class FailingAdapter:
    """Adapter whose send() always raises, simulating a transient send error."""

    def __init__(self):
        self.attempts = 0

    async def send(self, chat_id, text, metadata=None):
        self.attempts += 1
        raise RuntimeError("simulated send failure")


class FalseResultAdapter:
    def __init__(self):
        self.attempts = 0

    async def send(self, chat_id, text, metadata=None):
        self.attempts += 1
        return SendResult(success=False, error="simulated false result")


def test_kanban_notifier_treats_sendresult_false_as_failure(tmp_path, monkeypatch):
    db_path = tmp_path / "send-false.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    adapter = FalseResultAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert adapter.attempts == 1
    rows = _outbox_rows(tid)
    assert len(rows) == 1
    assert rows[0]["status"] == "pending"
    assert rows[0]["delivered_at"] is None


def test_kanban_notifier_keeps_outbox_on_send_exception(tmp_path, monkeypatch):
    """A raising adapter leaves a durable pending row for the next tick.

    This is the second rewind path (distinct from the adapter-disconnect path
    in test_kanban_notifier_rewinds_claim_if_adapter_disconnects). Here the
    adapter is connected and the send call actually fires; the claim must
    still rewind so the event isn't lost when send() raises mid-tick.
    """
    db_path = tmp_path / "send-failure.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    adapter = FailingAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # The event cursor advances only because a durable outbox row exists.
    assert adapter.attempts >= 1, "send should have been attempted at least once"
    assert _unseen_terminal_events(tid) == []
    rows = _outbox_rows(tid)
    assert len(rows) == 1
    assert rows[0]["status"] == "pending"
    assert rows[0]["attempts"] == 1


def test_kanban_notifier_retries_first_send_failure(tmp_path, monkeypatch):
    """A completed task is eventually reported after its first send fails."""
    db_path = tmp_path / "send-retry.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    failing = FailingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(failing)))
    assert failing.attempts == 1

    conn = kb.connect()
    try:
        conn.execute(
            "UPDATE kanban_report_outbox SET next_attempt_at = 0 "
            "WHERE task_id = ?",
            (tid,),
        )
    finally:
        conn.close()

    recovered = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(recovered)))

    assert len(recovered.sent) == 1
    rows = _outbox_rows(tid)
    assert rows[0]["status"] == "delivered"
    conn = kb.connect()
    try:
        assert kb.list_notify_subs(conn, tid) == []
    finally:
        conn.close()


def test_kanban_report_lease_recovers_after_process_restart(tmp_path, monkeypatch):
    """An unacknowledged send lease is reclaimable by a fresh process."""
    db_path = tmp_path / "report-restart.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    # No connected adapters: collect the terminal event into the durable
    # outbox without claiming it for delivery.
    staging_runner = _make_runner(None)
    staging_runner.adapters = {}
    asyncio.run(_run_one_notifier_tick(monkeypatch, staging_runner))
    now = int(time.time())
    conn = kb.connect()
    try:
        first = kb.claim_next_report(
            conn, platforms={"telegram"}, lease_seconds=2, now=now,
        )
        assert first is not None
        assert first["status"] == "sending"
    finally:
        conn.close()

    # Closing the connection simulates process death before acknowledgement.
    conn = kb.connect()
    try:
        recovered = kb.claim_next_report(
            conn, platforms={"telegram"}, lease_seconds=2, now=now + 3,
        )
        assert recovered is not None
        assert recovered["id"] == first["id"]
        assert recovered["claim_token"] != first["claim_token"]
        assert kb.ack_report_delivery(
            conn, recovered["id"], recovered["claim_token"],
        )
        assert kb.list_notify_subs(conn, tid) == []
    finally:
        conn.close()


def test_historical_report_is_suppressed_at_delivery_cutover(tmp_path, monkeypatch):
    """Legacy missed reports advance the cursor without messaging the user."""
    db_path = tmp_path / "historical-report.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn, title="legacy completion", assignee="worker",
            session_id="legacy-session",
        )
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1",
            chat_type="private",
        )
        kb.complete_task(conn, tid, summary="done")
        cutover = kb.report_delivery_cutover(conn)
        conn.execute(
            "UPDATE task_events SET created_at = ? "
            "WHERE task_id = ? AND kind = 'completed'",
            (cutover - 3600, tid),
        )
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert adapter.sent == []
    assert adapter.woken == []
    assert _outbox_rows(tid) == []
    conn = kb.connect()
    try:
        cursor = conn.execute(
            "SELECT last_event_id FROM kanban_notify_subs WHERE task_id = ?",
            (tid,),
        ).fetchone()[0]
        event_id = conn.execute(
            "SELECT id FROM task_events WHERE task_id = ? AND kind = 'completed'",
            (tid,),
        ).fetchone()[0]
    finally:
        conn.close()
    assert cursor == event_id


def test_staged_pre_cutover_report_is_preserved_as_suppressed(tmp_path, monkeypatch):
    db_path = tmp_path / "staged-historical-report.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="legacy completion", assignee="worker")
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1",
        )
        kb.complete_task(conn, tid, summary="done")
        event = conn.execute(
            "SELECT id FROM task_events WHERE task_id = ? AND kind = 'completed'",
            (tid,),
        ).fetchone()
        sub = kb.list_notify_subs(conn)[0]
        assert kb.stage_reports_for_sub(
            conn,
            sub=sub,
            old_cursor=0,
            new_cursor=event["id"],
            reports=[{
                "event_id": event["id"],
                "event_kind": "completed",
                "message": "legacy report",
                "metadata": {},
                "wake_payload": None,
            }],
        )
        cutover = kb.report_delivery_cutover(conn)
        conn.execute(
            "UPDATE task_events SET created_at = ? WHERE id = ?",
            (cutover - 3600, event["id"]),
        )
        assert kb.suppress_pre_cutover_reports(conn) == 1
        row = conn.execute(
            "SELECT status, wake_status FROM kanban_report_outbox"
        ).fetchone()
        health = kb.report_outbox_health(conn)
    finally:
        conn.close()
    assert tuple(row) == ("suppressed", "not_required")
    assert health["pending"] == 0
    assert health["suppressed"] == 1
    assert health["oldest_pending_age_seconds"] == 0


def test_recent_report_wakes_original_chat_type(tmp_path, monkeypatch):
    db_path = tmp_path / "recent-report.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn, title="Delegate this task to two workers", assignee="worker",
            session_id="recent-session",
        )
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1",
            chat_type="private",
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert len(adapter.sent) == 1
    assert len(adapter.woken) == 1
    assert adapter.woken[0].source.chat_type == "private"
    from agent.orchestration_policy import assess_request
    assert not assess_request(adapter.woken[0].text).allow_delegation
    assert _outbox_rows(tid)[0]["wake_status"] == "woken"


def test_notifier_redelivers_same_kind_on_dispatch_cycle(tmp_path, monkeypatch):
    """A retry cycle (crashed → reclaimed → crashed) notifies the user twice.

    Before #21398 the notifier auto-unsubscribed on any terminal event kind
    (gave_up / crashed / timed_out), so the second crash in a respawn cycle
    silently dropped — the subscription was already gone. This test pins the
    new contract: subscription survives non-final terminal events; the
    cursor handles dedup.

    Two crashes ten seconds apart on the same task — both should land on
    the adapter.
    """
    db_path = tmp_path / "redeliver-cycle.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="cycle test", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
        # First crash — fired by the dispatcher when the worker PID dies.
        kb._append_event(conn, tid, kind="crashed")
    finally:
        conn.close()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # First crash delivered.
    assert len(adapter.sent) == 1
    assert "crashed" in adapter.sent[0]["text"].lower()

    # Subscription survives — the cursor advanced past event #1, but the
    # row is still there.
    conn = kb.connect()
    try:
        subs = kb.list_notify_subs(conn, tid)
        assert len(subs) == 1, (
            "Subscription must survive a crashed event so a respawn-cycle "
            "second crash also notifies the user (issue #21398)."
        )

        # Second crash — same task, same dispatcher (or a respawn). Append
        # another event to simulate the dispatcher firing crashed a second
        # time during retry.
        kb._append_event(conn, tid, kind="crashed")
    finally:
        conn.close()

    # New tick: the second event has a fresh id past the cursor advance,
    # so it gets claimed and delivered.
    runner = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 2, (
        f"Second crashed event should also notify; got {len(adapter.sent)} "
        f"deliveries (texts: {[d['text'] for d in adapter.sent]})"
    )
    assert "crashed" in adapter.sent[1]["text"].lower()


def test_notifier_owning_profile_adapter_no_default_fallback(tmp_path, monkeypatch):
    """A subscription owned by a secondary profile whose profile-adapter
    registry entry EXISTS but lacks this platform must NOT fall back to the
    default profile's same-platform adapter — the notifier must route through
    the shared ``_authorization_adapter`` chokepoint, which forbids that
    fallback (gateway/authz_mixin.py). Delivering via the default profile's bot
    is the exact cross-profile mis-delivery this whole change exists to fix
    (`[230002] Bot can NOT be out of the chat`).

    Mutation check: reverting kanban_watchers.py's adapter selection to the old
    inline ``if adapter is None: adapter = self.adapters.get(plat)`` fallback
    makes this test FAIL (the default adapter receives the delivery).
    """
    db_path = tmp_path / "profile-no-fallback.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="owned by beta", assignee="worker")
        # Subscription is owned by profile "beta".
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-beta",
            notifier_profile="beta",
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    default_adapter = RecordingAdapter()
    other_adapter = RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    # Default profile has a telegram adapter …
    runner.adapters = {Platform.TELEGRAM: default_adapter}
    # … and profile "beta" HAS a non-empty registry entry (so it passes the
    # notifier's upstream skip-filter, which only skips owning profiles with NO
    # adapter at all), but that entry does NOT contain a telegram adapter — beta
    # connected a different platform (discord). The telegram sub owned by beta
    # must therefore resolve to NO adapter, not silently borrow the default
    # profile's telegram bot.
    runner._profile_adapters = {"beta": {Platform.DISCORD: other_adapter}}
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # The default profile's adapter must never receive beta's notification.
    assert default_adapter.sent == [], (
        "Owning-profile subscription must not fall back to the default "
        f"profile's adapter; got {default_adapter.sent!r}"
    )
    assert other_adapter.sent == [], (
        f"beta's discord adapter must not receive a telegram sub; got {other_adapter.sent!r}"
    )
    # The report remains durable and pending until beta's adapter connects.
    assert _unseen_terminal_events_for(tid, "chat-beta") == []
    rows = _outbox_rows(tid, "chat-beta")
    assert len(rows) == 1
    assert rows[0]["status"] == "pending"
    assert rows[0]["attempts"] == 0, (
        "An unavailable owning-profile route must not be leased and retried"
    )


def test_notifier_delivers_on_secondary_profile_only_platform(tmp_path, monkeypatch):
    """The drain includes platforms connected only by a secondary profile."""
    db_path = tmp_path / "secondary-only-platform.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="secondary delivery", assignee="worker")
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-beta",
            notifier_profile="beta",
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    beta_adapter = RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {}
    runner._profile_adapters = {
        "beta": {Platform.TELEGRAM: beta_adapter},
    }
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(beta_adapter.sent) == 1
    assert _outbox_rows(tid, "chat-beta")[0]["status"] == "delivered"


def test_notifier_named_active_profile_uses_default_adapter(tmp_path, monkeypatch):
    """The configured active profile is represented by ``runner.adapters``.

    Durable subscriptions retain its real profile name, so the notifier must
    normalize that name before consulting the shared authorization resolver;
    otherwise a healthy active-profile adapter is mistaken for a disconnected
    secondary profile and retried forever.
    """
    db_path = tmp_path / "named-active-profile.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="active delivery", assignee="worker")
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-active",
            notifier_profile="conductor",
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    active_adapter = RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: active_adapter}
    runner._profile_adapters = {}
    runner._kanban_notifier_profile = "conductor"
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(active_adapter.sent) == 1
    row = _outbox_rows(tid, "chat-active")[0]
    assert row["status"] == "delivered"
    assert row["attempts"] == 1


def _unseen_terminal_events_for(tid, chat_id):
    conn = kb.connect()
    try:
        _, events = kb.unseen_events_for_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id=chat_id,
            kinds=["completed", "blocked", "gave_up", "crashed", "timed_out"],
        )
        return events
    finally:
        conn.close()
