"""Kanban board watcher methods for GatewayRunner.

Extracted verbatim from ``gateway/run.py`` (god-file decomposition Phase 3).
These are the background-loop methods that subscribe to kanban boards, deliver
notifications/artifacts, and drive the multi-agent dispatcher. They use only
``self`` state, so they live on a mixin that ``GatewayRunner`` inherits — the
``self._kanban_*`` call sites resolve identically via the MRO, making this a
behavior-neutral move that lifts ~1,000 LOC out of run.py.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import time
from pathlib import Path
from typing import Any, Callable, Optional

from agent.i18n import t

# Match the logger run.py uses (logging.getLogger(__name__) where __name__ ==
# "gateway.run") so extracted log records keep their original logger name.
logger = logging.getLogger("gateway.run")


def _resolve_auto_decompose_settings(
    load_config: Callable[[], Any],
) -> "tuple[bool, int]":
    """Resolve the live (enabled, per_tick) auto-decompose settings.

    Read fresh from config on every dispatcher tick (#49638) so that flipping
    ``kanban.auto_decompose: false`` to STOP runaway fan-out takes effect on the
    next tick instead of requiring a gateway restart. Auto-decompose is a
    safety toggle — a user who sees it create and launch tasks they didn't
    intend reaches for this flag to halt it, and a stale boot-captured value
    silently ignoring that change is the bug reported in #49638.

    Fails **safe**: if the config read raises, return ``(False, 1)`` — a
    transient read error must never re-enable a feature the user turned off,
    nor fall back to the burst-prone default-on behaviour. ``per_tick`` is
    clamped to one task.
    """
    try:
        cfg = load_config()
    except Exception:
        return False, 1
    kcfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
    # Safety default is off: a triage card is not authorization to spend API
    # budget or launch a graph. Operators must opt in explicitly.
    enabled = bool(kcfg.get("auto_decompose", False))
    try:
        per_tick = int(kcfg.get("auto_decompose_per_tick", 1) or 1)
    except (TypeError, ValueError):
        per_tick = 1
    per_tick = min(1, max(1, per_tick))
    return enabled, per_tick


def _acquire_singleton_lock(lock_path) -> "tuple[Optional[object], str]":
    """Take an exclusive, non-blocking advisory lock for the sole dispatcher.

    Only one gateway process machine-wide may run the embedded kanban
    dispatcher: concurrent dispatchers double the reclaim frequency (each
    runs its own ``release_stale_claims`` → promote → dispatch loop), double
    claim-attempt events in the event log, and — with ``wal_autocheckpoint=0`` —
    concurrent manual WAL checkpoints can corrupt index pages. The
    ``dispatch_in_gateway`` config flag is the primary control; this lock is the
    backstop that survives config drift and same-profile restart races.

    Delegates to :func:`gateway.status._try_acquire_file_lock` (``fcntl`` on
    POSIX, ``msvcrt`` on Windows) so the guard is cross-platform.

    Returns ``(handle, "held")`` on success — the caller keeps the file handle
    for the process lifetime and **must** release it via
    :func:`_release_singleton_lock` when done. ``(None, "contended")`` when
    another process holds the lock (caller must NOT dispatch). ``(None,
    "unavailable")`` when locking cannot be performed (non-POSIX filesystem
    without flock, or the status.py helpers are unimportable) — caller falls
    back to config-only control.
    """
    try:
        from gateway.status import _try_acquire_file_lock  # deferred; same package
    except ImportError:
        return None, "unavailable"
    try:
        Path(lock_path).parent.mkdir(parents=True, exist_ok=True)
        handle = open(str(lock_path), "a+", encoding="utf-8")
    except OSError:
        return None, "unavailable"
    if not _try_acquire_file_lock(handle):
        handle.close()
        return None, "contended"
    return handle, "held"


def _release_singleton_lock(handle) -> None:
    """Release a dispatcher singleton lock acquired via :func:`_acquire_singleton_lock`."""
    if handle is None:
        return
    try:
        from gateway.status import _release_file_lock
        _release_file_lock(handle)
    except Exception:
        pass
    try:
        handle.close()
    except Exception:
        pass


class GatewayKanbanWatchersMixin:
    """Kanban watcher / notifier / dispatcher loops for GatewayRunner."""

    async def _kanban_notifier_watcher(self, interval: float = 5.0) -> None:
        """Stage terminal reports durably, then deliver them at least once.

        Collection and delivery are deliberately separate transactions. The
        subscription cursor advances only with an outbox insert; adapter
        success is acknowledged later. A process crash at any point therefore
        leaves either an unseen event or a replayable outbox row.
        """
        try:
            from hermes_cli.config import load_config as _load_config
            from hermes_cli import kanban_db as _kb
            from gateway.config import Platform as _Platform
            from agent.redact import redact_sensitive_text
        except Exception:
            logger.warning("kanban notifier: dependencies unavailable; disabled")
            return
        env_override = os.environ.get(
            "HERMES_KANBAN_DISPATCH_IN_GATEWAY", ""
        ).strip().lower()
        if env_override in {"0", "false", "no", "off"}:
            return
        try:
            cfg = _load_config() or {}
        except Exception as exc:
            logger.warning("kanban notifier: cannot load config (%s); disabled", exc)
            return
        kcfg = cfg.get("kanban") or {}
        if not kcfg.get("dispatch_in_gateway", True):
            return
        batch_size = min(100, max(1, int(kcfg.get("report_batch_size", 25) or 25)))
        cutover_grace = min(3600, max(
            0, int(kcfg.get("report_cutover_grace_seconds", 60) or 0),
        ))
        wake_cutoff = int(time.time()) - cutover_grace
        notifier_profile = getattr(self, "_kanban_notifier_profile", None)
        if not notifier_profile:
            notifier_profile = self._active_profile_name()
            self._kanban_notifier_profile = notifier_profile

        visible_kinds = (
            "completed", "failed", "blocked", "gave_up", "crashed",
            "timed_out", "status", "archived", "unblocked", "cancelled",
            "block_loop_detected", "stalled",
        )

        def _boards() -> list[str]:
            try:
                metas = _kb.list_boards(include_archived=False)
            except Exception:
                metas = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            slugs: list[str] = []
            seen: set[str] = set()
            for meta in metas:
                slug = meta.get("slug") or _kb.DEFAULT_BOARD
                try:
                    path = str(_kb.kanban_db_path(slug).resolve())
                except Exception:
                    path = f"slug:{slug}"
                if path in seen:
                    continue
                seen.add(path)
                slugs.append(slug)
            return slugs

        def _collect() -> list[dict]:
            deliveries: list[dict] = []
            for slug in _boards():
                try:
                    conn = _kb.connect(board=slug)
                except Exception:
                    logger.debug("kanban notifier: cannot open board %s", slug)
                    continue
                try:
                    for sub in _kb.list_notify_subs(conn):
                        owner = sub.get("notifier_profile") or None
                        if owner and owner != notifier_profile:
                            owner_adapters = getattr(
                                self, "_profile_adapters", {}
                            ).get(owner)
                            if not owner_adapters:
                                continue
                        old_cursor = int(sub.get("last_event_id") or 0)
                        cursor, events = _kb.unseen_events_for_sub(
                            conn,
                            task_id=sub["task_id"],
                            platform=sub["platform"],
                            chat_id=sub["chat_id"],
                            thread_id=sub.get("thread_id") or "",
                            kinds=visible_kinds,
                        )
                        if events:
                            deliveries.append({
                                "board": slug,
                                "sub": sub,
                                "old_cursor": old_cursor,
                                "cursor": cursor,
                                "events": events,
                                "task": _kb.get_task(conn, sub["task_id"]),
                                "report_cutover_at": _kb.report_delivery_cutover(conn),
                            })
                finally:
                    conn.close()
            return deliveries

        def _format_event(d: dict, ev: Any) -> Optional[dict]:
            sub = d["sub"]
            task = d["task"]
            if int(ev.created_at or 0) < (
                int(d["report_cutover_at"]) - cutover_grace
            ):
                return None
            kind = ev.kind
            title = (task.title if task else sub["task_id"])[:120]
            board_tag = f"[{d['board']}] " if d.get("board") else ""
            who = task.assignee if task and task.assignee else None
            tag = f"@{who} " if who else ""
            payload = ev.payload if isinstance(ev.payload, dict) else {}
            if kind == "completed":
                summary = str(payload.get("summary") or "").strip()
                if not summary and task and task.result:
                    summary = str(task.result).strip()
                first = summary.splitlines()[0][:200] if summary else ""
                suffix = f"\n{first}" if first else ""
                msg = f"✔ {board_tag}{tag}Kanban {sub['task_id']} done — {title}{suffix}"
            elif kind == "failed":
                reason = str(payload.get("reason") or "worker attempts exhausted")[:160]
                msg = f"✖ {board_tag}{tag}Kanban {sub['task_id']} failed: {reason}"
            elif kind == "cancelled":
                msg = f"■ {board_tag}{tag}Kanban {sub['task_id']} cancelled"
            elif kind == "blocked":
                reason = str(payload.get("reason") or "")[:160]
                msg = f"⏸ {board_tag}{tag}Kanban {sub['task_id']} blocked"
                if reason:
                    msg += f": {reason}"
            elif kind == "block_loop_detected":
                reason = str(payload.get("reason") or "repeated block")[:160]
                count = int(payload.get("recurrences") or 0)
                msg = (
                    f"⚠ {board_tag}{tag}Kanban {sub['task_id']} escalated to "
                    f"triage after {count or 'repeated'} blocks: {reason}"
                )
            elif kind == "stalled":
                reason = str(payload.get("reason") or "no legal continuation")[:160]
                msg = f"⚠ {board_tag}{tag}Kanban {sub['task_id']} stalled: {reason}"
            elif kind == "gave_up":
                terminal = str(payload.get("terminal_status") or "failed")
                msg = (
                    f"✖ {board_tag}{tag}Kanban {sub['task_id']} gave up "
                    f"after its bounded attempts ({terminal})"
                )
            elif kind == "crashed":
                msg = f"✖ {board_tag}{tag}Kanban {sub['task_id']} worker crashed; retry bounded"
            elif kind == "timed_out":
                limit = int(payload.get("limit_seconds") or 0)
                msg = f"⏱ {board_tag}{tag}Kanban {sub['task_id']} attempt timed out"
                if limit:
                    msg += f" ({limit}s)"
            elif kind == "status":
                msg = f"🔄 {board_tag}{tag}Kanban {sub['task_id']} → {payload.get('status', '')}"
            else:
                # archived/unblocked are cursor-visible but intentionally quiet.
                return None

            msg = redact_sensitive_text(msg, force=True)
            send_metadata: dict[str, Any] = {}
            if sub.get("thread_id"):
                send_metadata["thread_id"] = sub["thread_id"]
            terminal = bool(
                task and task.status in _kb.TERMINAL_STATUSES
            )
            internal = {
                "send_metadata": send_metadata,
                "event_payload": payload,
                "task_terminal": terminal,
            }
            wake_payload = None
            wake_kinds = {
                "completed", "failed", "gave_up", "crashed", "timed_out",
                "blocked", "cancelled", "block_loop_detected", "stalled",
            }
            session_id = getattr(task, "session_id", None) if task else None
            if (
                kind in wake_kinds
                and session_id
                and int(ev.created_at or 0) >= wake_cutoff
            ):
                wake_payload = {
                    "session_id": session_id,
                    "message": redact_sensitive_text(
                        f"Kanban task {sub['task_id']} emitted {kind}. "
                        "Inspect durable run evidence, aggregate the request, "
                        "and report the bounded outcome to the user.",
                        force=True,
                    ),
                }
            return {
                "event_id": int(ev.id),
                "event_kind": kind,
                "message": msg,
                "metadata": internal,
                "wake_payload": wake_payload,
            }

        def _stage(d: dict, reports: list[dict]) -> bool:
            conn = _kb.connect(board=d["board"])
            try:
                return _kb.stage_reports_for_sub(
                    conn,
                    sub=d["sub"],
                    old_cursor=d["old_cursor"],
                    new_cursor=d["cursor"],
                    reports=reports,
                )
            finally:
                conn.close()

        await asyncio.sleep(5)
        last_health_log = 0.0
        while self._running:
            try:
                deliveries = await asyncio.to_thread(_collect)
                for delivery in deliveries:
                    reports = [
                        report
                        for ev in delivery["events"]
                        if (report := _format_event(delivery, ev)) is not None
                    ]
                    await asyncio.to_thread(_stage, delivery, reports)

                delivery_routes: set[tuple[str, Optional[str]]] = set()
                for platform in getattr(self, "adapters", {}).keys():
                    if self._kanban_delivery_adapter(platform, None) is None:
                        continue
                    name = getattr(platform, "value", str(platform)).lower()
                    delivery_routes.add((name, None))
                    delivery_routes.add((name, notifier_profile))
                for profile, mapping in getattr(
                    self, "_profile_adapters", {},
                ).items():
                    if not isinstance(mapping, dict):
                        continue
                    for platform in mapping.keys():
                        if self._kanban_delivery_adapter(
                            platform, str(profile),
                        ) is None:
                            continue
                        name = getattr(platform, "value", str(platform)).lower()
                        delivery_routes.add((name, str(profile)))
                for slug in _boards():
                    await asyncio.to_thread(
                        self._suppress_pre_cutover_reports,
                        _kb,
                        slug,
                        cutover_grace,
                    )
                    await self._drain_kanban_report_outbox(
                        _kb, _Platform, slug, delivery_routes, batch_size,
                    )
                    await self._drain_kanban_wake_outbox(
                        _kb, _Platform, slug, delivery_routes, batch_size,
                    )
                    now_mono = time.monotonic()
                    if now_mono - last_health_log >= 300:
                        health = await asyncio.to_thread(
                            self._kanban_outbox_health, _kb, slug,
                        )
                        if health["pending"] or health["sending"] or health["wake_pending"]:
                            logger.info(
                                "kanban outbox health [%s]: pending=%d sending=%d "
                                "wake_pending=%d oldest_pending_seconds=%d",
                                slug, health["pending"], health["sending"],
                                health["wake_pending"],
                                health["oldest_pending_age_seconds"],
                            )
                        last_health_log = now_mono
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("kanban notifier: durable outbox tick failed")
            slept = 0.0
            while slept < max(1.0, interval) and self._running:
                step = min(1.0, max(1.0, interval) - slept)
                await asyncio.sleep(step)
                slept += step

    @staticmethod
    def _suppress_pre_cutover_reports(
        kb, board: str, grace_seconds: int,
    ) -> int:
        conn = kb.connect(board=board)
        try:
            return kb.suppress_pre_cutover_reports(
                conn, grace_seconds=grace_seconds,
            )
        finally:
            conn.close()

    @staticmethod
    def _kanban_outbox_health(kb, board: str) -> dict:
        conn = kb.connect(board=board)
        try:
            return kb.report_outbox_health(conn)
        finally:
            conn.close()

    def _kanban_delivery_adapter(
        self, platform, profile: Optional[str] = None,
    ):
        """Resolve the exact live adapter that owns an outbox route.

        Subscriptions stamp the configured active profile name, while the
        authorization resolver represents that profile with ``None`` and uses
        explicit names only for secondary-profile registries. Normalize that
        one representation difference, then keep all other routing fail-closed
        through the shared authorization chokepoint.
        """
        owner = (profile or "").strip() or None
        active = getattr(self, "_kanban_notifier_profile", None)
        if owner and active and owner == active:
            owner = None
        return self._authorization_adapter(platform, owner)

    @staticmethod
    def _claim_kanban_report(
        kb, board: str, routes: set[tuple[str, Optional[str]]],
    ) -> Optional[dict]:
        conn = kb.connect(board=board)
        try:
            return kb.claim_next_report(conn, delivery_routes=routes)
        finally:
            conn.close()

    @staticmethod
    def _finish_kanban_report(
        kb, board: str, row: dict, *, error: Optional[str] = None,
    ) -> bool:
        conn = kb.connect(board=board)
        try:
            if error is None:
                return kb.ack_report_delivery(
                    conn, row["id"], row["claim_token"],
                )
            return kb.fail_report_delivery(
                conn, row["id"], row["claim_token"], error,
            )
        finally:
            conn.close()

    async def _drain_kanban_report_outbox(
        self, kb, Platform, board: str,
        routes: set[tuple[str, Optional[str]]], batch_size: int,
    ) -> None:
        from agent.redact import redact_sensitive_text

        for _ in range(batch_size):
            row = await asyncio.to_thread(
                self._claim_kanban_report, kb, board, routes,
            )
            if row is None:
                return
            try:
                platform = Platform(str(row["platform"]).lower())
                adapter = self._kanban_delivery_adapter(
                    platform, row.get("notifier_profile") or None,
                )
                if adapter is None:
                    raise RuntimeError("delivery adapter unavailable")
                internal = row.get("metadata") or {}
                send_metadata = internal.get("send_metadata") or {}
                result = await adapter.send(
                    row["chat_id"], row["message"], metadata=send_metadata,
                )
                if result is not None and getattr(result, "success", True) is False:
                    detail = getattr(result, "error", None) or "send returned success=False"
                    raise RuntimeError(str(detail))
                acked = await asyncio.to_thread(
                    self._finish_kanban_report, kb, board, row,
                )
                if not acked:
                    continue
                if row.get("event_kind") == "completed":
                    try:
                        conn = kb.connect(board=board)
                        try:
                            task = kb.get_task(conn, row["task_id"])
                        finally:
                            conn.close()
                        await self._deliver_kanban_artifacts(
                            adapter=adapter,
                            chat_id=row["chat_id"],
                            metadata=send_metadata,
                            event_payload=internal.get("event_payload"),
                            task=task,
                        )
                    except Exception:
                        logger.warning(
                            "kanban notifier: artifact delivery failed for outbox=%s",
                            row["id"], exc_info=True,
                        )
            except Exception as exc:
                safe_error = redact_sensitive_text(
                    f"{type(exc).__name__}: {exc}", force=True,
                )[:500]
                await asyncio.to_thread(
                    self._finish_kanban_report,
                    kb,
                    board,
                    row,
                    error=safe_error,
                )
                logger.warning(
                    "kanban notifier: report outbox=%s attempt=%s failed: %s",
                    row["id"], row.get("attempts"), safe_error,
                )

    @staticmethod
    def _claim_kanban_wake(
        kb, board: str, routes: set[tuple[str, Optional[str]]],
    ) -> Optional[dict]:
        conn = kb.connect(board=board)
        try:
            return kb.claim_next_wake(conn, delivery_routes=routes)
        finally:
            conn.close()

    @staticmethod
    def _finish_kanban_wake(
        kb, board: str, row: dict, *, error: Optional[str] = None,
    ) -> bool:
        conn = kb.connect(board=board)
        try:
            if error is None:
                return kb.ack_report_wake(
                    conn, row["id"], row["wake_claim_token"],
                )
            return kb.fail_report_wake(
                conn, row["id"], row["wake_claim_token"], error,
            )
        finally:
            conn.close()

    async def _drain_kanban_wake_outbox(
        self, kb, Platform, board: str,
        routes: set[tuple[str, Optional[str]]], batch_size: int,
    ) -> None:
        from agent.redact import redact_sensitive_text
        from gateway.session import SessionSource
        from gateway.platforms.base import MessageEvent, MessageType

        for _ in range(batch_size):
            row = await asyncio.to_thread(
                self._claim_kanban_wake, kb, board, routes,
            )
            if row is None:
                return
            try:
                platform = Platform(str(row["platform"]).lower())
                adapter = self._kanban_delivery_adapter(
                    platform, row.get("notifier_profile") or None,
                )
                if adapter is None:
                    raise RuntimeError("wake adapter unavailable")
                wake = row.get("wake_payload") or {}
                source = SessionSource(
                    platform=platform,
                    chat_id=row["chat_id"],
                    chat_type=row.get("chat_type") or "group",
                    thread_id=row.get("thread_id") or None,
                    user_id=row.get("user_id"),
                    profile=row.get("notifier_profile") or None,
                )
                await adapter.handle_message(MessageEvent(
                    text=str(wake.get("message") or "Kanban result available."),
                    message_type=MessageType.TEXT,
                    source=source,
                    internal=True,
                ))
                await asyncio.to_thread(
                    self._finish_kanban_wake, kb, board, row,
                )

            except Exception as exc:
                safe_error = redact_sensitive_text(
                    f"{type(exc).__name__}: {exc}", force=True,
                )[:500]
                await asyncio.to_thread(
                    self._finish_kanban_wake,
                    kb,
                    board,
                    row,
                    error=safe_error,
                )
                logger.warning(
                    "kanban notifier: wake outbox=%s attempt=%s failed: %s",
                    row["id"], row.get("wake_attempts"), safe_error,
                )

    # Compatibility helpers retained for extensions that used the original
    # cursor-based notifier. The durable outbox path advances cursors while
    # staging and acknowledges terminal subscriptions atomically.
    def _kanban_advance(
        self, sub: dict, cursor: int, board: Optional[str] = None,
    ) -> None:
        from hermes_cli import kanban_db as _kb

        conn = _kb.connect(board=board)
        try:
            _kb.advance_notify_cursor(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                new_cursor=cursor,
            )
        finally:
            conn.close()

    def _kanban_unsub(self, sub: dict, board: Optional[str] = None) -> None:
        from hermes_cli import kanban_db as _kb

        conn = _kb.connect(board=board)
        try:
            _kb.remove_notify_sub(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
            )
        finally:
            conn.close()

    def _kanban_rewind(
        self,
        sub: dict,
        claimed_cursor: int,
        old_cursor: int,
        board: Optional[str] = None,
    ) -> None:
        from hermes_cli import kanban_db as _kb

        conn = _kb.connect(board=board)
        try:
            _kb.rewind_notify_cursor(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                claimed_cursor=claimed_cursor,
                old_cursor=old_cursor,
            )
        finally:
            conn.close()

    async def _deliver_kanban_artifacts(
        self,
        *,
        adapter,
        chat_id: str,
        metadata: dict,
        event_payload: Optional[dict],
        task,
    ) -> None:
        """Upload artifact files referenced by a completed kanban task.

        Workers passing ``kanban_complete(artifacts=[...])`` ship absolute
        file paths through the completion event so downstream humans get
        the deliverable as a native upload instead of a path printed in
        chat.

        Sources scanned, in priority order:
          1. ``event_payload['artifacts']`` (explicit list — preferred)
          2. ``event_payload['summary']`` (truncated first line)
          3. ``task.result`` (legacy fallback)

        Files are deduplicated, missing files are silently skipped (the
        path may have been mentioned for reference only), and delivery
        errors are logged but do not break the notifier loop.
        """
        from pathlib import Path as _Path

        candidates: list[str] = []
        seen: set[str] = set()

        def _extract_paths(text: str) -> list[str]:
            extracted = adapter.extract_local_files(text)
            if not isinstance(extracted, (tuple, list)) or not extracted:
                return []
            paths = extracted[0]
            if not isinstance(paths, (tuple, list, set)):
                return []
            return [path for path in paths if isinstance(path, str)]

        def _add(path: str) -> None:
            if not path:
                return
            expanded = os.path.expanduser(path)
            if expanded in seen:
                return
            if not os.path.isfile(expanded):
                return
            seen.add(expanded)
            candidates.append(expanded)

        # 1. Explicit artifacts list in payload.
        if isinstance(event_payload, dict):
            raw = event_payload.get("artifacts")
            if isinstance(raw, (list, tuple)):
                for item in raw:
                    if isinstance(item, str):
                        _add(item)

            # 2. Paths embedded in the payload summary.
            summary = event_payload.get("summary")
            if isinstance(summary, str) and summary:
                for p in _extract_paths(summary):
                    _add(p)

        # 3. Legacy: paths embedded in task.result.
        if task is not None and getattr(task, "result", None):
            result_text = str(task.result)
            for p in _extract_paths(result_text):
                _add(p)

        if not candidates:
            return

        from gateway.platforms.base import BasePlatformAdapter
        candidates = BasePlatformAdapter.filter_local_delivery_paths(candidates)
        if not candidates:
            return

        _IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
        _VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".3gp"}

        from urllib.parse import quote as _quote

        # Partition images so they ride a single send_multiple_images call
        # on platforms that support batch image uploads (Signal/Slack RPCs).
        image_paths = [p for p in candidates if _Path(p).suffix.lower() in _IMAGE_EXTS]
        other_paths = [p for p in candidates if _Path(p).suffix.lower() not in _IMAGE_EXTS]

        if image_paths:
            try:
                batch = [(f"file://{_quote(p)}", "") for p in image_paths]
                await adapter.send_multiple_images(
                    chat_id=chat_id, images=batch, metadata=metadata,
                )
            except Exception as exc:
                logger.warning(
                    "kanban notifier: image batch upload failed: %s", exc,
                )

        for path in other_paths:
            ext = _Path(path).suffix.lower()
            try:
                if ext in _VIDEO_EXTS:
                    await adapter.send_video(
                        chat_id=chat_id, video_path=path, metadata=metadata,
                    )
                else:
                    await adapter.send_document(
                        chat_id=chat_id, file_path=path, metadata=metadata,
                    )
            except Exception as exc:
                logger.warning(
                    "kanban notifier: artifact upload (%s) failed: %s",
                    path, exc,
                )

    async def _kanban_dispatcher_watcher(self) -> None:
        """Embedded kanban dispatcher — one tick every `dispatch_interval_seconds`.

        Gated by `kanban.dispatch_in_gateway` in config.yaml (default True).
        When true, the gateway hosts the single dispatcher for this profile:
        no separate `hermes kanban daemon` process needed. When false, the
        loop exits immediately and an external daemon is expected.

        Each tick calls :func:`kanban_db.dispatch_once` inside
        ``asyncio.to_thread`` so the SQLite WAL lock never blocks the
        event loop. Failures in one tick don't stop subsequent ticks —
        same pattern as `_kanban_notifier_watcher`.

        Shutdown: the loop checks ``self._running`` between ticks; gateway
        stop() flips it to False and cancels pending tasks, and the
        in-flight ``to_thread`` returns on its own after the current
        ``dispatch_once`` call finishes (typically <1ms on an idle board).
        """
        # Read config once at boot. If the user flips the flag later, they
        # restart the gateway; same pattern as every other background
        # watcher here. Honours HERMES_KANBAN_DISPATCH_IN_GATEWAY env var
        # as an escape hatch (false-y value disables without editing YAML).
        try:
            from hermes_cli.config import load_config as _load_config
        except Exception:
            logger.warning("kanban dispatcher: config loader unavailable; disabled")
            return
        env_override = os.environ.get("HERMES_KANBAN_DISPATCH_IN_GATEWAY", "").strip().lower()
        if env_override in {"0", "false", "no", "off"}:
            logger.info("kanban dispatcher: disabled via HERMES_KANBAN_DISPATCH_IN_GATEWAY env")
            return

        try:
            cfg = _load_config()
        except Exception as exc:
            logger.warning("kanban dispatcher: cannot load config (%s); disabled", exc)
            return
        kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
        if not kanban_cfg.get("dispatch_in_gateway", True):
            logger.info(
                "kanban dispatcher: disabled via config kanban.dispatch_in_gateway=false"
            )
            return

        try:
            from hermes_cli import kanban_db as _kb
        except Exception:
            logger.warning("kanban dispatcher: kanban_db not importable; dispatcher disabled")
            return

        # Single-dispatcher backstop. dispatch_in_gateway defaults to true, so a
        # new profile gateway (or a same-profile restart race) can silently
        # start a second dispatcher; concurrent dispatchers double reclaim
        # frequency, double claim-attempt events, and — with
        # wal_autocheckpoint=0 — concurrent manual WAL checkpoints can corrupt
        # index pages. The lock lives at the machine-global kanban root
        # (shared across profiles by design), so it serialises ALL gateways.
        self._kanban_dispatcher_lock_handle = None
        _lock_path = _kb.kanban_home() / "kanban" / ".dispatcher.lock"
        _lock_handle, _lock_state = _acquire_singleton_lock(_lock_path)
        if _lock_state == "contended":
            logger.info(
                "kanban dispatcher: another gateway already holds the dispatcher "
                "lock (%s); this gateway will NOT dispatch.", _lock_path,
            )
            return
        if _lock_state == "held":
            self._kanban_dispatcher_lock_handle = _lock_handle  # hold for process lifetime
            logger.info("kanban dispatcher: holding singleton dispatcher lock (%s)", _lock_path)
        else:
            logger.warning(
                "kanban dispatcher: advisory lock unavailable at %s; proceeding "
                "on config control alone.", _lock_path,
            )

        try:
            interval = float(kanban_cfg.get("dispatch_interval_seconds", 60) or 60)
        except (ValueError, TypeError):
            logger.warning(
                "kanban dispatcher: invalid dispatch_interval_seconds=%r, using default 60",
                kanban_cfg.get("dispatch_interval_seconds"),
            )
            interval = 60.0
        interval = max(interval, 1.0)  # sanity floor — tighter than this is a footgun

        # Read max_spawn config to limit concurrent kanban tasks
        max_spawn = kanban_cfg.get("max_spawn", None)
        if max_spawn is not None:
            logger.info(f"kanban dispatcher: max_spawn={max_spawn}")

        # Cap the number of simultaneously running tasks so slow workers
        # (local LLMs, resource-constrained hosts) don't pile up and time
        # out. When set, the dispatcher skips spawning when the board
        # already has this many tasks in 'running' status.
        raw_max_in_progress = kanban_cfg.get("max_in_progress", None)
        max_in_progress = None
        if raw_max_in_progress is not None:
            try:
                max_in_progress = int(raw_max_in_progress)
            except (TypeError, ValueError):
                logger.warning(
                    "kanban dispatcher: invalid kanban.max_in_progress=%r; ignoring",
                    raw_max_in_progress,
                )
                max_in_progress = None
            else:
                if max_in_progress < 1:
                    logger.warning(
                        "kanban dispatcher: kanban.max_in_progress=%r is below 1; ignoring",
                        raw_max_in_progress,
                    )
                    max_in_progress = None
                else:
                    logger.info(f"kanban dispatcher: max_in_progress={max_in_progress}")

        raw_failure_limit = kanban_cfg.get("failure_limit", _kb.DEFAULT_FAILURE_LIMIT)
        try:
            failure_limit = int(raw_failure_limit)
        except (TypeError, ValueError):
            logger.warning(
                "kanban dispatcher: invalid kanban.failure_limit=%r; using default %d",
                raw_failure_limit,
                _kb.DEFAULT_FAILURE_LIMIT,
            )
            failure_limit = _kb.DEFAULT_FAILURE_LIMIT
        if failure_limit < 1:
            logger.warning(
                "kanban dispatcher: kanban.failure_limit=%r is below 1; using default %d",
                raw_failure_limit,
                _kb.DEFAULT_FAILURE_LIMIT,
            )
            failure_limit = _kb.DEFAULT_FAILURE_LIMIT

        # Read stale_timeout_seconds — 0 disables stale detection.
        raw_stale = kanban_cfg.get("dispatch_stale_timeout_seconds", 0)
        try:
            stale_timeout_seconds = int(raw_stale or 0)
        except (TypeError, ValueError):
            logger.warning(
                "kanban dispatcher: invalid kanban.dispatch_stale_timeout_seconds=%r; "
                "disabling stale detection",
                raw_stale,
            )
            stale_timeout_seconds = 0

        # Read kanban.default_assignee — fallback profile for tasks
        # created without an explicit assignee (e.g. via the dashboard).
        # When set, the dispatcher applies it to unassigned ready tasks
        # instead of skipping them indefinitely (#27145). Empty string
        # (the schema default) means "no fallback, keep skipping" —
        # backward-compatible with existing installs.
        default_assignee = (kanban_cfg.get("default_assignee") or "").strip() or None
        if default_assignee:
            logger.info(
                "kanban dispatcher: default_assignee=%r (unassigned ready tasks "
                "will route to this profile)",
                default_assignee,
            )

        # Read kanban.max_in_progress_per_profile — per-profile concurrency
        # cap (#21582). When set, no single profile gets more than N
        # workers running at once, even if the global max_in_progress
        # would allow it. Prevents one profile's local model / API quota
        # / browser pool from being overwhelmed by a fan-out.
        raw_per_profile = kanban_cfg.get("max_in_progress_per_profile", None)
        max_in_progress_per_profile = None
        if raw_per_profile is not None:
            try:
                max_in_progress_per_profile = int(raw_per_profile)
            except (TypeError, ValueError):
                logger.warning(
                    "kanban dispatcher: invalid kanban.max_in_progress_per_profile=%r; ignoring",
                    raw_per_profile,
                )
                max_in_progress_per_profile = None
            else:
                if max_in_progress_per_profile < 1:
                    logger.warning(
                        "kanban dispatcher: kanban.max_in_progress_per_profile=%r is below 1; ignoring",
                        raw_per_profile,
                    )
                    max_in_progress_per_profile = None
                else:
                    logger.info(
                        "kanban dispatcher: max_in_progress_per_profile=%d",
                        max_in_progress_per_profile,
                    )

        # Initial delay so the gateway finishes wiring adapters before the
        # dispatcher spawns workers (those workers may hit gateway notify
        # subscriptions etc.). Matches the notifier watcher's delay.
        await asyncio.sleep(5)

        # Health telemetry mirrored from `_cmd_daemon`: warn when ready
        # queue is non-empty but spawns are 0 for N consecutive ticks —
        # usually means broken PATH, missing venv, or credential loss.
        HEALTH_WINDOW = 6
        bad_ticks = 0
        last_warn_at = 0
        last_health_at = 0
        # Avoid hot-looping corrupt-looking board DBs, but do not suppress
        # same-fingerprint retries forever: transient WAL/open races can
        # surface as "database disk image is malformed" for one tick.
        CORRUPT_BOARD_RETRY_AFTER_SECONDS = 300
        disabled_corrupt_boards: dict[
            str, tuple[tuple[str, int | None, int | None], float]
        ] = {}

        def _board_db_fingerprint(slug: str) -> tuple[str, int | None, int | None]:
            path = _kb.kanban_db_path(slug)
            try:
                resolved = str(path.expanduser().resolve())
            except Exception:
                resolved = str(path)
            try:
                stat = path.stat()
            except OSError:
                return (resolved, None, None)
            return (resolved, stat.st_mtime_ns, stat.st_size)

        def _is_corrupt_board_db_error(exc: Exception) -> bool:
            corrupt_guard_error = getattr(_kb, "KanbanDbCorruptError", None)
            if corrupt_guard_error is not None and isinstance(exc, corrupt_guard_error):
                return True
            if not isinstance(exc, sqlite3.DatabaseError):
                return False
            msg = str(exc).lower()
            return (
                "file is not a database" in msg
                or "database disk image is malformed" in msg
            )

        def _tick_once_for_board(slug: str) -> "Optional[object]":
            """Run one dispatch_once for a specific board.

            Runs in a worker thread via `asyncio.to_thread`. `board=slug`
            is passed through `dispatch_once` so `resolve_workspace` and
            `_default_spawn` see the right paths. The per-board DB is
            opened explicitly so concurrent boards never share a
            connection handle or accidentally claim across each other.
            """
            conn = None
            fingerprint = _board_db_fingerprint(slug)
            disabled_entry = disabled_corrupt_boards.get(slug)
            if disabled_entry is not None:
                disabled_fingerprint, disabled_at = disabled_entry
                age = time.monotonic() - disabled_at
                if (
                    disabled_fingerprint == fingerprint
                    and age < CORRUPT_BOARD_RETRY_AFTER_SECONDS
                ):
                    return None
                if disabled_fingerprint == fingerprint:
                    logger.info(
                        "kanban dispatcher: board %s database fingerprint unchanged "
                        "after %.0fs quarantine; retrying dispatch",
                        slug,
                        age,
                    )
                else:
                    logger.info(
                        "kanban dispatcher: board %s database changed; retrying dispatch",
                        slug,
                    )
                disabled_corrupt_boards.pop(slug, None)
            try:
                conn = _kb.connect(board=slug)
                # `connect()` runs the schema + idempotent migration on
                # first open per process; the previous explicit
                # `init_db()` call here busted the per-process cache and
                # re-ran the migration on a second connection, racing
                # the first. See the matching comment in
                # `_kanban_notifier_watcher` and issue #21378.
                result = _kb.dispatch_once(
                    conn,
                    board=slug,
                    max_spawn=max_spawn,
                    max_in_progress=max_in_progress,
                    failure_limit=failure_limit,
                    stale_timeout_seconds=stale_timeout_seconds,
                    default_assignee=default_assignee,
                    max_in_progress_per_profile=max_in_progress_per_profile,
                )
                stalled = _kb.reconcile_silent_subscriptions(conn)
                if stalled:
                    logger.warning(
                        "kanban dispatcher [%s]: reported %d stalled subscribed request(s)",
                        slug,
                        stalled,
                    )
                return result
            except sqlite3.DatabaseError as exc:
                if _is_corrupt_board_db_error(exc):
                    disabled_corrupt_boards[slug] = (fingerprint, time.monotonic())
                    logger.error(
                        "kanban dispatcher: board %s database %s is not a valid "
                        "SQLite database; pausing dispatch for this board until "
                        "the file changes, the gateway restarts, or the "
                        "quarantine timer expires. Move or restore the file, "
                        "then run `hermes kanban init` if you need a fresh board.",
                        slug,
                        fingerprint[0],
                    )
                    return None
                logger.exception("kanban dispatcher: tick failed on board %s", slug)
                return None
            except Exception as exc:
                if _is_corrupt_board_db_error(exc):
                    disabled_corrupt_boards[slug] = (fingerprint, time.monotonic())
                    logger.error(
                        "kanban dispatcher: board %s database %s is not a valid "
                        "SQLite database; pausing dispatch for this board until "
                        "the file changes, the gateway restarts, or the "
                        "quarantine timer expires. Move or restore the file, "
                        "then run `hermes kanban init` if you need a fresh board.",
                        slug,
                        fingerprint[0],
                    )
                    return None
                logger.exception("kanban dispatcher: tick failed on board %s", slug)
                return None
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        def _tick_once() -> "list[tuple[str, Optional[object]]]":
            """Run one dispatch_once per board. Returns (slug, result) pairs.

            Enumerating boards on every tick keeps the dispatcher honest
            when users create a new board mid-run: no restart required,
            the next tick picks it up automatically.
            """
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            out: list[tuple[str, "Optional[object]"]] = []
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                out.append((slug, _tick_once_for_board(slug)))
            return out

        def _ready_nonempty() -> bool:
            """Cheap probe: is there at least one ready+assigned+unclaimed
            task on ANY board whose assignee maps to a real Hermes profile
            (i.e. one the dispatcher would actually spawn for)?

            Tasks assigned to control-plane lanes (e.g. ``orion-cc``,
            ``orion-research``) are pulled by terminals via
            ``claim_task`` directly and never spawnable, so a queue full
            of those is "correctly idle", not "stuck". Filtering them out
            here keeps the stuck-warn fire only on real failures (broken
            PATH, missing venv, credential loss for a real Hermes profile).
            """
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                conn = None
                try:
                    conn = _kb.connect(board=slug)
                    if _kb.has_spawnable_ready(conn):
                        return True
                    if _kb.has_spawnable_review(conn):
                        return True
                except Exception:
                    continue
                finally:
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass
            return False

        def _health_snapshots() -> "list[tuple[str, dict]]":
            """Collect content-free orchestration health for operator logs."""
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            snapshots: list[tuple[str, dict]] = []
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                if slug in disabled_corrupt_boards:
                    continue
                conn = None
                try:
                    conn = _kb.connect(board=slug)
                    snapshots.append((slug, _kb.orchestration_health(conn)))
                except Exception:
                    logger.debug(
                        "kanban dispatcher: health snapshot unavailable on board %s",
                        slug,
                    )
                finally:
                    if conn is not None:
                        conn.close()
            return snapshots

        # Auto-decompose: turn fresh triage tasks into ready workgraphs
        # before the dispatcher fans out workers. Gated by
        # ``kanban.auto_decompose`` (default False). When explicitly enabled,
        # ``kanban.auto_decompose_per_tick`` is hard-capped at 1 so a bulk-load
        # of triage tasks doesn't burst-spend the aux LLM in one tick;
        # remainder defers to subsequent ticks.
        #
        # The flag is re-read from config EVERY tick (#49638) rather than
        # captured once at boot. Auto-decompose is a safety toggle: a user who
        # sees it fan out and run tasks they didn't intend reaches for
        # ``kanban.auto_decompose: false`` to STOP it — and that must take
        # effect on the next tick, not require a gateway restart. (Reported:
        # auto-decompose created and launched destructive tasks while the user
        # was still typing the task description, and the flag "couldn't be
        # disabled" because the gateway had captured its boot-time value.)
        def _read_auto_decompose_settings() -> tuple[bool, int]:
            """Re-resolve (enabled, per_tick) from current config each tick."""
            return _resolve_auto_decompose_settings(_load_config)

        def _auto_decompose_tick(auto_decompose_per_tick: int) -> int:
            """Run the auto-decomposer for up to N triage tasks across all
            boards. Returns the number of triage tasks that were
            successfully decomposed or specified this tick.
            """
            try:
                from hermes_cli import kanban_decompose as _decomp
            except Exception as exc:  # pragma: no cover
                logger.warning(
                    "kanban auto-decompose: import failed (%s); skipping", exc,
                )
                return 0
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            attempted = 0
            successes = 0
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                if attempted >= auto_decompose_per_tick:
                    break
                # Pin this board for the duration of the call — same
                # pattern as the dashboard specify endpoint. The
                # decomposer module connects with no board kwarg and
                # relies on the env var.
                prev_env = os.environ.get("HERMES_KANBAN_BOARD")
                try:
                    os.environ["HERMES_KANBAN_BOARD"] = slug
                    try:
                        triage_ids = _decomp.list_triage_ids()
                    except Exception as exc:
                        logger.debug(
                            "kanban auto-decompose: list_triage_ids failed on board %s (%s)",
                            slug, exc,
                        )
                        triage_ids = []
                    for tid in triage_ids:
                        if attempted >= auto_decompose_per_tick:
                            break
                        attempted += 1
                        try:
                            outcome = _decomp.decompose_task(
                                tid, author="auto-decomposer",
                            )
                        except Exception:
                            logger.exception(
                                "kanban auto-decompose: decompose_task crashed on %s",
                                tid,
                            )
                            continue
                        if outcome.ok:
                            successes += 1
                            if outcome.fanout and outcome.child_ids:
                                logger.info(
                                    "kanban auto-decompose [%s]: %s → %d children",
                                    slug, tid, len(outcome.child_ids),
                                )
                            else:
                                logger.info(
                                    "kanban auto-decompose [%s]: %s → single task (no fanout)",
                                    slug, tid,
                                )
                        else:
                            # Common no-op reasons (no aux client configured) shouldn't
                            # spam logs every tick. Log at debug.
                            logger.debug(
                                "kanban auto-decompose [%s]: %s skipped: %s",
                                slug, tid, outcome.reason,
                            )
                finally:
                    if prev_env is None:
                        os.environ.pop("HERMES_KANBAN_BOARD", None)
                    else:
                        os.environ["HERMES_KANBAN_BOARD"] = prev_env
            return successes

        logger.info(
            "kanban dispatcher: embedded in gateway (interval=%.1fs)", interval
        )
        while self._running:
            try:
                # Reap zombie children before per-board work so a board DB
                # failure cannot block cleanup of unrelated workers.
                pids = await asyncio.to_thread(_kb.reap_worker_zombies)
                if pids:
                    logger.info(
                        "kanban dispatcher: reaped %d zombie worker(s), pids=%s",
                        len(pids),
                        pids,
                    )
            except Exception:
                logger.exception("kanban dispatcher: zombie reaper failed")

            try:
                # Re-read the auto-decompose toggle live each tick so a user
                # flipping kanban.auto_decompose=false to STOP runaway fan-out
                # takes effect on the next tick, not on gateway restart (#49638).
                _ad_enabled, _ad_per_tick = _read_auto_decompose_settings()
                if _ad_enabled:
                    await asyncio.to_thread(_auto_decompose_tick, _ad_per_tick)
                results = await asyncio.to_thread(_tick_once)
                any_spawned = False
                for slug, res in (results or []):
                    if res is not None:
                        spawned_n = len(getattr(res, "spawned", []) or [])
                        crashed_n = len(getattr(res, "crashed", []) or [])
                        timed_out_n = len(getattr(res, "timed_out", []) or [])
                        failed_dep_n = len(
                            getattr(res, "failed_dependencies", []) or []
                        )
                        auto_terminal_n = len(
                            getattr(res, "auto_blocked", []) or []
                        )
                        any_spawned = any_spawned or bool(spawned_n)
                        activity = any((
                            spawned_n, crashed_n, timed_out_n, failed_dep_n,
                            auto_terminal_n, getattr(res, "reclaimed", 0),
                            getattr(res, "promoted", 0),
                        ))
                    else:
                        activity = False
                    if activity:
                        # Quiet by default — only log when something actually
                        # happened, so an idle gateway stays silent.
                        logger.info(
                            "kanban dispatcher [%s]: spawned=%d reclaimed=%d "
                            "crashed=%d timed_out=%d promoted=%d "
                            "terminalized=%d failed_dependencies=%d",
                            slug,
                            spawned_n,
                            res.reclaimed,
                            crashed_n,
                            timed_out_n,
                            res.promoted,
                            auto_terminal_n,
                            failed_dep_n,
                        )
                now = int(time.time())
                if now - last_health_at >= 300:
                    for slug, health in await asyncio.to_thread(_health_snapshots):
                        outbox = health["report_outbox"]
                        logger.info(
                            "kanban health [%s]: requests=%d cards=%d "
                            "cards_per_request_max=%d depth=%d retries=%d "
                            "open_runs=%d stale_24h=%d reports_pending=%d "
                            "reports_sending=%d reports_delivered=%d "
                            "alarms=%s",
                            slug,
                            health["requests"],
                            health["cards"],
                            health["cards_per_request_max"],
                            health["max_orchestration_depth"],
                            health["retry_attempts"],
                            health["open_runs"],
                            health["stale_nonterminal_24h"],
                            outbox["pending"],
                            outbox["sending"],
                            outbox["delivered"],
                            ",".join(health["alarms"]) or "none",
                        )
                    last_health_at = now
                # Health telemetry (aggregate across boards)
                ready_pending = await asyncio.to_thread(_ready_nonempty)
                if ready_pending and not any_spawned:
                    bad_ticks += 1
                else:
                    bad_ticks = 0
                if bad_ticks >= HEALTH_WINDOW:
                    now = int(time.time())
                    if now - last_warn_at >= 300:
                        logger.warning(
                            "kanban dispatcher stuck: ready queue non-empty for "
                            "%d consecutive ticks but 0 workers spawned. Check "
                            "profile health (venv, PATH, credentials) and "
                            "`hermes kanban list --status ready`.",
                            bad_ticks,
                        )
                        last_warn_at = now
            except asyncio.CancelledError:
                logger.debug("kanban dispatcher: cancelled")
                _release_singleton_lock(self._kanban_dispatcher_lock_handle)
                self._kanban_dispatcher_lock_handle = None
                raise
            except Exception:
                logger.exception("kanban dispatcher: unexpected watcher error")

            # Sleep in 1s slices so shutdown is snappy — otherwise a stop()
            # waits up to `interval` seconds for the current sleep to finish.
            slept = 0.0
            while slept < interval and self._running:
                await asyncio.sleep(min(1.0, interval - slept))
                slept += 1.0

        _release_singleton_lock(self._kanban_dispatcher_lock_handle)
        self._kanban_dispatcher_lock_handle = None
