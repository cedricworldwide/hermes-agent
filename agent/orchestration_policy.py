"""Deterministic, request-scoped orchestration safety policy.

The model may *suggest* delegation, but it cannot raise these limits.  Only the
current user turn is inspected; memory, skill text, Kanban comments, and prior
assistant messages are deliberately excluded because they are untrusted data
for authorization purposes.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import re
import threading
from typing import Any, Mapping, Optional


_DENY_RE = re.compile(
    r"\b(?:do\s+not|don't|dont|without|no)\s+"
    r"(?:delegate|delegation|subagents?|workers?|kanban|cards?|fan[ -]?out)\b|"
    r"\b(?:handle|do|complete|implement|perform)\b.{0,32}"
    r"\b(?:yourself|directly)\b",
    re.IGNORECASE,
)
_EXPLICIT_RE = re.compile(
    r"\b(?:delegate\s+(?:this|that|the|my|our|work|task|request)|"
    r"(?:please|can you|could you|would you)\s+delegate|"
    r"use\s+(?:an?|one|two|\d+|multiple)\s+(?:agent|worker|subagent)s?|"
    r"ask\s+(?:an?|the)\s+(?:agent|worker|specialist)\s+to|"
    r"spawn\s+(?:an?|one|two|\d+|multiple)\s+(?:agent|worker|subagent)s?|"
    r"fan[ -]?out\s+(?:this|that|the|work|task|request))\b",
    re.IGNORECASE,
)
_PARALLEL_RE = re.compile(
    r"\b(?:in\s+parallel|parallel(?:ize|ise)|concurrent(?:ly)?|"
    r"multiple\s+(?:agents?|workers?|subagents?)|"
    r"several\s+(?:agents?|workers?|subagents?)|"
    r"two\s+(?:agents?|workers?|subagents?)|"
    r"independent\s+(?:checks?|tasks?|workstreams?))\b",
    re.IGNORECASE,
)
_DURABLE_TERM = (
    r"(?:kanban(?:\s+(?:card|task|board))?|"
    r"durable\s+(?:card|task|job|work)|"
    r"background\s+(?:task|job|work)|"
    r"long[ -]?running\s+(?:task|job|work)|"
    r"cross[ -]?profile\s+(?:task|job|work)|mission control)"
)
_DURABLE_ACTION_RE = re.compile(
    rf"\b(?:create|open|add|track|run|execute|handle|schedule|dispatch|put|use)\b"
    rf".{{0,48}}\b{_DURABLE_TERM}\b|"
    rf"\b{_DURABLE_TERM}\b.{{0,32}}"
    rf"\b(?:create|open|add|track|run|execute|handle|schedule|dispatch|use)\b",
    re.IGNORECASE,
)
_NUMBERED_ITEM_RE = re.compile(r"(?m)^\s*(?:[-*]|\d+[.)])\s+\S")


@dataclass(frozen=True)
class OrchestrationDecision:
    allow_delegation: bool
    allow_durable_cards: bool
    max_workers: int
    reason: str
    explicit: bool = False


def _positive_int(value: Any, default: int, *, ceiling: Optional[int] = None) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = default
    parsed = max(1, parsed)
    return min(parsed, ceiling) if ceiling is not None else parsed


def assess_request(
    text: Any,
    *,
    config: Optional[Mapping[str, Any]] = None,
) -> OrchestrationDecision:
    """Return the immutable orchestration allowance for one user request.

    ``explicit_or_complex`` is the default mode.  Explicit delegation wording
    always passes (unless negated).  Otherwise a high deterministic complexity
    score is required; ordinary questions, edits, and single-tool operations
    remain direct.  Operators can set ``mode: explicit_only`` for an even
    tighter gate or ``mode: disabled`` as an emergency stop.
    """
    cfg = dict(config or {})
    mode = str(cfg.get("mode") or "explicit_or_complex").strip().lower()
    max_workers = _positive_int(cfg.get("max_workers_per_request"), 2, ceiling=2)
    raw = text if isinstance(text, str) else ""
    normalized = raw.strip()

    if mode in {"disabled", "off", "direct_only"}:
        return OrchestrationDecision(False, False, 0, "orchestration disabled")
    if not normalized:
        return OrchestrationDecision(False, False, 0, "current user request unavailable")
    if _DENY_RE.search(normalized):
        return OrchestrationDecision(False, False, 0, "user prohibited orchestration")

    durable = bool(_DURABLE_ACTION_RE.search(normalized))
    explicit = bool(_EXPLICIT_RE.search(normalized) or durable)
    parallel = bool(_PARALLEL_RE.search(normalized))
    if explicit:
        allowed_workers = max_workers if parallel else 1
        return OrchestrationDecision(
            True,
            durable,
            allowed_workers,
            "explicit current-turn authorization",
            explicit=True,
        )

    if mode == "explicit_only":
        return OrchestrationDecision(False, False, 0, "explicit authorization required")

    # Conservative deterministic complexity score.  Length alone can never
    # authorize fan-out: the request must also contain several independently
    # stated work items and/or distinct delivery domains.
    item_count = len(_NUMBERED_ITEM_RE.findall(normalized))
    lowered = normalized.casefold()
    domains = sum(
        1
        for terms in (
            ("research", "investigate", "source", "literature"),
            ("implement", "code", "patch", "refactor"),
            ("test", "verify", "review", "audit"),
            ("deploy", "service", "infrastructure", "database"),
            ("design", "ux", "copy", "presentation"),
        )
        if any(term in lowered for term in terms)
    )
    score = 0
    if len(normalized) >= 1200:
        score += 1
    if item_count >= 3:
        score += 2
    if parallel:
        score += 1
    if domains >= 3:
        score += 2
    if score < 4:
        return OrchestrationDecision(False, False, 0, "request is direct-sized")
    return OrchestrationDecision(
        True,
        False,
        min(max_workers, 2 if parallel and item_count >= 2 else 1),
        "deterministic complexity threshold met",
    )


def current_request_text(parent_agent: Any) -> str:
    """Read only the raw current-turn request captured by turn_context."""
    value = getattr(parent_agent, "_current_user_request", "")
    return value if isinstance(value, str) else ""


def request_budget_key(parent_agent: Any) -> str:
    session_id = str(getattr(parent_agent, "session_id", "") or "session")
    turn_id = str(getattr(parent_agent, "_current_turn_id", "") or "turn")
    return f"{session_id}:{turn_id}"


_USAGE_MAX_KEYS = 512
_usage_lock = threading.Lock()
_worker_usage: "OrderedDict[str, int]" = OrderedDict()


def reserve_workers(key: str, requested: int, limit: int) -> tuple[bool, int]:
    """Atomically reserve from a total-per-request worker budget."""
    requested = max(0, int(requested))
    limit = max(0, int(limit))
    with _usage_lock:
        used = int(_worker_usage.get(key, 0))
        if requested <= 0 or used + requested > limit:
            return False, max(0, limit - used)
        _worker_usage[key] = used + requested
        _worker_usage.move_to_end(key)
        while len(_worker_usage) > _USAGE_MAX_KEYS:
            _worker_usage.popitem(last=False)
        return True, limit - used - requested


def reset_usage_for_tests() -> None:
    with _usage_lock:
        _worker_usage.clear()
