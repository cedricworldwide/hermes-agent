# HERMES-7C14 remediation record

Approved on 2026-07-14 for actions A1 through A7.  Changes are developed on
`remediation/hermes-7c14`; Hermes workers are not authorized to execute this
plan.

## Pre-change checkpoint

- Source HEAD: `f96b2e6ef75ba6ed678c99954bc8f3ee7f6a38ba`
- Rollback bundle: `/home/cedricok/.hermes/backups/HERMES-7C14-20260714T0314Z`
- Live board backup passed `PRAGMA quick_check`.
- Existing user changes preserved: `hermes_cli/kanban_db.py`,
  `tests/hermes_cli/test_kanban_db.py`, and `.install_method`.
- Gateway baseline: active, main PID 1005315, zero service restarts.
- Board baseline: 676 tasks, 954 runs, 13,295 events, 134 notification
  subscriptions; one live SysOps run (`954`).

Pre-change SHA-256 values:

```text
3af6d7909dcf4e9261bc2fa498acdcacfff1d601fab80355c70c8d528fa684a9  ~/.hermes/config.yaml
b7d4e3e0ce548a7781dbf4dd0e23268956cbff49491aaf5ae78c55be055aa1d3  ~/.hermes/AGENTS.md
971d498dd768f984e7d1607b73b5aac99055db46111442c43b74d5bce6e522d1  ~/.config/systemd/user/hermes-gateway-conductor.service
26d336a1e5d21884b6ddbd0c97f7217387b4ecbecbb0f20a4b25f4e3b6e55343  ~/.hermes/kanban.db
807d299a94fd9522761fa03e88b8e024db6a769856680f608b0034d49648e785  gateway/kanban_watchers.py
ed8305b3ffb38867272fd28d93a45a07917dd3ac718c03b82e881772b814bce8  hermes_cli/kanban_db.py
633a7869def1b7a98b00346167f0febd65897987c00d55694959c72c74c7651d  hermes_cli/kanban_decompose.py
92cdf43551fbec61c9c6a5d01cc7bbfa8dc73f0904838d2c203580534eb8ed3b  hermes_cli/kanban_swarm.py
```

## Rollback contract

- **A1 — containment configuration:** restore `config.yaml`, profile
  `config.yaml` files, and affected `AGENTS.md` files from the rollback bundle;
  validate configuration, then restart only the Conductor gateway.
- **A2 — orchestration gate and budgets:** disable the new gate/budget settings,
  revert the A2 source changes, run the focused tests, then restart the gateway.
  Additive database fields may remain unused.
- **A3 — lifecycle and aggregation:** revert the A3 source changes and disable
  lifecycle enforcement.  Do not replace a board that has accepted new writes;
  use a forward migration unless the gateway and workers have been stopped and
  post-checkpoint data loss has been explicitly accepted.
- **A4 — durable outbox:** stop the notifier, drain or export pending outbox
  rows, revert the A4 source path, and restart.  The additive outbox table may
  safely remain.  The database backup is for pre-deployment recovery only, not
  for overwriting newer production data.
- **A5 — prompt/skill/context contraction:** restore the affected global and
  profile prompt/skill files from the rollback bundle and restart the gateway.
- **A6 — observability:** revert the A6 source and health-check configuration;
  it has no destructive state migration.
- **A7 — reconciliation manifest:** remove or revert the generated manifest.
  A7 does not mutate task, link, run, subscription, or event state.

Any rollback that touches the live service starts with a fresh board backup and
records the current service PID, source revision, and configuration checksums.

## Implemented scope

- **A1 — immediate containment:** the live configuration now disables automatic
  decomposition, recursive worker orchestration, memory/skill creation nudges,
  and worker card creation. Concurrency is two globally and one per profile;
  automatic attempts are limited to two; delegated/card runtimes are bounded.
- **A2 — request-scoped gate and budgets:** `agent/orchestration_policy.py`
  derives delegation and durable-work authority only from the current raw user
  turn (including later steering). Negative/direct wording wins. Short-lived
  delegation is capped at two workers total per request, and durable creation
  is allowed only for an explicit Kanban/background/cross-profile request.
- **A3 — lifecycle and ownership:** tasks carry request/root/depth metadata;
  creation is transactionally idempotent and capped at six cards; dependency
  depth is capped at three; workers cannot recursively create cards; completion
  requires successful prerequisites; exhausted failures, timeouts, and operator
  cancellations are explicit terminal states and failed prerequisites propagate.
- **A4 — durable reporting:** notification collection and delivery are separated
  by a SQLite outbox with leases, bounded retry/backoff, restart recovery, and
  adapter-success acknowledgement. Terminal unsubscribe is atomic with delivery
  acknowledgement. Session wakes have their own durable retry state and retain
  the originating chat type. Historical reports are delivered without creating
  a burst of synthetic agent turns.
- **A5 — precedence and prompt contraction:** global and Conductor instructions
  are direct-first; memory, skills, cards, comments, logs, and worker output are
  explicitly non-authoritative. The always-injected Kanban worker contract is
  compact, the mission-control skill is explicit-trigger-only, and its large
  reference tree is no longer preloaded.
- **A6 — observability:** content-free health metrics cover cards/request,
  orchestration depth, retries, open runs, activity-aware staleness, terminal
  latency, terminal subscriptions, and outbox backlog. The gateway emits bounded
  periodic snapshots and quarantines corrupt boards without traceback storms.
- **A7 — historical reconciliation:** a read-only manifest was generated at
  `docs/remediation/HERMES-7C14-reconciliation.json`. It contains no task text,
  comments, report destinations, or user identifiers and performed zero state
  mutations. Every proposed historical state change still requires operator
  approval.

## Changed implementation surfaces

- Request and prompt policy: `agent/orchestration_policy.py`,
  `agent/turn_context.py`, `agent/prompt_builder.py`,
  `agent/context_compressor.py`, and `run_agent.py`.
- Delegation and worker tools: `tools/delegate_tool.py` and
  `tools/kanban_tools.py`.
- Kanban kernel and operator surfaces: `hermes_cli/kanban_db.py`,
  `hermes_cli/kanban.py`, `hermes_cli/kanban_decompose.py`,
  `hermes_cli/kanban_diagnostics.py`, and the Kanban dashboard plugin API.
- Gateway reporting/session path: `gateway/kanban_watchers.py`,
  `gateway/session_context.py`, `gateway/run.py`, and
  `gateway/slash_commands.py`.
- Live policy files: `~/.hermes/config.yaml`, `~/.hermes/AGENTS.md`, all eight
  profile `config.yaml` files, Conductor `AGENTS.md`, and the Conductor
  `hermes-mission-control/SKILL.md`.
- Tests and the read-only reconciliation script/manifest listed in the branch
  diff.

One mission-control reference file was concurrently modified by an existing
Hermes worker after the checkpoint. That change is not part of HERMES-7C14, has
been preserved, and must be excluded from any file-level rollback restore.

## Validation evidence

- Python compilation and Ruff checks pass for every changed production module.
- After transplanting the remediation onto current `origin/main`, the
  consolidated focused orchestration/Kanban/reporting/dashboard run passed
  1,178 tests, plus Ruff and compilation checks.
- The durable-report cutover is persisted per board. Legacy events behind old
  subscription cursors advance silently, and any already-staged pre-cutover
  rows remain preserved as `suppressed` audit records rather than being sent as
  a historical notification burst.
- A migration rehearsal used a consistent temporary SQLite backup of the live
  board. `PRAGMA quick_check` returned `ok`; all new task fields, subscription
  chat type, outbox table, and health metrics were present; the production board
  was not opened for writes.
- Concurrency tests prove one row for concurrent identical idempotency keys and
  exactly six accepted cards for ten concurrent unique creates.
- Delivery tests prove first-send failure retry, false-success rejection,
  duplicate-claim exclusion, expired-lease restart recovery, profile-safe
  routing, atomic terminal unsubscribe, and preserved chat type.
- The reconciliation manifest test opens SQLite with `mode=ro` and
  `query_only`, verifies content-free output, and proves no state mutation.

## Acceptance-test mapping

| Required behavior | Deterministic evidence |
|---|---|
| Trivial informational request stays direct | orchestration-policy direct-path tests |
| Simple single-tool request stays direct | single-tool policy test |
| One explicitly delegated worker | one-worker policy and delegation-tool tests |
| Two independent workers, no recursion | two-worker cap, total-budget, depth, and leaf-tool tests |
| Worker failure | failure circuit-breaker tests end in `failed` |
| Worker timeout | runtime tests end in `timed_out` |
| Duplicate dispatch/event | dispatch lock, idempotent create, outbox claim/dedupe tests |
| Restart during active work | signal/reclaim/dispatch-lock tests and report-lease restart test |
| First report send fails | durable retry test reaches `delivered` on the next attempt |
| Pre-remediation stale work | read-only reconciliation manifest and activity-aware health tests |
| Conflicting memory | current-request-only authorization test |
| Overlapping skill trigger | skill/memory text cannot authorize orchestration test |

## Deployment status

Source and configuration are staged. The Conductor service will be restarted
only after its pre-existing worker reaches a safe boundary, followed by live
schema, outbox, log, PID, and health verification. No historical task has been
cancelled, archived, relinked, or otherwise reconciled by this plan.
