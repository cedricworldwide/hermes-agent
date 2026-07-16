# Hermes clean coordination baseline — 2026-07-16

## Incident

The HERMES-7C14 remediation was active on 2026-07-14, but a resumed legacy
Kanban job later replaced the shared live checkout. Git reflog records
`reset: moving to origin/main` at 2026-07-15 22:14:56 UTC. That removed the
three remediation commits from live `main` while leaving the working tree
clean, so the source-level request gates, lifecycle enforcement, durable
reporting fixes, and prompt protections were no longer loaded.

The same job rewrote every profile `config.yaml` to a thin profile-specific
file. Profiles are intentionally isolated and do not inherit the default
profile's operational limits. The live Conductor therefore resolved to
`auto_decompose=true`, recursive orchestration enabled, three concurrent
children, and no child timeout even though the default profile remained
bounded.

Before containment the board held 762 cards, 1,351 runs, and 17,499 events.
It had 26 queued cards and 63 blocked cards. In the preceding two days it had
recorded 92 new cards and 403 worker spawns/claims.

## Recovery checkpoint

- Gateway stopped cleanly with zero active runs before mutation.
- Rollback bundle:
  `/home/cedricok/.hermes/backups/HERMES-clean-baseline-20260716T011737Z`
- Board backup `PRAGMA quick_check`: `ok`
- Board backup SHA-256:
  `f402cbce96f1e058cf73f97d9f3739751e5b898afcc4d6192a8a6d0bd0851e8a`

Do not overwrite a board that has accepted newer writes with this backup
without explicit acceptance of post-checkpoint data loss. Prefer forward
repair or selective extraction from the backup.

## Clean board result

The owner authorized archival cleanup. No card or workspace was permanently
deleted.

- 685 additional cards were archived; 760 cards are now archived in total.
- Three obsolete dependency edges touching the survivors were removed.
- 138 subscriptions belonging to archived cards were removed.
- Exactly two independent, depth-zero cards remain. Both are blocked as
  `needs_input` and assigned to Conductor, so neither can resume without a
  fresh current request:
  - `t_25b2085e` — canonical Hostinger mail-connection review/handoff.
  - `t_ec528b61` — canonical DGCRM Windows desktop-shortcut root.
- Each survivor retains its comments, events, runs, and workspace evidence;
  each has a fresh request/root identity for future bounded routing.
- Final board integrity is `ok`; open runs are zero; preserved dependency
  links are zero; exactly two return-channel subscriptions remain.
- Reporting outbox: 80 delivered, 37 historical audit rows suppressed, zero
  pending/sending. The cleanup reports required no synthetic wake.

## Coordination and routing controls

The HERMES-7C14 source changes were transplanted onto the observed live
upstream and extended for newer upstream lifecycle behavior:

- `b1ce8bc37` — request-scoped orchestration authority, card/depth budgets,
  explicit terminal lifecycle, durable reporting, compact prompts, and health
  telemetry.
- `bf2070c17` — persistent report cutover and preserved legacy suppression.
- `77dbc44e7` — retain upstream's bounded protocol-violation retry streak while
  terminalizing exhausted runs as `failed`.
- `98cb8700a` — exclude archived history from active orchestration alarms.

Every profile now explicitly declares its own limits:

- Conductor is the only profile with `dispatch_in_gateway=true`.
- Automatic decomposition is off.
- Recursive delegate orchestration is off; spawn depth is one.
- Concurrency is two globally and one per profile.
- Workers cannot create cards; one request is capped at six cards,
  decomposition depth one, and dependency depth three.
- Failure limit is two; child and card runtime is bounded at 7,200 seconds;
  default goal work is bounded at 30 turns.
- Skill/memory creation nudges are off and memory writes require approval.
- Automated `git reset` and `git pull` commands are denied in the default and
  all profile configurations, even when approvals are off. Ordinary
  `hermes update` is owner-runnable; only its explicit destructive divergence
  override is denied through agent tools.
- Default, Conductor, DevAgent, DevReview, and SysOps instructions prohibit
  changing the shared live checkout from historical/Kanban authority. Code
  work must use a dedicated task worktree, and activation requires a current
  owner gate, a quiescent service, backup, tests, and controlled fast-forward.

## Validation and live state

- Compilation and Ruff checks pass for all transplanted production modules.
- The 25-file orchestration/Kanban/reporting/dashboard suite passed 1,181
  tests with zero failures.
- The archived-health regression slice passed 177 tests with zero failures.
- All nine YAML configurations parse; effective Conductor config resolves to
  auto-decomposition off, two/one concurrency, recursive orchestration off,
  a 7,200-second child timeout, and active Git/self-update deny rules.
- Gateway restarted successfully at 2026-07-16 01:31:04 UTC on PID `1661027`,
  connected to Discord, and reports zero service restarts.
- Live health after the first dispatcher cycle: two requests, two cards,
  maximum one card/request, depth zero, zero open runs, zero stale cards,
  zero delivery backlog, and `alarms=none`.
- Post-restart gateway logs contain no Hermes errors, warnings, or tracebacks.
  The separate pre-existing host SSH password-authentication posture warning
  remains outside this remediation.

## Owner-safe updates

The live checkout is customized, so an upstream fast-forward is not always
possible. The historical updater responded to any failed `git pull --ff-only`
with `git reset --hard origin/<branch>`, which could silently erase committed
remediations. The updater now preserves local history and exits by default
when the source has genuinely diverged. Destructive recovery requires the
explicit `--reset-diverged` flag, whose name and help text state the data-loss
tradeoff.

Because installer checkouts are shallow and update checks retain a depth-one
tip, the apply path now deepens history in bounded increments until Git can
establish a merge base. Normal shallow installations can still fast-forward;
customized divergence remains distinguishable and protected.

Kanban workers and cron jobs are rejected inside the update command itself;
`hermes update --check` remains available to those read-only contexts. Live
approval deny lists now block `hermes update ... --reset-diverged` rather than
all update invocations. Direct owner updates can therefore be requested or run
without reopening the old autonomous reset path.

During validation, deepening the shallow Git metadata exposed the real source
relationship: five protected local commits ahead and three upstream commits
behind, with merge base `0c1adb487`. A normal update is now safe to invoke but
will preserve that divergence and stop; integrating those upstream commits
still requires a reviewed worktree and controlled deployment.

The source branch is `remediation/hermes-clean-baseline-20260716`, fast-forwarded
with local `main`. Nothing was pushed.
