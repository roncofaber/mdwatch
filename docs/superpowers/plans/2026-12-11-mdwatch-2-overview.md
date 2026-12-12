# mdwatch 2: overview Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Phase 2 of the console spec: a campaigns registry, an attention queue with ack, `mdwatch nodes`, and `mdwatch top --once/--json`, all read from the journal index.

**Architecture:** Everything is derived from the per-node index (job events and new `ack` journal records) plus files in `~/.mdwatch/campaigns/`. One `snapshot(cfg)` function assembles what `top` prints; every section also has its own command with `--json`. Site facts (excluded nodes) come from an external command named in config, so mdwatch stays site-agnostic.

**Tech Stack:** Python 3.12 stdlib (sqlite3, tomllib), pytest, ruff, the bash contract suite `tests/run.sh`.

**Spec:** `docs/superpowers/specs/2026-12-11-mdwatch-console-design.md` (sections "Layout", "Collector" attention queue, "Index", "CLI", "`mdwatch top`", "Policy", "Rollout" campaign membership).

## Global Constraints

- Python >= 3.12, stdlib only at runtime. Every new read command takes `--json` and prints one JSON document.
- "Every file is written to a temporary name in the same directory and renamed into place" (use `fsutil.atomic_write`).
- `MDWATCH_HOME` overrides the location; tests never touch the real `~/.mdwatch`, crontab or `systemctl --user` (use the `cfg`, `run`, `journal`, `fake_slurm` fixtures in `tests/py/conftest.py`).
- "No fixed rate limits or other hidden thresholds": every threshold is a setting in `config.SETTINGS`, shown by `status`, and `top` prints the ones that filter what it shows.
- Problem events: FAILED, TIMEOUT, OUT_OF_MEMORY, NODE_FAIL, SLOW, STALLED, PENDING_TOO_LONG, DEPENDENCY_NEVER_SATISFIED (spec list) plus BOOT_FAIL, DEADLINE, SHORT_OF_TARGET and HOST_DOWN.
- `attention_timeout` default 30 (minutes).
- Campaign membership (phase 2 part of the spec rule): workdir equal to or under one of the campaign's dirs, or the job comment tag `campaign=NAME`. The `act resubmit` lineage rule comes with phase 4.
- Commits: imperative sentence-case subject, no conventional prefix, no attribution lines; stage files by name.
- Checks: `.venv/bin/pytest -q && .venv/bin/ruff check src tests/py && tests/run.sh | tail -1`, all green.

## Rulings (planner's calls)

- Attention items are derived, not stored: an item is `JOBID:STATE` (or `host:HOST:HOST_DOWN`), built from the latest problem event of that job and state. An `ack` journal record `{"item", "by", "why"}` closes it for every event up to the ack's time; a later event of the same item reopens it (a repeated SLOW after an ack is new evidence).
- Resolution without ack: any terminal event of the job resolves its SLOW, STALLED, SHORT_OF_TARGET, PENDING_TOO_LONG and DEPENDENCY_NEVER_SATISFIED items; STARTED resolves PENDING_TOO_LONG and DEPENDENCY_NEVER_SATISFIED; HOST_BACK resolves HOST_DOWN. A terminal problem (FAILED etc.) stays open until acked, unless a later job with the same workdir and the same job name FINISHED. PREEMPTED is a problem too: a later REQUEUED or STARTED of the same job resolves it.
- `attention_days` (default 14): items whose latest event is older are not listed. Visible setting, printed in the `top` header.
- Rate vs expected: the expected rate is the job's `rate=` tag; the measured rate is the newest SLOW event's `rate`. No other progress figure in phase 2.
- Excluded nodes: setting `excluded_cmd` (default empty: no excluded section). Its stdout is TSV, one node per line: `NODE  LAYER  PARTITION  RECHECK  STATUS  REASON`. nano-lrc-skills gets `lrc-exclude list --tsv` printing exactly that (Task 5).
- Suspect nodes: nodes named in SLOW or NODE_FAIL events of the last `slow_memory` days (existing setting), not excluded, with the job ids that named them.
- `top` with no flag prints `--once` output until the phase 3 dashboard exists.
- Agents section: `[]` in phase 2 (phase 5).

## Review Focus

1. A job with events but no `workdir` field (SUBMITTED from squeue may lack it) must not crash membership; it matches only by tag.
2. Campaign dirs given with a trailing slash, relative path or symlinked scratch path: stored resolved and absolute; `/a/b` must not match `/a/bc`.
3. Acking an unknown item id exits 2 with a message and writes nothing.
4. `excluded_cmd` failing, timing out or printing malformed lines: `nodes` and `top` still print, with a one-line warning in the output (`"excluded_error"` in JSON).
5. An empty home (fresh install, no journal) prints an empty but complete `top` and valid JSON.

---

### Task 1: Campaigns registry and job summaries

**Files:**
- Create: `src/mdwatch/jobs.py`, `src/mdwatch/campaigns.py`
- Modify: `src/mdwatch/index.py` (one query), `src/mdwatch/cli.py` (command `campaign`)
- Test: `tests/py/test_campaigns.py`

**Interfaces:**
- Produces: `Index.records(kind: str, since: str | None = None) -> list[dict]` returning full records (including `id` and `ts`), ordered by ts, rowid.
- Produces: `jobs.TERMINAL: frozenset[str]` (from `config.TERMINAL_EVENTS`), `jobs.Job` dataclass `(jobid, name, workdir, phase, last_state, last_ts, tags: dict[str, str], events: list[dict])` where `phase` is the terminal state, `"RUNNING"` or `"PENDING"`; `jobs.summarize(events: list[dict]) -> dict[str, Job]`.
- Produces: `campaigns.Campaign` dataclass `(name, dirs: list[str], description)`; `campaigns.load_all(home: Path) -> list[Campaign]`; `campaigns.add(home, name, dirs, description) -> Campaign`; `campaigns.remove(home, name) -> bool`; `campaigns.member(c: Campaign, job: Job) -> bool`; `campaigns.summary(c, jobs: dict[str, Job]) -> dict` with keys `name, dirs, description, counts` (phase -> n), `jobs` (list of `{jobid, name, phase, last_state, last_ts, workdir, rate, expected_rate}`).
- File: `~/.mdwatch/campaigns/NAME/campaign.toml` with `description = "..."` and `dirs = ["...", ...]`, written with `fsutil.atomic_write`. Names match `[A-Za-z0-9][A-Za-z0-9._-]*`.
- CLI: `mdwatch campaign add NAME DIR... [-m DESCRIPTION]`, `campaign list [--json]`, `campaign show NAME [--json]`, `campaign remove NAME`. Unknown name or bad usage: exit 2.

- [ ] **Step 1: Write the failing tests** in `tests/py/test_campaigns.py`:
  - `test_summarize_phases`: events SUBMITTED -> PENDING; SUBMITTED, STARTED -> RUNNING; STARTED, SLOW -> RUNNING with last_state SLOW; STARTED, FAILED -> FAILED; REQUEUED after STARTED -> PENDING.
  - `test_member_by_dir_and_tag`: dir `/s/camp` matches workdir `/s/camp` and `/s/camp/a/b`, not `/s/campaign2`; a job with no workdir and tag `campaign=X` matches campaign X only (tags parsed from the event's `tags` list of `k=v`).
  - `test_add_resolves_dirs`: `add(home, "c1", ["rel/dir/"], "")` stores the absolute resolved path without trailing slash; a second `add` with the same name replaces it; `load_all` returns it; `remove` deletes the folder.
  - `test_campaign_cli_json`: via `run`, `campaign add c1 DIR -m demo`, then `campaign list --json` is a list with `name == "c1"`; `campaign show nope` exits 2; `campaign add "bad/name" DIR` exits 2.
  - `test_summary_rate`: a running job with tag `rate=100` and a SLOW event with `rate: 6.4` gives `expected_rate == 100.0`, `rate == 6.4`.

- [ ] **Step 2: Run** `.venv/bin/pytest tests/py/test_campaigns.py -q` -- Expected: FAIL (modules missing).

- [ ] **Step 3: Implement** the interfaces above. Events reach `summarize` from `Index.records("job_event")`; use each event's `workdir`/`name`/`tags` from the newest event that has them.

- [ ] **Step 4: Run** the test file, then the full checks. Expected: PASS, all green.

- [ ] **Step 5: Commit** `Add a campaigns registry with membership by workdir and tag`.

### Task 2: Attention queue with ack

**Files:**
- Create: `src/mdwatch/attention.py`
- Modify: `src/mdwatch/config.py` (settings `attention_timeout` int 30, `attention_days` int 14), `src/mdwatch/cli.py` (command `attention`)
- Test: `tests/py/test_attention.py`

**Interfaces:**
- Consumes: `Index.records`, `jobs.summarize`, `jobs.TERMINAL`.
- Produces: `attention.PROBLEMS: frozenset[str]` (the Global Constraints list); `attention.items(events: list[dict], acks: list[dict], now: int, timeout_min: int, days: int, include_closed: bool = False) -> list[dict]`, each item `{id, jobid, state, first_ts, last_ts, count, name, workdir, open, escalated, closed_by}` (`closed_by` is `{"by","why","ts"}` for an ack or `{"event": STATE}` for a resolution), open items first, escalated before non-escalated, then oldest `first_ts` first.
- Produces: `attention.ack(cfg, ids: list[str], by: str, why: str) -> int` (exit code) writing one `ack` journal record per id via `Journal(cfg.home, hostname).append("ack", {...})`.
- CLI: `mdwatch attention [--all] [--json]` lists open items (with `--all`, closed ones too); `mdwatch attention ack ID... -m WHY [--by NAME]` (default `--by` is the `user` setting). Text line format: `ID  STATE  JOB NAME  since TS  xCOUNT  [ESCALATED]`.

- [ ] **Step 1: Write the failing tests** in `tests/py/test_attention.py` (pure `items()` tests use hand-built event dicts with `id`, `ts`, `jobid`, `state`):
  - `test_slow_open_then_resolved_by_terminal`: STARTED, SLOW -> one open item `JOBID:SLOW`; add FINISHED -> item closed with `closed_by == {"event": "FINISHED"}`.
  - `test_ack_closes_and_repeat_reopens`: SLOW at t1, ack at t2 -> closed with the ack's `by`/`why`; another SLOW at t3 > t2 -> open, `count == 2`.
  - `test_failed_needs_ack_or_success_in_same_workdir`: FAILED stays open; a later job in the same workdir FINISHED closes it.
  - `test_escalation_and_order`: an item older than `timeout_min` has `escalated` true and sorts before a newer one.
  - `test_days_window`: an item whose last event is older than `days` is not listed.
  - `test_ack_cli`: via `run`, `attention ack 999:FAILED -m x` on an empty home exits 2 and writes no journal file (Review Focus 3); with a seeded FAILED event (append a `job_event` with `Journal` before) `attention ack JOB:FAILED -m checked` exits 0 and `attention --json` then lists nothing open.

- [ ] **Step 2: Run** `.venv/bin/pytest tests/py/test_attention.py -q` -- Expected: FAIL.

- [ ] **Step 3: Implement.** `ack` validates ids against `items(..., include_closed=True)` over all events before writing anything. HOST_DOWN events, if the collector records them as `job_event` without jobid, use the id `host:HOST:HOST_DOWN`; check `collector.py` `notify_host` first and, if host alerts are not journaled, journal them there as `job_event` records with `state` HOST_DOWN/HOST_BACK and a `host_name` field (deterministic id `cluster:host:HOST:STATE:n` is not needed; a uuid is fine since they are not re-emitted).

- [ ] **Step 4: Run** the test file and the full checks. Expected: PASS, contract suite unchanged.

- [ ] **Step 5: Commit** `Add an attention queue of open problems with ack`.

### Task 3: Nodes

**Files:**
- Create: `src/mdwatch/nodes.py`
- Modify: `src/mdwatch/config.py` (setting `excluded_cmd` str ""), `src/mdwatch/cli.py` (command `nodes`)
- Test: `tests/py/test_nodes.py`

**Interfaces:**
- Produces: `nodes.excluded(cfg) -> tuple[list[dict], str | None]` running `excluded_cmd` with `shlex.split`, timeout from the existing `probe_timeout` setting; entries `{node, layer, partition, recheck, status, reason}`; malformed lines skipped and counted in the error string; failure returns `([], "excluded_cmd failed: ...")`.
- Produces: `nodes.suspects(events: list[dict], excluded: set[str], now: int, days: int) -> list[dict]` with `{node, jobs: [jobid...], states: [..], last_ts}` from SLOW and NODE_FAIL events whose `node` field (comma list) names it, newest first, excluded nodes left out.
- Produces: `nodes.report(cfg, index) -> dict` `{"excluded": [...], "excluded_error": str|None, "suspects": [...], "suspect_days": int}`.
- CLI: `mdwatch nodes [--json]`; text has an `excluded` table and a `suspects` table.

- [ ] **Step 1: Write the failing tests**:
  - `test_suspects_from_slow_and_node_fail`: two SLOW events naming `a,b` and `b,c`, one NODE_FAIL naming `d`, `c` excluded -> suspects `b` (2 jobs), `a`, `d`; an event older than `days` ignored.
  - `test_excluded_cmd_tsv`: a script printing two valid TSV lines and one malformed line -> two entries and an error string mentioning 1 skipped line.
  - `test_excluded_cmd_failure`: a script exiting 1 -> `([], "excluded_cmd failed: ...")`; `nodes --json` via `run` still exits 0 with `excluded_error` set (Review Focus 4).

- [ ] **Step 2: Run** `.venv/bin/pytest tests/py/test_nodes.py -q` -- Expected: FAIL.

- [ ] **Step 3: Implement.**

- [ ] **Step 4: Run** the test file and the full checks. Expected: PASS.

- [ ] **Step 5: Commit** `Add mdwatch nodes with excluded and suspect nodes`.

### Task 4: `top --once/--json`, health, docs, 0.19.0

**Files:**
- Create: `src/mdwatch/overview.py`
- Modify: `src/mdwatch/commands.py` (move the lease/hosts health assembly of `cmd_status` into `overview.health(cfg, now) -> dict` and call it from there), `src/mdwatch/cli.py` (command `top`, USAGE lines for `top`, `attention`, `campaign`, `nodes`), `README.md`, `AGENTS.md` if it lists commands, `src/mdwatch/__init__.py` (0.19.0), `pyproject.toml` version if present
- Test: `tests/py/test_overview.py`

**Interfaces:**
- Consumes: Tasks 1-3 interfaces.
- Produces: `overview.health(cfg, now: int) -> dict` `{lease: {host, epoch, expires_in}|None, hosts: [{host, age_min}], silent: [host...], collector_ok: bool}`; `collector_ok` is false when there is no lease or it expired, or no host beat within `host_stale` minutes.
- Produces: `overview.snapshot(cfg) -> dict` `{version, generated, settings: {attention_timeout, attention_days, slow_memory}, health, attention: [open items], campaigns: [summary...], other_jobs: {counts}, nodes: report, agents: []}`; when `collector_ok` is false, a synthetic attention item `{"id": "collector", "state": "COLLECTOR_SILENT", "open": true, "escalated": true, ...}` comes first (not ackable).
- CLI: `mdwatch top [--once] [--json]`; text layout:

```
mdwatch 0.19.0  2026-12-11 20:15  collector n0001 ok (lease 2 min)  hosts n0000 n0001 n0002
ATTENTION (open; escalated after 30 min; last 14 days)
  28696324:SLOW  06_r1_extend_02_VOLT_0.4  since 18:14  x2  ESCALATED
CAMPAIGNS
  ciwe-r2  running 9  pending 55  failed 1  finished 120
    28696325 RUNNING SLOW 6.4/70 steps/s
NODES  excluded 7 (2 due)  suspects 3
  suspect n0013.etna0  jobs 28696202 28696324
AGENTS  none (phase 5)
```

- [ ] **Step 1: Write the failing tests**:
  - `test_snapshot_empty_home`: `snapshot(cfg)` on a fresh home has every key, empty lists, and `json.dumps` succeeds; `top --json` via `run` exits 0 (Review Focus 5).
  - `test_collector_silent_item`: no lease file -> first attention item id `collector`.
  - `test_top_once_sections`: with one campaign, one SLOW event and an `excluded_cmd` script, `top --once` output contains `ATTENTION`, the item id, the campaign name and `suspect`.
  - `test_status_unchanged`: existing `status --json` keys are still present (guards the health refactor).

- [ ] **Step 2: Run** `.venv/bin/pytest tests/py/test_overview.py -q` -- Expected: FAIL.

- [ ] **Step 3: Implement**, then update README (commands, `excluded_cmd`, `attention_timeout`, `attention_days`, campaigns folder) and bump to 0.19.0.

- [ ] **Step 4: Run** the full checks plus `MDWATCH_HOME=<tmp copy of nothing> bin/mdwatch top` by hand. Expected: green; readable output.

- [ ] **Step 5: Commit** `Add mdwatch top with attention, campaigns, nodes and collector health`.

### Task 5 (nano-lrc-skills): `lrc-exclude list --tsv`

**Files:** `skills/lrc-nodes/scripts/exclude.sh`, `tests/run.sh`, `skills/lrc-mdwatch/SKILL.md` or `references/job-options.md` (one line: `excluded_cmd = "lrc-exclude list --tsv"` and the new commands).

- [ ] **Step 1:** Test in `tests/run.sh`: `lrc-exclude list --tsv` prints one line per entry with 6 tab-separated fields `NODE LAYER PARTITION RECHECK STATUS REASON`, no header.
- [ ] **Step 2:** Implement the flag next to `list [-d]` (combinable with `-d`); update `--help`.
- [ ] **Step 3:** `bash tests/run.sh && ./check.sh` green; commit `Add a TSV mode to lrc-exclude list for mdwatch`.
