# mdwatch console: campaign overview, dashboard and agent coordination

Status: draft for review, 2026-12-11.

## Intent

Running MD campaigns on Lawrencium today means juggling several tools (`mdwatch`, `lrc-jobs`, `lrc-exclude`, `lrc-watchers`, `lrc-job-nodes`) and several agent sessions that talk through harness-specific peer messages and a hand-made relay script. Problems get missed: on 2026-12-10/11 two jobs ran 10x slow for 14 h and a second job landed on the same bad six nodes, because one SLOW event fired once and nothing made sure someone acted on it.

The goal is one system, built into mdwatch, that:

1. gives a user a fast, complete view of their campaigns, jobs, problems, bad nodes and agents, from any login node, in a terminal command and later an interactive dashboard;
2. lets the user steer campaigns through one coordinator agent instead of talking to every agent, while still being able to reach any campaign agent directly;
3. never loses track of a problem, and never damages healthy jobs, data or campaigns.

Fabrice builds and uses it first. It must then serve other nano group members, some of whom will run no agents, and later other HPC sites (NERSC).

## Goals

- `mdwatch` stays a fast, standalone CLI. Every command works without the dashboard and without agents, and has `--json` output.
- `mdwatch top`: one-screen overview (`--once` plain text, `--json`, interactive dashboard when on a TTY).
- The dashboard uses the same commands and data as the CLI: no logic lives only in the UI.
- State persists across login-node reboots and is the same from any login node (n0000-n0003, lrc-xfer).
- Agent-agnostic: any model or harness. Agents interact only by running commands and reading or writing files.
- A coordinator agent, woken by events, that may cancel jobs, resubmit them on better nodes and exclude bad nodes on its own, within the policy below, and reports every action.
- Runs without sudo; ports to other SLURM sites through a small site adapter.

## Non-goals (for now)

- Phone push notifications (ntfy stays available but is off in the new flows).
- A web UI, a multi-user shared server, or other schedulers than SLURM.
- Replacing campaign-specific tooling (CoMoDInO, run scripts): the system observes and steers jobs, it does not generate inputs.

## Anti-goals (failure even if it works)

- The system or the coordinator does not notice a problem.
- A healthy job is cancelled or data is deleted.
- A filesystem, a campaign folder or the system's own state is corrupted.
- An agent acts on, or reports, something it cannot back with evidence.

## Constraints (checked 2026-12-11)

- `$HOME` is NFS v3 (`vast0.lrc:/home`, `local_lock=none`): persistent and shared by all login nodes, but file locks across hosts are not reliable. SQLite's documentation warns against sharing a database over NFS, and WAL mode cannot work across hosts.
- `/global/scratch` is Lustre with working `flock`, but purged: not for state.
- Each login node has a local ext4 `/tmp` (99 GB); `/` is tmpfs.
- Login nodes reboot; the user lands on a random one. mdwatch already runs its timer on several login nodes against one shared state folder (`hosts/` heartbeats, `watch.lock`).
- tmux servers and their sessions live on one node and die with it; a tmux socket on NFS does not connect other hosts. Login nodes reach each other by ssh (the `~/.bashrc` tmux wrapper relies on it).
- Python: `/usr/bin/python3.12` (RHEL 8 AppStream package) exists on LRC login and compute nodes (checked on n0073); the default `python3` is 3.6 and `/usr/bin/python3.9` is past end of life. Site modules offer 3.10/3.11.
- Background scheduling without sudo: systemd user timers on LRC (in use); NERSC offers `scrontab`; cron where allowed; `mdwatch daemon` as a last resort.
- Today's mdwatch: a 1,000-line bash script (watch, events, show, wait, cancel, status, install), hooks (`hooks.d`), probes (`probes/lammps`), state in `~/.local/state/mdwatch` (events as JSON files, `known_jobs`, `jobs/`, `intent/`, `slow_nodesets`), config in `~/.config/mdwatch/config.env`, 61 black-box tests against fake SLURM clients.

## Approaches considered

Storage, given the NFS constraint:

1. Central server with a database on its node, copied to `$HOME` by Litestream; other nodes query it over the network. One live database, but takeover after a reboot, network access and an extra binary are the fragile parts, and a botched takeover means a split or stale database. Litestream itself assumes a single writer.
2. Variant: the SQLite file in `$HOME`, opened only by one elected node at a time. No restore step, but the same takeover risk: a node that has not really stopped can corrupt the file.
3. Append-only journal files in `$HOME` as the record, one elected collector, and a disposable SQLite index on each node's local disk. No cross-host locking at all; corruption of an index never spreads; a reboot costs one rebuild.

Chosen: **3**, with the elected collector acting as the "central service". Fabrice favours a central service with a database and asked whether `$HOME` could hold it; option 3 keeps everything durable in `~/.mdwatch` and gives every node a real SQLite database to query, without trusting NFS locks. (This is my call on the storage mechanics; the choice of a central service, SQLite and `~/.mdwatch` is his.)

Build: integrate into mdwatch, reuse the generic parts of theseus-lab's console (Fabrice's decision); rejected: extending theseus-lab itself (its model is coding tasks in git worktrees).

## Design

### Layout: `~/.mdwatch/`

```
~/.mdwatch/
  config.toml            user settings (site, agent command templates, policy defaults)
  journal/YYYY-MM/HOST-PID-START.ndjson   append-only records, one writer per file
  campaigns/NAME/campaign.toml            registered campaign: dirs, owner agent, policy
  agents/ID/agent.json                    registry entry, rewritten atomically
  agents/ID/inbox/  agents/ID/outbox/     one file per message
  agents/ID/notes.md                      the agent's durable state, its brief after a restart
  hooks.d/  probes/                       as today
  lease                                   collector lease
  collector/state.json                    the collector's job memory, rewritten by the lease holder only
  events/  intent/                        today's per-event JSON files and cancel reasons, same format
  hosts/HOST                              one heartbeat file per login node
  logs/                                   collector and hook logs, warnings.log
```

- Every file is written to a temporary name in the same directory and renamed into place (atomic on NFS). Nothing is edited in place except by its single owner.
- `MDWATCH_HOME` overrides the location (tests, other sites).
- One-time migration from `~/.local/state/mdwatch` and `~/.config/mdwatch`; the old paths stay readable for one release.

### Journal

- One record per line: `{"id", "ts", "kind", "host", "collector_epoch", ...payload}`. Kinds: job events (today's event JSON, unchanged fields), actions (requested, done, refused), messages, agent heartbeats, acknowledgements, annotations.
- Job event ids are deterministic (`cluster:jobid:STATE:n`), so two collectors that both record an event produce duplicates the index drops: split-brain is harmless.
- Existing consumers keep working: the collector also writes today's per-event JSON files and runs `hooks.d` with the event on stdin until hooks move to the journal.
- Retention: journal months older than N (default 6) are compacted into a summary file; per-event files older than N days are pruned.

### Collector (the central service)

- Started on every login node by the site scheduler every minute; only the lease holder polls SLURM. The lease file holds host, pid, epoch and expiry (3 poll intervals). A node takes over only after expiry and increments the epoch.
- Does today's `mdwatch watch` work: diff squeue/sacct, emit events, probes, SLOW repeats, node checks, pending warnings, host heartbeats.
- Adds an attention queue: every problem event (FAILED, TIMEOUT, OUT_OF_MEMORY, NODE_FAIL, SLOW, STALLED, PENDING_TOO_LONG, DEPENDENCY_NEVER_SATISFIED) stays open until acknowledged by the user, the coordinator or a resolving event (for example the job finished). Open items older than `attention_timeout` (default 30 min) are escalated: shown at the top of `top`, and the coordinator is woken again.
- Health is itself visible: lease age, last poll, polls failing, hosts silent. A silent collector is an attention item raised by any node's CLI.

### Index (per node)

- SQLite (stdlib `sqlite3`, WAL, local disk) at `/tmp/mdwatch-$UID/index.sqlite` (configurable), mode 700.
- Ingests journal files incrementally by (file, byte offset); a full rebuild from `~/.mdwatch` takes seconds and is triggered on schema change, corruption or a missing file.
- Tables: jobs, events, attention, campaigns, nodes (excluded, suspect, slow node sets), agents, messages, actions.
- Every CLI read command refreshes the index first (cheap: stat + tail), so data is at most one poll behind.

### CLI (Python)

- mdwatch becomes a Python package (target Python >= 3.12, upstream security support to October 2028, stdlib only for the core; Textual only for the dashboard). Ported command by command behind the same command names; the existing black-box tests (`tests/run.sh` with fake SLURM) keep running unchanged against the new CLI and guard the port. Bash is kept until a command is ported.
- Commands: `watch` (collector pass), `events`, `show`, `wait`, `cancel`, `status`, `install`/`remove`, plus new `top`, `campaign add|list|show`, `nodes`, `attention [ack ID -m WHY]`, `act`, `advise`, `agent ...`, `index rebuild`. All read commands take `--json`.
- Deployment: a shared, pinned virtualenv under the group deployment (built with `/usr/bin/python3.12` on LRC), with `bin/mdwatch` as the entry point; `pipx`/`uv tool install` for individuals and other sites.

### `mdwatch top`

- `--once`: one screen of plain text, `--json`: the same snapshot. Sections: attention (open problems, oldest first), campaigns (jobs running / pending / failed, progress, rate vs expected), nodes (excluded with reason and recheck date, current suspects), agents (state, host, last heartbeat), collector health.
- Snapshot assembly is one function shared by the CLI, the dashboard and agents.

### Dashboard (`mdwatch top` on a TTY)

- Textual app reusing theseus-lab's generic parts (vendored with attribution: `Table`, `Panel`, row diffing, threaded refresh, `Mirror` pane view, suspend-and-attach, theme, charts). Refresh every 2 s from the local index, never blocking input.
- Tabs: Overview, Campaign (jobs, events, progress chart, its agent), Nodes, Agents (live pane mirror, attach), Actions log. `/` filter, `?` help, `Ctrl+P` command palette.
- Actions from the dashboard call the same `mdwatch act` / `attention ack` commands and show their result.
- Attaching to an agent on another node runs `ssh NODE -t tmux attach -t SESSION`.

### Guarded actions: `mdwatch act`

The only way agents (and the dashboard) change jobs or node lists:

- `act cancel JOBID`, `act resubmit JOBID [--exclude NODES]`, `act exclude NODE`, each with required `-m WHY` and `--evidence REF` (an event id, a log path with line, or a node-check output id).
- Checks before acting: the job belongs to a registered campaign; there is an open attention item or event backing it; the campaign policy allows the action; paid partitions and the group exclusion list are refused for agents (they need the user).
- No fixed rate limits or other hidden thresholds (Fabrice: they get buried, forgotten and are arbitrary). Every rule that gates an action is part of the visible policy (below); repeated actions on the same job or node simply show up together in the Actions log and in `top`.
- Never deletes files; resubmission goes through the site adapter (`lrc-resubmit` on LRC), exclusion through `lrc-exclude` into the personal list.
- Every request, refusal and result is a journal record; `--dry-run` prints what would happen.

### Policy and autonomy (Fabrice's decisions)

- Agents act independently most of the time. A newly registered campaign allows its coordinator and campaign agent to cancel, resubmit on other nodes and exclude nodes (personal list) by default.
- The policy lives in `campaign.toml` (per campaign) over defaults in `config.toml`; `mdwatch policy show [CAMPAIGN]`, `top` and the dashboard always display the policy in force, so nothing that gates an action is hidden.
- What still needs the user: paid partitions and the group exclusion list.
- When an agent decides to ask instead of act, the question becomes an attention item in the dashboard and the job keeps running. If the user has not answered after `ask_timeout` (a policy setting, shown next to the question), the agent goes ahead with what `advise` recommends and records that it did so.
- Members without a coordinator: nothing acts on their jobs.

### Restart-aware decisions: `mdwatch advise JOBID`

For a slow job, compares (a) staying: time to the next restart at the current rate, and (b) moving now: progress since the last restart that would be lost plus the expected wait for new nodes, weighted by how far below the expected rate the job runs. A stuck job (rate near zero) is always "move now". Output: recommendation, the numbers behind it, evidence ids. The coordinator must call it before cancelling a running job.

### Agents

- Registry: `agents/ID/agent.json` with role (coordinator, campaign, investigator), campaign, host, tmux session, harness, launch and resume commands, state, last heartbeat.
- Launch templates per user in `config.toml` (for example `claude`, `opencode`, `codex`), with a resume template; `mdwatch agent start ROLE [--campaign C] [--brief FILE]` creates a tmux session on the current node, registers it and starts the harness with the brief.
- Liveness: the collector checks registered agents' hosts and sessions; an agent whose node rebooted is restarted on a live node with its resume command and `notes.md` as the brief.
- Messages: `mdwatch agent send ID FILE|-` writes one file into the inbox; `mdwatch agent inbox` lists and marks read. This replaces harness peer messages and the relay script.
- Waking: the collector wakes an agent for new attention items or inbox messages by typing a short line into its tmux pane (`tmux send-keys`) or, if it is not running, by starting it with a brief. A wake is a journal record; repeated wakes back off.
- Agent instructions (an `AGENTS.md`-style skill shipped with mdwatch) define the contract: act only through `mdwatch act`, cite evidence ids in every report and action, keep durable state in `notes.md`, never edit campaign data.
- Coordinator: one per user; reads `top --json` and the attention queue, steers campaign agents by message, starts investigators (one-shot agents with a brief that write a report into the journal and exit), acts within policy, reports actions to the user in its own pane and the Actions log.

### Site adapters

- Interface: list partitions and accounts, exclusion list read/add, node health check, resubmit a job, install the scheduler entry, scratch locations.
- `lawrencium`: implemented by calling nano-lrc-skills tools (`lrc-exclude`, `lrc-job-nodes`, `lrc-resubmit`, `lrc-partitions`); shipped with nano-lrc-skills.
- `nersc`: later; `scrontab` scheduling, its own node health limits.
- A generic SLURM fallback with no exclusion or resubmit support, so mdwatch works anywhere.

## Phases

Each phase ships, is tested and deployed before the next.

1. Foundation: `~/.mdwatch` layout, journal, migration, Python package skeleton, collector lease, index; port `watch`, `events`, `show`, `wait`, `cancel`, `status` behind the existing tests.
2. Overview: campaigns registry, attention queue with ack, `top --once/--json`, `nodes`.
3. Dashboard: read-only Textual app over `top`.
4. Actions: `act`, `advise`, policies, dashboard actions.
5. Agents: registry, launch/resume, messages, wake, liveness; retire the relay.
6. Coordinator and investigators, agent instructions, end-to-end drills (simulated SLOW, failure, reboot).
7. NERSC adapter.

## Rollout and compatibility (my calls, from the design review)

- Opt-in per user. The Python version ships as mdwatch 1.0 on a separate deployment path; bash 0.x stays on its current path for members who have not moved. `mdwatch migrate` moves one user: it copies state into `~/.mdwatch`, writes a `migrated` marker in the old state folder, and installs the new scheduler entry. A last 0.x release, deployed to everyone first, makes the old `watch` exit when that marker exists, so old timers on other login nodes stop by themselves and no night has two collectors on different state roots.
- Reversible: `mdwatch migrate --back` removes the marker and the new scheduler entry; the old state folder is never deleted by migration.
- Live waits survive: 0.14.1 waits re-exec the installed version, so 1.0 accepts the same `wait` arguments (`--dir`, `--on`, `--fail-fast`, `--since`, `--rc`) and output.
- Tests: behaviour is the contract (events emitted, `wait`/`cancel` output and exit codes, hook input, notification text). Assertions that read internal files (`known_jobs`, `jobs/*.rate`, `last_poll`, `hosts/`) are rewritten as checks on `--json` output in phase 1, in a separate commit before the port.
- Hosts: the CLI runs on login nodes. Commands also work where Python >= 3.12 exists but no index can be kept (read the journal directly, slower); job scripts keep calling only `mdwatch wait`/`events`.
- Campaign membership: a job belongs to a campaign if its workdir is under one of the campaign's dirs, or it descends from a campaign job through a recorded `act resubmit`, or its comment carries `mdwatch:campaign=NAME`.
- Existing hooks keep working. When a user runs a coordinator, the opencode diagnosis hook skips jobs of registered campaigns (investigators replace it). ntfy settings are left as they are; the new flows send no pushes.
- `act` as the only path is enforced in layers, since agents can always reach `scancel` by full path: generated harness permission rules where the harness supports them (deny `scancel`, `sbatch`, `scontrol update`, `lrc-exclude`, `rm` in campaign dirs), and detection: the collector raises an attention item for any cancel, requeue or exclusion of a campaign job that has no matching `act` record.

## Testing

- Black-box CLI tests with fake SLURM clients (the existing suite, kept green through the port).
- Index: incremental ingest equals full rebuild; corrupt or missing index rebuilds.
- Concurrency: two collectors with overlapping leases produce no duplicate events in the index; writes are atomic under concurrent readers.
- `act` refuses every disallowed case in the policy.
- Dashboard: Textual pilot tests on recorded snapshots.
- Site tests on the real cluster for adapter facts.

## Left to the builder

- Exact schema, record fields beyond those named, CLI flag spellings, module structure.
- Lease timings, retention defaults, refresh intervals, within the limits above.
- Which theseus-lab files to vendor and how far to adapt them.
- Packaging details of the shared virtualenv.
