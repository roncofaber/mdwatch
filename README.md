# mdwatch

Job event watcher for SLURM. It polls your jobs once a minute, writes one JSON file per state change, runs your hook scripts on each event, and can push notifications to your phone through [ntfy](https://ntfy.sh). It works for any kind of job, needs no root access and no daemon, and needs only Python 3.12 (standard library), the SLURM client tools and coreutils.

Agents and scripts can ask "what happened?" (`mdwatch events`) or block until a job ends (`mdwatch wait`) instead of polling `squeue` in a loop. Agents should run `mdwatch wait` as a background command, since a foreground wait outlives most tool timeouts.

## Install

```bash
git clone https://github.com/roncofaber/mdwatch.git
mdwatch/bin/mdwatch install
mdwatch status
```

mdwatch needs Python 3.12 or newer; the shim picks `$MDWATCH_PYTHON`, the checkout's `.venv`, then `python3.12`, `python3.13` and `python3`, and exits 2 if the one it finds is older. `install` creates the home directory with `config.toml`, `hooks.d/00-log-to-file.sh`, `events/` and `probes/`, links `~/.local/bin/mdwatch`, and schedules `mdwatch watch` every minute: a cron entry, or a systemd user timer where crontab is not allowed. For the timer to keep running after you log out, the cluster must allow `loginctl enable-linger $USER`. `mdwatch remove` unschedules it and keeps your events.

## Layout

Everything lives under `~/.mdwatch` (override with `MDWATCH_HOME`):

- `config.toml`: settings (see [Configuration](#configuration)).
- `journal/YYYY-MM/*.ndjson`: the append-only journal, one file per collector run; every event is a journal record first.
- `campaigns/NAME/campaign.toml`: one folder per registered campaign (see `mdwatch campaign`).
- `events/`: one JSON file per event, derived from the journal.
- `lease`, `collector/`, `hosts/`: the collector lease, its state and one heartbeat per login node.
- `hooks.d/`, `probes/`, `logs/`: your hooks, your probes, the warnings log and `logs/slurm_errors.log` (one `TIME HOST COMMAND exit N: LAST_STDERR_LINE` line per failed SLURM command, such as a controller that cannot be contacted).

Only one collector runs at a time. Each `mdwatch watch` pass tries to take a lease (`lease` holds `host`, `pid`, `epoch` and `expires`); the holder polls and the other login nodes stand by until the lease expires, so events are not duplicated and a second login node takes over when the first goes down. `mdwatch status --json` shows the current `lease`.

The journal is the source of truth. A per-node SQLite index of it, kept under `/tmp` (set `MDWATCH_INDEX` to move it), answers `events` and `show` quickly and is rebuilt from the journal whenever it is missing. `wait` does not use the index: it reads the shared event files and `sacct`, so it runs on compute nodes too and a job can wait for another job without a login node.

## Commands

| Command | Purpose |
|---|---|
| `mdwatch events [N]` | last N events, one line each |
| `mdwatch show JOBID [LINES]` | the job's latest event, workdir, and the tail of its stdout/stderr |
| `mdwatch wait JOBID... [--dir DIR]... [--timeout S] [--any\|--fail-fast] [--on EVENT,...]` | block until the jobs end; exit 0 if all finished, 1 otherwise, 124 on timeout. `--any` returns when the first job ends, `--fail-fast` when one ends other than FINISHED; the jobs still running are listed on stderr. `--dir DIR` adds your queued jobs whose workdir is DIR or below it, including jobs submitted while waiting. `--on SLOW,STALLED,PENDING_TOO_LONG` returns 3 when a watched job raises one of these events after the wait started; a watched job whose newest event is already one of them is reported on stderr (`already raised`) and not counted, use `--since EPOCH` to replay. A wait hands its unreported jobs to a newer installed version: it runs `"$MDWATCH_SELF" version` (default: the script itself) after each sleep and re-execs when the version differs |
| `mdwatch config set KEY VALUE` | write a setting among the top-level settings of `config.toml`; an unknown key or a bad value exits 2 and writes nothing |
| `mdwatch cancel JOBID... -m WHY` | record why, then `scancel`: the `CANCELLED` event carries `cancel_reason`, and `wait` reports `CANCELLED_EXPECTED`, which `--fail-fast` and the exit code do not count as a failure |
| `mdwatch campaign add NAME DIR... [-m DESCRIPTION]` | register a campaign: a job belongs to it when its workdir is one of the DIRs (stored resolved and absolute) or below it, or its comment has `campaign=NAME` |
| `mdwatch campaign list\|show NAME [--json]` | campaigns with job counts per phase (`PENDING`, `RUNNING`, or the terminal state); `show` lists the jobs |
| `mdwatch campaign remove NAME` | unregister a campaign; its jobs are untouched |
| `mdwatch attention [--all] [--json]` | open problems: jobs whose latest `FAILED`, `TIMEOUT`, `OUT_OF_MEMORY`, `NODE_FAIL`, `BOOT_FAIL`, `DEADLINE`, `SLOW`, `STALLED`, `SHORT_OF_TARGET`, `PENDING_TOO_LONG` or `DEPENDENCY_NEVER_SATISFIED` event is not yet closed, `HOST_DOWN` and `HOST_SLURM_DOWN` hosts and a `CLUSTER_SLOW` spell. An item is `JOBID:STATE` (or `host:HOST:HOST_DOWN`, `cluster:CLUSTER_SLOW`), derived from the journal and escalated after `MDWATCH_ATTENTION_TIMEOUT` minutes; items whose last event is older than `MDWATCH_ATTENTION_DAYS` days are not listed; `--all` adds closed items. A later terminal event, `STARTED`, `HOST_BACK`, `HOST_SLURM_OK` or `CLUSTER_RECOVERED` resolves the matching items; a terminal problem stays open until acked, or until the same workdir has a later `FINISHED` job |
| `mdwatch attention ack ID... -m WHY [--by NAME] [--until resolved\|DUR]` | close items until a newer event of the same item; an unknown ID exits 2 and writes nothing. With `--until`, PENDING_TOO_LONG and SLOW repeats that bring nothing new (same reason, own jobs ahead and `pend_check` output; same severity) are not raised until the item resolves or DUR (N hours, Nh or Nm) passes |
| `mdwatch nodes [--json\|--markdown]` | nodes on the exclusion list (`MDWATCH_EXCLUDED_CMD`, TSV lines `NODE LAYER PARTITION RECHECK STATUS REASON`) and suspect nodes named in `SLOW` or `NODE_FAIL` events of the last `MDWATCH_SLOW_MEMORY` days, except `SLOW` events with `cluster_slow` 1 or of a job a `CLUSTER_SLOW` event lists, and `SLOW` events of a job that ran on an excluded node (that node explains them); a suspect is cleared automatically when a later job with a `rate=` tag ran on the node without a `SLOW` event and either ended `FINISHED` or has run longer than `MDWATCH_RATE_WARMUP` plus `MDWATCH_RATE_WINDOW` minutes; cleared nodes are listed (`cleared` in JSON: `node`, `by`, `why`, `ts`); a failing `excluded_cmd` is reported as a warning (`excluded_error` in JSON); every node carries its `leaf` and `fabric` from `scontrol show topology`, and leaves holding more than one excluded or suspect node are listed with their size (`leaves` in JSON); `--markdown` prints the same as a Markdown report |
| `mdwatch nodes clear NODE... -m WHY [--by NAME]` | clear suspects by hand: the node's evidence up to its newest `SLOW` or `NODE_FAIL` event is hidden and a later one makes it a suspect again; journals one `node_clear` record per node; a node that is not a suspect exits 2 and writes nothing |
| `mdwatch hardware [--json]` | node groups per partition (cores, sockets x cores x threads, memory rounded to 8 GB, features, GRES) from `scontrol show node`, with the CPU model where probed and, from `scontrol show topology`, the fabric (top switch) and leaf switch counts; written to `hardware.json` in the state dir on every run, with each node's leaf and fabric |
| `mdwatch hardware --probe PART...` | submit five-minute `lscpu` jobs pinned to `MDWATCH_HARDWARE_PROBE_NODES` up nodes spread over each node group of these partitions (a group can mix CPU models SLURM does not show) with `MDWATCH_SUBMIT_CMD` (tagged `mdwatch:off`); outputs go to `hardware/`, and a later `mdwatch hardware` reads the CPU models |
| `mdwatch top [--once] [--json]` | one screen: collector health, open attention items, campaigns with job counts and slow jobs, jobs outside any campaign, excluded and suspect nodes. It prints the settings that filter it (`attention_timeout`, `attention_days`, `slow_memory`, `host_stale`); a missing lease or no fresh host heartbeat shows as a `COLLECTOR_SILENT` item. `--json` prints `version`, `generated`, `settings`, `health`, `attention`, `campaigns`, `other_jobs`, `nodes` and `agents` |
| `mdwatch status [--json]` | configuration and scheduler state; `--json` prints one object with `version`, `user`, `clusters`, `home`, `hooks_active`, `scheduler`, `lease`, `index`, `settings` (each setting's `value` and `source`), `hosts` (`host`, `age_min`), `warnings` (last 5) and `known_jobs` |
| `mdwatch watch` | one poll pass (the scheduler runs this) |
| `mdwatch install` / `remove` | schedule or unschedule the watcher |
| `mdwatch daemon` | foreground poll loop, a last-resort scheduler |

## Events

| Event | When |
|---|---|
| `SUBMITTED` | job first seen pending |
| `STARTED` | job begins running; `slow_nodes_of` names an earlier `SLOW` job (last `MDWATCH_SLOW_MEMORY` days) whose node set this job contains or, with two or more nodes, lies inside, and the push goes at high priority |
| `REQUEUED` | running job went back to pending |
| `PENDING_TOO_LONG` | job eligible to start has pended for its `pend_warn` time (opt-in, see below); carries the pending `reason`, `pending_hours`, `pending_minutes` and, when it waits on `Priority`, `ahead_own`: your eligible jobs in the same partition that SLURM ranks above it (lower them with `scontrol update JobId=J Nice=100`); repeated every `MDWATCH_PEND_REPEAT` hours while the job stays pending (`repeat` is 1 on a repeat) and carries `pend_check`, the output of `MDWATCH_PEND_CHECK` |
| `DEPENDENCY_NEVER_SATISFIED` | pending job's reason became `DependencyNeverSatisfied`: a job it depends on ended in a state the dependency rules out (e.g. `afterok` on a failed job), so it will never start unless the dependency is changed |
| `NEAR_TIMEOUT` | elapsed time passed `MDWATCH_WALLTIME_WARN` percent of the limit (default 90, per job `walltime_warn`) |
| `STALLED` | running job produced no output for the stall window (opt-in, see below) |
| `SLOW` | a `rate=` job's probe reported progress more than `MDWATCH_RATE_DROP` percent slower than expected (opt-in, see below); carries `cause` (`node` when `MDWATCH_SLOW_CHECK` names suspects, even during a spell; else `fabric` or `site` when the job's fabric is in a `CLUSTER_SLOW` spell, `node` when the other measured jobs on its fabric run at their healthy rate, else `unknown`), `node`, `leaves` (`LEAF:COUNT,...` from `scontrol show topology`, most nodes first; also on `STARTED`), `rate`, `expected_rate`, `severe` (1 below `MDWATCH_RATE_SEVERE` percent of the expected rate, pushed at urgent priority), `repeat` (1 for a repeat), `suspect_nodes` (output of `MDWATCH_SLOW_CHECK`), `check_error` (why that command failed: its exit status and last stderr line, or a timeout after `MDWATCH_CHECK_TIMEOUT` seconds), `log` and the probe's own keys (`lammps_log` for LAMMPS); repeated every `MDWATCH_SLOW_REPEAT` hours while the job stays slow |
| `MOVE_PLANNED`, `JOB_MOVED`, `MOVE_DID_NOT_START` | from `move=` and `MDWATCH_PEND_MOVE` (see below): a dry-run plan (journaled, not pushed), a move done, and a moved job still pending at the next try; they carry `from`, `to` and `idle` (`moved_minutes` and `reason` for `MOVE_DID_NOT_START`) |
| `CLUSTER_SLOW`, `CLUSTER_RECOVERED` | journaled as `host_event` records with `host_name` `cluster`, and pushed. Jobs are grouped by fabric (the top-level switch of `scontrol show topology` over the job's first node, else its partition); a fabric is slow when at least `MDWATCH_CLUSTER_SLOW_JOBS` running `rate=`, `peer=` or `target` jobs have a fresh rate and a healthy rate there, at least `MDWATCH_CLUSTER_SLOW_SHARE` percent of them and their median run more than `MDWATCH_CLUSTER_DROP` percent below their healthy rate, for `MDWATCH_SLOW_WINDOWS` windows in a row. `CLUSTER_SLOW` is emitted when a fabric becomes slow, `CLUSTER_RECOVERED` when none is; `CLUSTER_SLOW` carries `scope` (`leaf` when every slowed job uses one leaf that no unslowed job there uses, `fabric`, or `site` when several fabrics are slow at once), `fabrics`, `leaf`, `jobs`, `partitions`, `drop`, `rates` (`JOBID (PARTITION) NOW/HEALTHY`) and `slurm_errors` (failed SLURM commands in the last hour). A workdir's healthy rate on a partition is the median of its last `MDWATCH_HEALTHY_SAMPLES` windows, counting only windows no more than `MDWATCH_CLUSTER_DROP` percent below it once `MDWATCH_RATE_BASELINE` are known, so a chain's segments share it. During a spell `MDWATCH_PEND_MOVE` is not offered partitions whose nodes are all on a slow fabric |
| `SHORT_OF_TARGET` | a `target` job will stop before its target step: two measurements in a row project, at the measured rate, a final step below the target within the time left (walltime, or the probe's `stop_after` if sooner) (opt-in, see below); carries `step`, `target`, `rate`, `projected_step`, `remaining_seconds`, `needed_seconds`, `pending_segments`. The time left includes your pending jobs with the same workdir (the rest of a chain), each counted at its time limit or `stop_after` if sooner |
| `FINISHED`, `FAILED`, `TIMEOUT`, `CANCELLED`, `OUT_OF_MEMORY`, `NODE_FAIL`, `PREEMPTED`, `BOOT_FAIL`, `DEADLINE` | terminal state from accounting |

Terminal events of jobs with a probe also carry the keys of its `final` report (see [Probes](#probes)). For LAMMPS (jobs tagged `lammps`, or `rate=` without `probe=`) these are `lammps_log` and the load imbalance of its last "MPI task timing breakdown": `pair_varavg`, `kspace_varavg` (%varavg) and `max_over_avg` (largest max/avg time of the two). A slow or unhealthy node shows as high values.

Array tasks are tracked individually (`1234_7`). Jobs that start and end between two polls are still caught from accounting. Events live in `~/.mdwatch/events/`; a terminal event looks like:

```json
{
  "timestamp": "2026-09-23T12:36:37Z",
  "cluster": "local",
  "user": "alice",
  "jobid": "1234567",
  "name": "relax_run",
  "state": "FINISHED",
  "exitcode": "0:0",
  "node": "node042",
  "elapsed": "08:12:44",
  "timelimit": "12:00:00",
  "time_used": "68%",
  "cpus": "24",
  "cpu_efficiency": "91%",
  "max_rss": "2.2G",
  "req_mem": "60G",
  "workdir": "/scratch/alice/relax",
  "stdout": "/scratch/alice/relax/slurm-1234567.out",
  "stderr": "/scratch/alice/relax/slurm-1234567.out"
}
```

Empty fields are omitted. `time_used`, `cpu_efficiency` and `max_rss` help you size future `--time` and `--mem` requests.

## Per-job options

Put options in the job comment; mdwatch reads the `mdwatch:` token and ignores the rest:

```bash
sbatch --comment=mdwatch:stall=30,notify=high job.sh
```

| Option | Effect |
|---|---|
| `off` | ignore this job entirely |
| `stall=MIN` | emit `STALLED` if no file under the workdir or the job's stdout/stderr changed for MIN minutes |
| `watch=PATH` | also count changes under PATH as activity |
| `walltime_warn=PCT` / `walltime_warn=off` | NEAR_TIMEOUT at PCT percent of the limit, or never (e.g. for segments that stop themselves before the limit) |
| `pend_warn=DUR` / `pend_warn=PCT%[:MIN[:MAX]]` / `pend_warn=off` | emit `PENDING_TOO_LONG` (again every `MDWATCH_PEND_REPEAT` hours while it stays pending) when the job has pended DUR (`N` or `Nh` hours, `Nm` minutes) or PCT percent of its time limit, clamped to MIN and MAX, since it became eligible; e.g. `pend_warn=25%:1h:12h`. Time spent waiting on a dependency (`Dependency`) or a `--begin` time (`BeginTime`) does not count. An invalid value disables the warning for that job and is listed by `mdwatch status`; `off` overrides `MDWATCH_PEND_WARN` |
| `move=PART:PART...` | while the job pends on `Resources` or `Priority`, after `MDWATCH_PEND_MOVE_AFTER` minutes and then every `MDWATCH_PEND_MOVE_EVERY` minutes, run `MDWATCH_PEND_MOVE JOBID PART:PART...`; a `moved JOBID from OLD to NEW (idle=N)` line gives `JOB_MOVED`, a `would move ...` line (a dry run) gives `MOVE_PLANNED` once per target; `off` disables it |
| `peer=NAME` | jobs running the same system (implies `lammps` unless `probe=` is set): measure their progress rate like `rate=` and, emit `SLOW` for a job more than `MDWATCH_PEER_DROP` percent below the reference (again, even while acknowledged, when it falls another `MDWATCH_PEER_DROP` percent below the rate of its last peer `SLOW`): the job's own healthy rate on the partition (see `CLUSTER_SLOW`), or, when that is more than `MDWATCH_PEER_DROP` percent below the slowest healthy rate of the other NAME workdirs there (it was learned on bad nodes) or unknown, that slowest rate; with no healthy rate at all, the fastest running peer on the partition or the best rate remembered for NAME there over `MDWATCH_SLOW_MEMORY` days, else the slowest of the best rates on the other partitions. A replica slower by nature is held to itself; a job slow from its first sample to its peers. The event carries `peer`, `peer_job`, `peer_ref` (what the reference is) and `expected_rate` |
| `rate=STEPS_PER_S` or `rate=PART:N/PART:N...` | after `MDWATCH_RATE_WARMUP` minutes, measure the progress rate reported by the job's probe (default `lammps`: timesteps of the newest LAMMPS log under the workdir or `watch=` path) over `MDWATCH_RATE_WINDOW` minutes; emit `SLOW` if it is more than `MDWATCH_RATE_DROP` percent below STEPS_PER_S, again every `MDWATCH_SLOW_REPEAT` hours while it stays slow. Set it below the spread of healthy nodes. A per-partition list sets the expected rate on each listed partition and none elsewhere, so a job moved to another partition is held to that partition's value |
| `target` / `target=STEP` | emit `SHORT_OF_TARGET` once if the run will not reach its target step: the probe's `target` (LAMMPS: the last `run N [upto]`), or STEP. Needs no expected rate. On a chain, tag every segment: pending segments in the same workdir count toward the time left |
| `probe=NAME` | progress probe for `rate=` and the terminal event (see [Probes](#probes)) |
| `lammps` | same as `probe=lammps` without `rate=`: load-imbalance figures in the terminal event |
| `notify=off` / `notify=high` | suppress, or always send at high priority |
| any `key=value` | passed to hooks in the event's `tags` field (e.g. `agent=off`) |

Set `MDWATCH_STALL_MINUTES` to apply a stall window to every job, and `MDWATCH_PEND_WARN` (same forms as `pend_warn=`) for a default pending limit.

## Probes

A probe teaches mdwatch to read one program's output. It is an executable named after the program, looked up in `MDWATCH_PROBES_DIR`, then `~/.mdwatch/probes/`, and then in `probes/` of this repository, so a user probe overrides a shipped one. mdwatch calls it with a mode and the job's workdir and `watch=` path, with `MDWATCH_SCAN_DEPTH` set to the search depth, and reads `key=value` lines from its stdout:

| Call | Prints |
|---|---|
| `NAME progress DIR...` | `step=N`, a counter that grows as the run advances (timesteps, frames, SCF cycles), and `log=PATH`, the file it read (a new file starts a new measurement); optionally `target=N`, the step the run ends at, and `stop_after=S`, the seconds after job start at which the program stops itself; any other keys are added to `SLOW` and `SHORT_OF_TARGET` |
| `NAME final DIR...` | keys added to the job's terminal event; `MDWATCH_JOB_ID`, `MDWATCH_JOB_STATE`, `MDWATCH_JOB_STDOUT` and `MDWATCH_JOB_STDERR` are set |

A probe prints nothing when it finds no data, must finish within `MDWATCH_PROBE_TIMEOUT` seconds (default 20) and may be written in any language. An unknown probe name is listed by `mdwatch status`. Shipped probes: `lammps`.

## Hooks

Every executable in `~/.mdwatch/hooks.d/` runs on each event with the event JSON on stdin, its path in `MDWATCH_EVENT_FILE`, the mdwatch home in `MDWATCH_HOME` and the resolved `ntfy_topic` and `ntfy_url` in `MDWATCH_NTFY_TOPIC` and `MDWATCH_NTFY_URL`. Hooks inherit the watcher's environment, which under cron or a systemd timer is minimal; set what a hook needs in the `[hook_env]` table of `config.toml` (see [Configuration](#configuration)). Hooks run detached with a timeout (`MDWATCH_HOOK_TIMEOUT`, default 30 s), so a slow hook never delays the poll. To receive only some states, add a line near the top of the hook:

```bash
# mdwatch-states: FAILED TIMEOUT OUT_OF_MEMORY
```

Examples in `examples/`:

- `log-to-file.sh`: one line per event in `hooks.log` (installed by default).
- `ntfy.sh`: standalone ntfy push, if you want different formatting from the built-in one.
- `opencode-agent.sh`: starts a headless [opencode](https://opencode.ai) agent that diagnoses failed or stalled jobs. It runs read-only in the job's workdir (it can read files and run `sacct`, `squeue` and `mdwatch show`, but cannot edit, submit or cancel), writes its log to `~/.mdwatch/agent_logs/`, and pushes its final `DIAGNOSIS:` line to ntfy. Agents run one at a time (opencode keeps its sessions in one SQLite database, which breaks under concurrent writers on NFS homes); each agent is told about other jobs that failed in the last 10 minutes, and a job already named in a sibling's diagnosis is skipped, so a batch of chains failing for one reason produces one diagnosis. Timers and cron do not load your shell profile, so it sources `MDWATCH_AGENT_ENV` (default `~/.secrets.env`) for API keys. It reads `MDWATCH_AGENT_MODEL` (opencode's configured model if unset) and `OPENCODE_BIN` (default `~/.opencode/bin/opencode`, then `PATH`) from its environment: set them in `[hook_env]`. The diagnosis push uses the hook environment's `MDWATCH_NTFY_TOPIC` and `MDWATCH_NTFY_URL`.

## Configuration

`~/.mdwatch/config.toml`; every setting is optional. Keys are the `MDWATCH_` names in lower case (`ntfy_topic`, `walltime_warn`, ...), and an unknown key is an error. Settings go before any table; `mdwatch config set KEY VALUE` writes one there and checks its value:

```toml
ntfy_topic = "my-unguessable-topic"
walltime_warn = 90
```

A config error stops all watching: the collector then writes it to `warnings.log` and pushes it once at urgent priority.

The table `[hook_env]` holds string values that are exported to every hook's environment, for example:

```toml
[hook_env]
MDWATCH_AGENT_MODEL = "cborg/lbl/cborg-coder-max"
OPENCODE_BIN = "/home/alice/.opencode/bin/opencode"
```

Environment variables `MDWATCH_*` override `config.toml`. The settings below are listed by their environment variable names, with their defaults:

```bash
MDWATCH_CLUSTERS=           # squeue/sacct -M value; empty = local cluster
MDWATCH_NTFY_TOPIC=         # enables pushes; choose an unguessable topic name
MDWATCH_NTFY_URL=https://ntfy.sh
MDWATCH_NTFY_STATES="STARTED REQUEUED PENDING_TOO_LONG DEPENDENCY_NEVER_SATISFIED NEAR_TIMEOUT STALLED SLOW SHORT_OF_TARGET HOST_DOWN HOST_BACK HOST_SLURM_DOWN HOST_SLURM_OK CLUSTER_SLOW CLUSTER_RECOVERED JOB_MOVED MOVE_DID_NOT_START FINISHED FAILED TIMEOUT ..."
MDWATCH_WALLTIME_WARN=90    # percent of the time limit for NEAR_TIMEOUT
MDWATCH_PEND_WARN=          # default pend_warn for every job, e.g. 25%:1h:12h; empty = only tagged jobs
MDWATCH_PROBES_DIR=         # extra probes directory, searched before the shipped ones
MDWATCH_PROBE_TIMEOUT=20    # seconds a probe may run
MDWATCH_CHECK_TIMEOUT=120   # seconds slow_check and pend_check may run
MDWATCH_RATE_DROP=25        # SLOW when a rate= job is this percent below its expected rate
MDWATCH_SLOW_WINDOWS=2      # ... in this many consecutive rate windows (rate= and peer=), so one stall such as a restart write does not count
MDWATCH_RATE_SEVERE=30      # below this percent of the expected rate, SLOW pushes at urgent priority
MDWATCH_TARGET_MARGIN=0     # SHORT_OF_TARGET unless the time left covers the remaining steps with this percent spare
MDWATCH_RATE_BASELINE=3     # windows before a workdir's healthy rate on a partition is known
MDWATCH_HEALTHY_SAMPLES=12  # the healthy rate is the median of this many recent healthy windows
MDWATCH_CLUSTER_SLOW_JOBS=3  # CLUSTER_SLOW needs this many measured jobs on a fabric; 0 = off
MDWATCH_CLUSTER_SLOW_SHARE=60  # ... with this percent of them (and their median) below their healthy rate
MDWATCH_CLUSTER_DROP=8      # ... by more than this percent; also the dip that keeps a window out of the healthy rate
MDWATCH_PEER_DROP=15        # peer= jobs: SLOW when this percent below their reference (0 = off)
MDWATCH_SLOW_REPEAT=3       # hours between repeated SLOW events while a job stays slow; 0 = once
MDWATCH_SLOW_CHECK=         # command run with the job id on SLOW, e.g. a per-node health check; its output
                            # lines ("NODE WHY") go in the event as suspect_nodes and in the push
MDWATCH_PEND_REPEAT=3       # hours between repeated PENDING_TOO_LONG events while a job stays pending; 0 = once
MDWATCH_PEND_CHECK=         # command run with the job id on PENDING_TOO_LONG, e.g. where the job could start; its
                            # first 20 output lines go in the event as pend_check and in the push
MDWATCH_PEND_MOVE=          # command run as CMD JOBID PARTS for move= jobs, e.g. "lrc-pend-check --move -n" (dry run)
MDWATCH_PEND_MOVE_AFTER=10  # minutes a job pends on Resources or Priority before the first try
MDWATCH_PEND_MOVE_EVERY=15  # minutes between tries for one job
MDWATCH_SUBMIT_CMD=sbatch   # how mdwatch hardware --probe submits, e.g. a wrapper that adds account and QOS
MDWATCH_HARDWARE_PROBE_NODES=2  # nodes probed per node group, spread over the group
MDWATCH_SLOW_MEMORY=14      # days a SLOW job's node set is remembered for slow_nodes_of
MDWATCH_RATE_WARMUP=10      # minutes of running before the rate is measured
MDWATCH_RATE_WINDOW=20      # minutes per rate measurement
MDWATCH_STALL_MINUTES=0     # default stall window; 0 = only jobs tagged stall=N
MDWATCH_KEEP_HOURS=48       # forget finished jobs after this long
MDWATCH_EVENT_DAYS=60       # delete older event files
MDWATCH_HOST_STALE=15       # HOST_DOWN after this many minutes without a pass from a host; 0 = off
# A host whose squeue fails at the start of a pass skips the pass and gives up the lease; the lease holder reports
# HOST_SLURM_DOWN for it (pushed, in attention) and HOST_SLURM_OK when its SLURM commands work again.
MDWATCH_ATTENTION_TIMEOUT=30  # minutes after which an open attention item is ESCALATED
MDWATCH_ATTENTION_DAYS=14      # attention items whose last event is older are not listed
MDWATCH_EXCLUDED_CMD=         # command printing the excluded nodes as TSV (NODE LAYER PARTITION RECHECK STATUS REASON), run by `mdwatch nodes` with MDWATCH_PROBE_TIMEOUT
MDWATCH_HOOK_TIMEOUT=30     # seconds a hook may run
MDWATCH_WAIT_INTERVAL=20    # seconds between checks in mdwatch wait
MDWATCH_INTERVAL=60         # seconds between polls of mdwatch daemon; the collector lease lasts three times this
MDWATCH_LEASE_SETTLE=2      # seconds a new collector waits to confirm it won the lease
MDWATCH_STALL_DEPTH=4       # directory depth searched for activity (stall=) and passed to probes as MDWATCH_SCAN_DEPTH
MDWATCH_INDEX=              # path of the per-node SQLite index; empty = /tmp/mdwatch-UID/index-HASH.sqlite
```

Notifications from one poll are batched into a single push.

## Several hosts

The timer can run on several machines that share the home directory, for example two login nodes: the collector lease means only one polls at a time, and either host keeps watching when the other goes down. Each pass leaves a heartbeat in `~/.mdwatch/hosts/`. When another host's heartbeat is older than `MDWATCH_HOST_STALE` minutes, mdwatch pushes `HOST_DOWN` once (and lists it in `mdwatch status`), then `HOST_BACK` when that host's timer runs again. `mdwatch status` shows each host's last pass; a host silent for 7 days is forgotten.

## Site notes: LBL Lawrencium (LRC)

These notes apply only to the Lawrencium cluster at Berkeley Lab; the tool itself is site-independent.

- `crontab` and `scrontab` are disabled for regular users, so `install` falls back to the systemd user timer. Linger is enabled for users, so the timer survives logout, but the login nodes keep it on a tmpfs root: a reboot loses linger and stops the timer until you log in and turn it on again (`loginctl enable-linger`, or `lrc-resume` from nano-lrc-skills). Enable linger and the timer on two login nodes so one keeps watching while the other reboots.
- `/usr/bin/python3` is Python 3.6, too old for mdwatch; the login nodes have `/usr/bin/python3.12`, which the shim finds.
- For the agent hook, LBL's CBorg gateway serves free models; configure a CBorg provider in opencode and set `MDWATCH_AGENT_MODEL` to it (for example `cborg/lbl/cborg-coder-max`).

## Development

```bash
python3.12 -m venv .venv && .venv/bin/pip install -e '.[dev]'
.venv/bin/pytest -q && .venv/bin/ruff check src tests/py
tests/run.sh    # scenario tests against fake squeue/sacct/scontrol
```
