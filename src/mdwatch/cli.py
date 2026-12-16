import argparse
import sys

from mdwatch import __version__
from mdwatch.config import ConfigError, load_config

USAGE = """\
mdwatch - SLURM job event watcher with a local hook system.

Watches all of a user's SLURM jobs, diffs the queue against the last known
state, and on every transition writes an event JSON file, runs the hooks in
hooks.d with the event on stdin, and optionally pushes a notification via ntfy.

Usage:
  mdwatch watch                       one poll pass (cron or the systemd timer runs this)
  mdwatch events [N]                  show the last N events
  mdwatch show JOBID [LINES]          event JSON, workdir and tails of the job's stdout/stderr
  mdwatch wait JOBID... [--timeout S] block until the jobs end; exit 0 if all FINISHED,
                                      1 if any ended otherwise, 124 on timeout; --any returns when the
                                      first job ends, --fail-fast when one ends other than FINISHED;
                                      --dir DIR (repeatable) adds your queued jobs whose workdir is DIR
                                      or below it, including jobs submitted while waiting;
                                      --on EVENT,... returns 3 when a job raises one of these events
                                      (e.g. SLOW,STALLED,PENDING_TOO_LONG) after the wait started
  mdwatch campaign add NAME DIR... [-m DESCRIPTION]   register a campaign: jobs whose workdir is under
                                      one of the DIRs, or whose comment has campaign=NAME
  mdwatch campaign list|show NAME [--json]   campaigns with job counts per phase
  mdwatch campaign remove NAME
  mdwatch attention [--all] [--json]  open problems (failed, stalled, slow, ... jobs and down hosts);
                                      escalated after MDWATCH_ATTENTION_TIMEOUT minutes, items whose last
                                      event is older than MDWATCH_ATTENTION_DAYS days are not listed
  mdwatch attention ack ID... -m WHY [--by NAME] [--until resolved|DUR]
                                      close items (ID is JOBID:STATE, host:HOST:HOST_DOWN or
                                      cluster:CLUSTER_SLOW); --until also
                                      drops PENDING_TOO_LONG and SLOW repeats that bring nothing new (same
                                      reason, own jobs ahead and pend_check output; same severity) until the
                                      item resolves or for DUR (N hours, Nh or Nm)
  mdwatch nodes [--json|--markdown]   nodes on the exclusion list (MDWATCH_EXCLUDED_CMD, TSV lines
                                      NODE LAYER PARTITION RECHECK STATUS REASON) and suspect nodes named
                                      in SLOW or NODE_FAIL events of the last MDWATCH_SLOW_MEMORY days;
                                      a suspect clears when a later rate= job ran on it without SLOW and
                                      finished, or has run longer than rate warmup + window; cleared
                                      nodes are listed
  mdwatch nodes clear NODE... -m WHY [--by NAME]   clear suspects until a newer SLOW or NODE_FAIL names
                                      them; a node that is not a suspect exits 2
  mdwatch top [--once] [--json]       one screen: collector health, open attention items, campaigns with
                                      job counts, excluded and suspect nodes (--once is the default)
  mdwatch hardware [--json]           node groups per partition (cores, sockets, memory, features, GRES)
                                      from scontrol, with the CPU model where probed; saved to
                                      hardware.json, refreshed by every run
  mdwatch hardware --probe PART...    submit lscpu jobs on MDWATCH_HARDWARE_PROBE_NODES nodes spread over
                                      each node group of these partitions (with MDWATCH_SUBMIT_CMD); a
                                      later run reads the CPU models
  mdwatch status [--json]             configuration and scheduler state; --json prints one JSON object
  mdwatch config set KEY VALUE        write a setting among the top-level settings of config.toml (before
                                      [hook_env]); an unknown key or a bad value exits 2 and writes nothing
  mdwatch cancel JOBID... -m WHY      record why, then scancel: the CANCELLED event carries the reason and
                                      wait reports CANCELLED_EXPECTED, which does not count as a failure
  mdwatch status                      show watcher configuration
  mdwatch install                     create dirs, config, hooks, cron or systemd timer
  mdwatch daemon                      foreground poll loop (last-resort scheduler)
  mdwatch remove                      remove cron/timer (state is kept)
  mdwatch version

Events: SUBMITTED STARTED REQUEUED PENDING_TOO_LONG DEPENDENCY_NEVER_SATISFIED NEAR_TIMEOUT STALLED SLOW
SHORT_OF_TARGET,
then one terminal state:
FINISHED FAILED TIMEOUT CANCELLED OUT_OF_MEMORY NODE_FAIL PREEMPTED BOOT_FAIL DEADLINE.

Per-job options go in the job comment: sbatch --comment=mdwatch:stall=30,notify=high
  off           ignore the job entirely         notify=off|high  ntfy policy
  stall=MIN     STALLED when no output for MIN  watch=PATH       extra path to check for activity
  walltime_warn=PCT|off  NEAR_TIMEOUT threshold for this job
  pend_warn=DUR|PCT%[:MIN[:MAX]]|off  PENDING_TOO_LONG after DUR (N hours, Nh or Nm) or PCT % of the
                         time limit pending, not counting Dependency/BeginTime waits;
                         repeated every MDWATCH_PEND_REPEAT hours, MDWATCH_PEND_CHECK output added
  rate=STEPS_PER_S       SLOW (repeated every MDWATCH_SLOW_REPEAT hours while it lasts) when the job's
                         probe reports progress more than MDWATCH_RATE_DROP % slower
  target[=STEP]          SHORT_OF_TARGET when the run is projected to stop before its target step; your
                         pending jobs with the same workdir (the rest of a chain) count toward the time
                         left, and MDWATCH_TARGET_MARGIN asks for that percent spare
  move=PART:PART...      while pending on Resources or Priority, hand the job to MDWATCH_PEND_MOVE to
                         move it to one of these partitions (JOB_MOVED; MOVE_PLANNED in a dry run)
  probe=NAME             progress probe for rate= and the terminal event (default lammps); see probes/
  lammps                 same as probe=lammps: LAMMPS load-imbalance figures in the terminal event
  any other key=value is passed to hooks in the "tags" field (e.g. agent=off)
"""


def cmd_version(cfg, args: argparse.Namespace) -> int:
    print(f"mdwatch {__version__}")
    return 0


def cmd_help(cfg, args: argparse.Namespace) -> int:
    sys.stdout.write(USAGE)
    return 0


def cmd_watch(cfg, args: argparse.Namespace) -> int:
    from mdwatch.collector import run_pass

    return run_pass(cfg)


def cmd_wait(cfg, args: argparse.Namespace) -> int:
    from mdwatch.waiting import cmd_wait as run

    return run(cfg, args)


def cmd_cancel(cfg, args: argparse.Namespace) -> int:
    from mdwatch.commands import cmd_cancel as run

    return run(cfg, args)


def cmd_events(cfg, args: argparse.Namespace) -> int:
    from mdwatch.commands import cmd_events as run

    return run(cfg, args)


def cmd_show(cfg, args: argparse.Namespace) -> int:
    from mdwatch.commands import cmd_show as run

    return run(cfg, args)


def cmd_campaign(cfg, args: argparse.Namespace) -> int:
    from mdwatch.commands import cmd_campaign as run

    return run(cfg, args)


def cmd_attention(cfg, args: argparse.Namespace) -> int:
    from mdwatch.commands import cmd_attention as run

    return run(cfg, args)


def cmd_nodes(cfg, args: argparse.Namespace) -> int:
    from mdwatch.commands import cmd_nodes as run

    return run(cfg, args)


def cmd_top(cfg, args: argparse.Namespace) -> int:
    from mdwatch.overview import cmd_top as run

    return run(cfg, args)


def cmd_status(cfg, args: argparse.Namespace) -> int:
    from mdwatch.commands import cmd_status as run

    return run(cfg, args)


def cmd_install(cfg, args: argparse.Namespace) -> int:
    from mdwatch.scheduler import cmd_install as run

    return run(cfg, args)


def cmd_remove(cfg, args: argparse.Namespace) -> int:
    from mdwatch.scheduler import cmd_remove as run

    return run(cfg, args)


def cmd_config(cfg, args: argparse.Namespace) -> int:
    from mdwatch.config import mdwatch_home, set_setting

    rest = list(args.args)
    if len(rest) != 3 or rest[0] != "set":
        sys.stderr.write("usage: mdwatch config set KEY VALUE\n")
        return 2
    try:
        set_setting(mdwatch_home(), rest[1], rest[2])
    except ConfigError as e:
        sys.stderr.write(f"mdwatch: {e}\n")
        return 2
    return 0


def _config_alarm(err: ConfigError) -> None:
    import os
    import subprocess
    import tomllib

    from mdwatch.config import mdwatch_home
    from mdwatch.warnlog import warn_at

    home = mdwatch_home()
    text = f"config error, nothing is watched until it is fixed: {err}"
    if not warn_at(home, text):
        return
    topic, url = os.environ.get("MDWATCH_NTFY_TOPIC", ""), os.environ.get("MDWATCH_NTFY_URL", "")
    try:
        data = tomllib.loads((home / "config.toml").read_text())
        topic = topic or str(data.get("ntfy_topic", ""))
        url = url or str(data.get("ntfy_url", ""))
    except (OSError, tomllib.TOMLDecodeError):
        pass
    if topic:
        try:
            subprocess.run(["curl", "-s", "-m", "10", "-H", "Title: mdwatch: config error", "-H", "Priority: 5",
                            "--data-binary", text, f"{url or 'https://ntfy.sh'}/{topic}"],
                           stdout=subprocess.DEVNULL, check=False)
        except OSError:
            pass


def cmd_daemon(cfg, args: argparse.Namespace) -> int:
    from mdwatch.scheduler import cmd_daemon as run

    return run(cfg, args)


def cmd_hardware(cfg, args: argparse.Namespace) -> int:
    from mdwatch.hardware import cmd_hardware as run

    return run(cfg, args)


COMMANDS = {
    "install": cmd_install,
    "remove": cmd_remove,
    "daemon": cmd_daemon,
    "events": cmd_events,
    "show": cmd_show,
    "status": cmd_status,
    "campaign": cmd_campaign,
    "attention": cmd_attention,
    "nodes": cmd_nodes,
    "hardware": cmd_hardware,
    "top": cmd_top,
    "watch": cmd_watch,
    "wait": cmd_wait,
    "cancel": cmd_cancel,
    "config": cmd_config,
    "version": cmd_version,
    "help": cmd_help,
}
NO_CONFIG = {"version", "help", "remove", "config"}


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if not argv:
        sys.stdout.write(USAGE)
        return 0
    name, rest = argv[0], argv[1:]
    if name in ("-h", "--help") or any(a in ("-h", "--help") for a in rest):
        sys.stdout.write(USAGE)
        return 0
    command = COMMANDS.get(name)
    if command is None:
        sys.stderr.write(f"unknown command: {name}\n{USAGE}")
        return 1
    cfg = None
    if name not in NO_CONFIG:
        try:
            cfg = load_config()
        except ConfigError as e:
            sys.stderr.write(f"mdwatch: {e}\n")
            if name == "watch":
                _config_alarm(e)
            return 2
    try:
        return command(cfg, argparse.Namespace(args=rest))
    except KeyboardInterrupt:
        return 130
