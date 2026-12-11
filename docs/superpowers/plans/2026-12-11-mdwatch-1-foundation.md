# mdwatch 1.0 foundation (phase 1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port mdwatch's `watch`, `events`, `show`, `wait`, `cancel`, `status`, `install`, `remove`, `daemon` to a Python 3.12 package that keeps everything in `~/.mdwatch` (journal, collector lease, per-node SQLite index), with a reversible per-user `migrate`.

**Architecture:** Every login node's timer runs `mdwatch watch`; each writes a heartbeat, only the lease holder polls SLURM and rewrites `collector/state.json`. Every record (job events, cancels, imported legacy events) is appended to the writer's own NDJSON file under `journal/`; read commands refresh a disposable SQLite index in `/tmp/mdwatch-$UID/`. Today's event files, intent files and hooks keep their format, so hooks, `wait` and old 0.x processes keep working; a 0.15 bash release forwards every command to the 1.0 install once a user has migrated.

**Tech Stack:** Python 3.12 standard library at runtime (`sqlite3`, `tomllib`, `argparse`, `subprocess`, `json`); pytest and ruff for development; the existing bash suite `tests/run.sh` with fake SLURM clients.

**Spec:** `docs/superpowers/specs/2026-12-11-mdwatch-console-design.md` (phase 1, plus "Rollout and compatibility").

## Global Constraints

- Python `>= 3.12`; runtime imports only from the standard library. Dev only: `pytest>=8`, `ruff`.
- State root `~/.mdwatch`, overridden by `MDWATCH_HOME`. Every file is written to a temporary name in the same directory and renamed into place; nothing is edited in place except by its single owner.
- Event files keep today's name `YYYY-MM-DDTHHMMSSZ_JOBID_STATE.json`, today's field order (timestamp, cluster, user, jobid, name, state, then the event's fields), all values strings, empty fields dropped.
- `wait` keeps its arguments (`--timeout --any --fail-fast --on --dir --since --rc`), its output lines and exit codes (0 all FINISHED or CANCELLED_EXPECTED, 1 other end, 2 usage or nothing queued under `--dir`, 3 `--on` event, 124 timeout).
- SLURM client calls keep the exact argument strings of `bin/mdwatch` 0.14.1: `tests/fakebin.sh` dispatches on them (`-o JobID,MaxRSS `, ` -S `, `-o State `, `-o WorkDir,StdOut,StdErr `, `%Q`, `%i|%Z`, `-M CLUSTERS`).
- Every setting from the bash version keeps its name and default; the environment variable is `MDWATCH_` + the upper-case key. No new fixed thresholds: anything new that gates behaviour is a setting and appears in `status`.
- Hooks get the event on stdin and `MDWATCH_EVENT_FILE`, `MDWATCH_HOME`, and `MDWATCH_STATE_DIR` set to the home, run detached with `MDWATCH_HOOK_TIMEOUT`, honour `# mdwatch-states:`.
- Notifications still go through `curl` to ntfy, one push per pass, same titles and priorities.
- Repo rules: no em dashes; comments only for a non-obvious why; commit subjects imperative sentence case with no prefix and no attribution lines; stage files by name, never `git add -A` (the repo is on NFS).

## Review Focus

1. A journal line cut short (crash or NFS mid-write) must not break any read command: the index skips the incomplete tail and ingests it once complete. Test in Task 7.
2. `/tmp/mdwatch-$UID` missing, wiped, owned by someone else or not writable: commands rebuild or fall back to an in-memory index, never fail. Test in Task 7.
3. Two hosts collecting in the same minute (lease taken over while a slow pass still runs) must not show a job event twice: deterministic ids, index deduplicates. Test in Task 10.
4. Lost or corrupt `collector/state.json` must not re-announce every queued job as SUBMITTED/STARTED: the collector reseeds known states from the index. Test in Task 10.
5. Migration must not trigger live `wait --on` calls: copied event files keep their mtimes, and old timers on other login nodes forward to 1.0 instead of writing the old state. Tests in Tasks 2 and 15.

## File structure

```
pyproject.toml                 package metadata, version from mdwatch.__version__, pytest and ruff config
bin/mdwatch-py                 bash shim: picks Python >= 3.12, PYTHONPATH=src, exports MDWATCH_SELF; becomes bin/mdwatch in Task 16
src/mdwatch/__init__.py        __version__
src/mdwatch/__main__.py        version guard, calls cli.main
src/mdwatch/cli.py             argparse dispatch and usage text
src/mdwatch/config.py          settings table, config.toml + legacy config.env + environment
src/mdwatch/fsutil.py          atomic_write, now() (MDWATCH_NOW), iso()
src/mdwatch/journal.py         per-process NDJSON writer, reader, event ids
src/mdwatch/lease.py           collector lease
src/mdwatch/index.py           per-node SQLite index
src/mdwatch/slurm.py           SLURM client wrappers, durations, states
src/mdwatch/tags.py            job comment tags
src/mdwatch/emit.py            event files, journal records, hooks, ntfy batching
src/mdwatch/collector.py       collector state and the watch pass
src/mdwatch/checks.py          pending, walltime, stall checks
src/mdwatch/rate.py            probes, rate, SLOW, SHORT_OF_TARGET, slow node sets
src/mdwatch/waiting.py         wait
src/mdwatch/commands.py        events, show, cancel, status
src/mdwatch/scheduler.py       install, remove, daemon
src/mdwatch/migrate.py         migrate, migrate --back
tests/run.sh, tests/fakebin.sh contract suite, runs against bash 0.x and the Python CLI
tests/py/                      pytest for internals (config, journal, lease, index, slurm, migrate)
```

---

### Task 1: Make the contract suite implementation-agnostic (bash 0.14.2)

Rewrites the assertions in `tests/run.sh` that read or write internal files so the same suite can judge the Python port; the bash script gains only the hooks the new assertions need.

**Files:**
- Modify: `bin/mdwatch` (VERSION, `cmd_watch`, `heartbeat`, `cmd_wait`, `cmd_status`, usage header)
- Modify: `tests/run.sh`
- Modify: `README.md` (status `--json`, `MDWATCH_SELF`)

**Interfaces:**
- Produces: `MDWATCH_NOW` (epoch seconds, test clock for the watch pass and heartbeats); `MDWATCH_SELF` (path a `wait` hands over to; a new version is detected by running `"$MDWATCH_SELF" version`); `mdwatch status --json` printing one object with keys `version, user, clusters, home, hooks_active, scheduler, hosts` (list of `{host, age_min}`), `warnings` (last 5 lines), `known_jobs` (count). The Python port must honour all three.

- [ ] **Step 1: Rewrite the assertions**

In `tests/run.sh`:
- `setup` also exports `MDWATCH_HOME="$T/state" MDWATCH_LEASE_SETTLE=0` and unsets `MDWATCH_NOW MDWATCH_SELF`. Add `tick() { MDWATCH_NOW=$(( ${MDWATCH_NOW:-$(date +%s)} + ${1:-1500} )); export MDWATCH_NOW; }` and `jstatus() { "$MDWATCH" status --json | python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }`.
- Rate, target and probe tests: every `backdate FILE` becomes `tick`; the `echo ... > jobs/600.slow` line becomes `tick 14400`; delete `backdate()` and the "no sample during warm-up" check (602 shares the slow log, so "SLOW when the rate drops, not for a healthy job" already proves it was never sampled).
- "a failed sacct keeps the catch-up window": run `tick; watch` with a working sacct, then `tick 60; watch` with the failing sacct, then restore the fake and `tick 60; watch`; assert the `-S` value of the last `-S` line in `sacct.log` equals that of the first.
- Hosts: config `MDWATCH_NTFY_TOPIC=t`; `t0=$(date +%s)`; `MDWATCH_NOW=$((t0-1200)) MDWATCH_HOSTNAME=login2 watch`, then login1 at `t0` and `t0+60`. Check "stale host reported once": `"$(\"$MDWATCH\" status | grep -c 'host login2: no watch pass') $(grep -c 'Title: mdwatch: HOST_DOWN' "$FAKE_DIR/curl.log")"` equals `"1 1"`. Then login2 at `t0+120`, login1 at `t0+180`; check "host back is reported": `grep -c 'running again on login2' curl.log` equals `1`.
- "unknown probe is reported once": count in `"$MDWATCH" status` output instead of `warnings.log`.
- "known_jobs is pruned": with `MDWATCH_KEEP_HOURS=0`, sacct holds `1000|COMPLETED|...`, run `watch; tick 1; watch`; assert `jstatus '["known_jobs"]'` equals `0`.
- Delete the "old state format migrates silently" block (its behaviour moves to `migrate`, Task 15).
- "show reads the configured state dir" becomes "show and wait honour config.env clusters": config `MDWATCH_CLUSTERS=lr` only; job 960 RUNNING in squeue, `watch`, then squeue empty and sacct `960|FAILED|...`, `watch`; assert `"$MDWATCH" show 960 | grep -c '"state": "FAILED"'` equals `1`; keep the `-M lr` assertion.
- "wait re-execs the upgraded version": write `$T/next` (`[[ $1 == version ]] && { echo "mdwatch 9.9.9"; exit 0; }; : > "$FAKE_DIR/started.9.9.9"; exec env -u MDWATCH_SELF "$MDWATCH" "$@"`), run `MDWATCH_SELF="$T/next" MDWATCH_WAIT_INTERVAL=1 "$MDWATCH" wait 996 --timeout 60` in the background, complete 996 in sacct; assert `"1 996 FINISHED rc=0"` as today.

- [ ] **Step 2: Run the suite to see the new checks fail**

Run: `tests/run.sh`
Expected: FAIL on the rate, target, probe, hosts, catch-up, prune and re-exec checks (bash ignores `MDWATCH_NOW`, `MDWATCH_SELF`, `--json`).

- [ ] **Step 3: Add the hooks to `bin/mdwatch`**

`NOW=${MDWATCH_NOW:-$(date +%s)}` in `cmd_watch`; `heartbeat` does `touch -d "@$NOW"`; `cmd_wait` sets `self=${MDWATCH_SELF:-$(readlink -f "$0")}` and re-execs when `"$self" version` prints `mdwatch X` with X different from `$VERSION`; `cmd_status --json` builds the object above (python3 3.6 is allowed). VERSION `0.14.2`; usage header and README mention `status --json` and `MDWATCH_SELF`.

- [ ] **Step 4: Run the checks**

Run: `tests/run.sh && shellcheck -S warning bin/mdwatch examples/*.sh tests/*.sh probes/*`
Expected: `N passed, 0 failed`, shellcheck silent.

- [ ] **Step 5: Commit, PR, merge and deploy**

```bash
git add bin/mdwatch tests/run.sh README.md
git commit -m "Make the test suite independent of internal state files"
```
Push a branch, open a PR, wait for CI (`gh pr checks --watch` inside an until-loop that waits for checks to exist), merge, fast-forward `/global/home/groups/nano/share/mdwatch`.

---

### Task 2: Bash 0.15.0 forwards a migrated user to 1.0; freeze 0.x on branch `v0`

**Files:**
- Modify: `bin/mdwatch` (dispatch at the bottom, VERSION, usage header)
- Modify: `tests/run.sh`, `README.md`, `AGENTS.md`

**Interfaces:**
- Produces: the marker `$MDWATCH_STATE_DIR/migrated` (`~/.local/state/mdwatch/migrated` by default); line 1 is the absolute path of the 1.0 `mdwatch`. Task 15 writes and removes it.

- [ ] **Step 1: Write the failing test** (bash-only block, guarded by `if "$MDWATCH" version | grep -q '^mdwatch 0\.'; then ... fi`)

```bash
setup
mkdir -p "$MDWATCH_STATE_DIR"
printf '#!/usr/bin/env bash\necho "new $*"\n' > "$T/new"; chmod +x "$T/new"
echo "$T/new" > "$MDWATCH_STATE_DIR/migrated"
check "a migrated user is forwarded to the new install" \
    "$("$MDWATCH" wait 5 --since 1) | $("$MDWATCH" watch) | $("$MDWATCH" version)" "new wait 5 --since 1 | new watch | mdwatch 0.15.0"
rm "$T/new"
check "a missing new install falls back to 0.x" "$("$MDWATCH" watch 2>&1 | grep -c 'migrated install not found')" "1"
```

- [ ] **Step 2: Run it to see it fail**

Run: `tests/run.sh | grep -A2 'forwarded\|falls back'`
Expected: two FAIL lines.

- [ ] **Step 3: Implement the forward**

Before the `case` dispatch: when `$MDWATCH_STATE_DIR/migrated` (environment value or default; config.env is not read for this) is non-empty and the command is not `version`, `remove`, `help` or empty, `exec` line 1 with all arguments if it is executable, else print `mdwatch: migrated install not found: PATH; running 0.x` to stderr and continue. VERSION `0.15.0`. AGENTS.md: the 0.x deployment follows branch `v0`; `main` becomes 1.0.

- [ ] **Step 4: Run the checks**

Run: `tests/run.sh && shellcheck -S warning bin/mdwatch examples/*.sh tests/*.sh probes/*`
Expected: `N passed, 0 failed`.

- [ ] **Step 5: Commit, release, branch, deploy**

```bash
git add bin/mdwatch tests/run.sh README.md AGENTS.md
git commit -m "Forward every command to the 1.0 install once a user has migrated"
```
PR, CI, merge; `git tag v0.15.0 && git push origin v0.15.0`; `git branch v0 v0.15.0 && git push origin v0`; in `/global/home/groups/nano/share/mdwatch`: `git fetch && git checkout v0 && git merge --ff-only origin/v0`; confirm `mdwatch version` prints `mdwatch 0.15.0`.

---

### Task 3: Python package skeleton, shim and CI

**Files:**
- Create: `pyproject.toml`, `src/mdwatch/__init__.py`, `src/mdwatch/__main__.py`, `src/mdwatch/cli.py`, `bin/mdwatch-py`, `tests/py/test_cli.py`
- Modify: `.gitignore` (`.venv/`, `__pycache__/`, `.pytest_cache/`, `.ruff_cache/`), `.github/workflows/ci.yml`

**Interfaces:**
- Produces: `mdwatch.__version__ = "1.0.0.dev0"`; `cli.main(argv: list[str] | None = None) -> int`, subcommands registered as `def cmd_NAME(cfg: Config, args: argparse.Namespace) -> int` (Config comes in Task 4; until then commands receive `None`); `bin/mdwatch-py` exports `MDWATCH_SELF="${MDWATCH_SELF:-$(readlink -f "$0")}"`, picks the first of `$MDWATCH_PYTHON`, `$root/.venv/bin/python`, `python3.12`, `python3.13`, `python3`, and runs `PYTHONPATH="$root/src" exec "$py" -s -m mdwatch "$@"`.

- [ ] **Step 1: Dev environment**

Run: `/usr/bin/python3.12 -m venv .venv && .venv/bin/pip install -q -e '.[dev]'` (after writing `pyproject.toml`: `requires-python = ">=3.12"`, no runtime dependencies, `[project.optional-dependencies] dev = ["pytest>=8", "ruff"]`, `[project.scripts] mdwatch = "mdwatch.cli:main"`, version from `mdwatch.__version__`, `[tool.pytest.ini_options] testpaths = ["tests/py"]`, `[tool.ruff] target-version = "py312"`).

- [ ] **Step 2: Write the failing tests** in `tests/py/test_cli.py`

```python
def test_version(run):          # run: fixture calling bin/mdwatch-py with a temp MDWATCH_HOME, returns CompletedProcess
    assert run("version").stdout == "mdwatch 1.0.0.dev0\n"

def test_old_python_is_refused(tmp_path):
    r = subprocess.run([sys.executable, "-c", "import mdwatch.__main__ as m; m.check_python((3, 11))"], ...)
    assert "needs Python 3.12" in r.stderr and r.returncode == 2

def test_subcommand_help_prints_usage(run):
    assert run("events", "--help").stdout.startswith("mdwatch - SLURM job event watcher")
```

- [ ] **Step 3: Run them to see them fail**

Run: `.venv/bin/pytest -q`
Expected: errors, `mdwatch` not importable.

- [ ] **Step 4: Implement** `__init__.py`, `__main__.py` (`check_python(v: tuple[int, int]) -> None` exits 2 with `mdwatch needs Python 3.12 or newer (found X.Y)`), `cli.py` (usage text = the bash usage header, `version`, `help`, unknown command exits 1), the shim. CI: add a `python` job (`actions/setup-python@v5` 3.12, `pip install -e '.[dev]'`, `ruff check src tests/py`, `pytest -q`); add `bin/mdwatch-py` to the shellcheck list.

- [ ] **Step 5: Run the checks**

Run: `.venv/bin/pytest -q && .venv/bin/ruff check src tests/py && shellcheck -S warning bin/mdwatch-py`
Expected: `3 passed`, ruff `All checks passed!`.

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml .gitignore .github/workflows/ci.yml bin/mdwatch-py src/mdwatch/__init__.py src/mdwatch/__main__.py src/mdwatch/cli.py tests/py/test_cli.py
git commit -m "Add the Python package skeleton for mdwatch 1.0"
```

Work for Tasks 3-16 happens on branch `v1` with one PR per task into `main`; nothing is deployed until Task 16.

---

### Task 4: Configuration

**Files:**
- Create: `src/mdwatch/config.py`, `tests/py/test_config.py`
- Modify: `src/mdwatch/cli.py` (load the config once, pass it to commands; `ConfigError` prints `mdwatch: FILE: MESSAGE` and exits 2)

**Interfaces:**
- Produces:
  - `SETTINGS: dict[str, tuple[type, object]]` with every bash setting and its default: `user` (login name), `clusters ""`, `ntfy_topic ""`, `ntfy_url "https://ntfy.sh"`, `ntfy_states` (bash default list), `pend_warn ""`, `host_stale 15`, `hostname` (short hostname), `probes_dir`, `probe_timeout 20`, `hook_timeout 30`, `walltime_warn 90`, `stall_minutes 0`, `stall_depth 4`, `rate_drop 25`, `rate_severe 30`, `slow_repeat 3`, `slow_memory 14`, `rate_warmup 10`, `rate_window 20`, `keep_hours 48`, `event_days 60`, `slow_check ""`, `wait_interval 20`, `interval 60`, plus new `lease_settle 2` (seconds) and `index ""` (empty means `/tmp/mdwatch-$UID/index.sqlite`).
  - `@dataclass(frozen=True) class Config`: `home: Path`, `hooks_dir: Path` (`MDWATCH_HOOKS_DIR` or `home/hooks.d`), `probe_dirs: list[Path]` (`probes_dir` if set, `home/probes`, `~/.config/mdwatch/probes.d`, then `<repo>/probes`), `index_path: Path`, `values: dict[str, object]`, `sources: dict[str, str]` (`env`, `config.env`, `config.toml` or `default`), `def get(self, key: str) -> object`.
  - `load_config(environ: Mapping[str, str] = os.environ) -> Config`; `class ConfigError(Exception)`.
- Precedence: environment > legacy `config.env` > `home/config.toml` > default. `config.env` (`MDWATCH_CONFIG`, default `~/.config/mdwatch/config.env`) is read when `MDWATCH_CONFIG` is set or `config.toml` does not exist; it is parsed as `KEY=VALUE` lines (optional `export`, single or double quotes, `#` comments), never executed; keys without the `MDWATCH_` prefix are ignored. `config.toml` settings are top-level keys with the lower-case names; tables are left for later phases.

- [ ] **Step 1: Write the failing tests**

```python
def test_defaults(home): assert load_config({"MDWATCH_HOME": str(home)}).get("rate_drop") == 25
def test_precedence(home, tmp_path):  # toml rate_drop=30, config.env MDWATCH_RATE_DROP=40, env 50
    assert [load_config(e).get("rate_drop") for e in (toml_only, with_env_file, with_env)] == [30, 40, 50]
def test_config_env_quotes_and_comments(...):  # MDWATCH_SLOW_CHECK="/x/lrc-job-nodes -s"  # trailing comment
    assert cfg.get("slow_check") == "/x/lrc-job-nodes -s"
def test_sources_reported(...): assert cfg.sources["rate_drop"] == "config.toml"
def test_bad_toml_names_file_and_line(home):  # "rate_drop = " in config.toml
    with pytest.raises(ConfigError, match=r"config.toml.*line 1"): load_config(...)
def test_bad_type(home):  # rate_drop = "fast"
    with pytest.raises(ConfigError, match="rate_drop"): load_config(...)
```

- [ ] **Step 2: Run them to see them fail**: `.venv/bin/pytest tests/py/test_config.py -q`, expected ImportError.
- [ ] **Step 3: Implement `config.py`** as specified above.
- [ ] **Step 4: Run them to see them pass**: expected `6 passed`.
- [ ] **Step 5: Commit**: `git add src/mdwatch/config.py src/mdwatch/cli.py tests/py/test_config.py && git commit -m "Load settings from config.toml, legacy config.env and the environment"`

---

### Task 5: Atomic writes, clock and journal

**Files:**
- Create: `src/mdwatch/fsutil.py`, `src/mdwatch/journal.py`, `tests/py/test_journal.py`

**Interfaces:**
- Produces:
  - `fsutil.atomic_write(path: Path, data: str, mode: int = 0o644) -> None`: temp file `.NAME.HOST.PID.tmp` in the same directory, `fsync`, `os.replace`.
  - `fsutil.now() -> int`: `int(MDWATCH_NOW)` if set, else `int(time.time())`; `fsutil.iso(epoch: int) -> str` (`%Y-%m-%dT%H:%M:%SZ`, UTC).
  - `class Journal(home: Path, host: str)`: file `home/journal/YYYY-MM/HOST-PID-START.ndjson` created on first append; `append(kind: str, body: dict, id: str | None = None, epoch: int | None = None) -> dict` writes one line `{"id", "ts", "kind", "host", "collector_epoch", **body}` with a single `os.write` on an `O_APPEND` descriptor, then `fsync`; `id` defaults to `uuid4().hex`.
  - `journal_files(home: Path) -> list[Path]` sorted; `read_from(path: Path, offset: int) -> tuple[list[dict], int]` returns complete lines only and the offset after the last newline; an undecodable complete line is skipped and logged to stderr once.
  - `job_event_id(cluster: str, jobid: str, state: str, n: int) -> str` = `f"{cluster}:{jobid}:{state}:{n}"`.

- [ ] **Step 1: Write the failing tests**

```python
def test_two_writers_two_files(home): ...  # Journal(home,"a"), Journal(home,"b") -> 2 files, 1 record each
def test_partial_line_waits(home):
    p = write(home, '{"id": "1", "kind": "x"}\n{"id": "2", "ki')
    recs, off = read_from(p, 0); assert [r["id"] for r in recs] == ["1"]
    append_raw(p, 'nd": "x"}\n'); recs, _ = read_from(p, off); assert [r["id"] for r in recs] == ["2"]
def test_bad_line_skipped(home): ...      # "not json\n" then a good line -> only the good record
def test_event_id(): assert job_event_id("lr", "12", "SLOW", 2) == "lr:12:SLOW:2"
def test_now_override(monkeypatch): monkeypatch.setenv("MDWATCH_NOW", "100"); assert now() == 100
```

- [ ] **Step 2: Run them to see them fail**: `.venv/bin/pytest tests/py/test_journal.py -q`.
- [ ] **Step 3: Implement** `fsutil.py` and `journal.py`.
- [ ] **Step 4: Run them to see them pass**: expected `5 passed`.
- [ ] **Step 5: Commit**: `git add src/mdwatch/fsutil.py src/mdwatch/journal.py tests/py/test_journal.py && git commit -m "Add the append-only journal"`

---

### Task 6: Collector lease

**Files:**
- Create: `src/mdwatch/lease.py`, `tests/py/test_lease.py`

**Interfaces:**
- Produces: `@dataclass class Lease: host: str; pid: int; epoch: int; expires: int`; `read_lease(home: Path) -> Lease | None` (unreadable means None); `acquire(home: Path, host: str, now: int, ttl: int, settle: float) -> Lease | None`.
- Rules: no lease, unreadable, or expired (`now >= expires`): write `epoch + 1` (1 when none), sleep `settle`, re-read, return it only if `host` matches. Held by `host`: renew `expires = now + ttl`, same epoch. Held by another host and valid: None. The collector calls it with `ttl = 3 * interval`.

- [ ] **Step 1: Write the failing tests**

```python
def test_first_acquire(home): assert acquire(home, "a", 100, 180, 0).epoch == 1
def test_other_host_refused(home): acquire(home, "a", 100, 180, 0); assert acquire(home, "b", 200, 180, 0) is None
def test_takeover_after_expiry(home): acquire(home, "a", 100, 180, 0); assert acquire(home, "b", 280, 180, 0).epoch == 2
def test_renew_keeps_epoch(home): acquire(home, "a", 100, 180, 0); l = acquire(home, "a", 150, 180, 0); assert (l.epoch, l.expires) == (1, 330)
def test_lost_race_returns_none(home, monkeypatch): ...  # a rival writes its lease during settle -> None
```

- [ ] **Step 2: Run them to see them fail.**: `.venv/bin/pytest tests/py/test_lease.py -q`
- [ ] **Step 3: Implement `lease.py`** with `fsutil.atomic_write`.
- [ ] **Step 4: Run them to see them pass**: expected `5 passed`.
- [ ] **Step 5: Commit**: `git add src/mdwatch/lease.py tests/py/test_lease.py && git commit -m "Elect one collector through a lease file"`

---

### Task 7: Per-node index

**Files:**
- Create: `src/mdwatch/index.py`, `tests/py/test_index.py`

**Interfaces:**
- Consumes: `journal_files`, `read_from` (Task 5); `Config.index_path` (Task 4).
- Produces:
  - `SCHEMA_VERSION = 1`. Tables: `meta(key PRIMARY KEY, value)`, `files(path PRIMARY KEY, offset)`, `records(id PRIMARY KEY, ts, kind, jobid, state, body)`, index on `(kind, jobid, ts)`.
  - `class Index`: `refresh(home: Path) -> int` (new records ingested; `INSERT OR IGNORE` drops duplicate ids), `rebuild(home: Path) -> None`, `events(limit: int | None = None, jobid: str | None = None) -> list[dict]` (kind `job_event`, oldest first, body without journal keys), `latest_event(jobid: str) -> dict | None`, `latest_states() -> dict[str, str]`, `cancel_reason(jobid: str) -> str`.
  - `open_index(cfg: Config) -> Index`: directory created mode 700 and must be owned by the user; WAL; rebuild when the schema version differs or `sqlite3.DatabaseError` is raised; when the directory or file cannot be used, an in-memory database built from the journal (warning on stderr). Then `refresh(cfg.home)`.

- [ ] **Step 1: Write the failing tests**

```python
def test_incremental_equals_rebuild(home): ...   # append, refresh, append, refresh == fresh rebuild (same rows)
def test_duplicate_ids_dropped(home): ...        # two journals with the same job_event id -> 1 row
def test_partial_line_picked_up_later(home): ... # Review Focus 1
def test_corrupt_file_rebuilt(home, cfg): ...    # write garbage to index_path -> open_index works, rows present
def test_schema_change_rebuilds(home, cfg): ...  # meta schema=0 -> rebuilt
def test_unusable_dir_falls_back_to_memory(home, cfg_with_index_in_unwritable_dir): ...  # Review Focus 2
def test_foreign_owner_dir_refused(home, cfg, monkeypatch): ...  # os.stat st_uid mocked -> memory fallback
```

- [ ] **Step 2: Run them to see them fail.**: `.venv/bin/pytest tests/py/test_index.py -q`
- [ ] **Step 3: Implement `index.py`.**
- [ ] **Step 4: Run them to see them pass**: expected `7 passed`.
- [ ] **Step 5: Commit**: `git add src/mdwatch/index.py tests/py/test_index.py && git commit -m "Index the journal in a disposable per-node SQLite database"`

---

### Task 8: SLURM and tag helpers

**Files:**
- Create: `src/mdwatch/slurm.py`, `src/mdwatch/tags.py`, `tests/py/test_slurm.py`

**Interfaces:**
- Produces:
  - `TERMINAL_EVENTS` (bash list, `OUT_OF_TIME` included); `to_seconds(s: str) -> int`; `canonical_state(s: str) -> str`; `is_running_state(s: str) -> bool`; `duration_seconds(v: str) -> int | None`; `pend_warn_seconds(v: str, limit: str) -> int | None`.
  - `@dataclass QueueRow(jobid, state, name, node, elapsed, limit, workdir, reason, submitted, comment)`; `@dataclass SacctRow(jobid, state, name, elapsed, node, exitcode, workdir, stdout, stderr, limit, totalcpu, ncpus, reqmem, comment)`.
  - `squeue_rows(cfg) -> list[QueueRow]`, `squeue_dirs(cfg) -> list[tuple[str, str]]`, `own_jobs_ahead(cfg, jobid: str) -> list[str]`, `sacct_finished(cfg, ids: list[str]) -> list[SacctRow]`, `sacct_max_rss(cfg, ids) -> dict[str, int]`, `sacct_recent(cfg, since: str) -> list[tuple[str, str]] | None` (None when sacct fails), `sacct_state(cfg, jobid) -> str`, `sacct_paths(cfg, jobid) -> tuple[str, str, str]`, `scontrol_paths(jobid) -> tuple[str, str]`, `expand_nodes(nodelist: str) -> list[str]` (sorted, unique; falls back to splitting on commas), `scancel(cfg, ids) -> bool`. Each runs the same command line as the bash function of the same purpose; a missing binary or non-zero exit returns the empty result.
  - `tags.parse_tags(comment: str) -> list[str]`, `tag_value(tags, key) -> str`, `tag_set(tags, key) -> bool`, `tags_str(tags) -> str` (space-joined).

- [ ] **Step 1: Write the failing tests**

```python
@pytest.mark.parametrize("s,n", [("1-02:03:04", 93784), ("03:04", 184), ("5", 300), ("12:00.500", 720), ("UNLIMITED", 0)])
def test_to_seconds(s, n): assert to_seconds(s) == n
def test_tags(): assert parse_tags("x mdwatch:stall=30,notify=high y") == ["stall=30", "notify=high"]
def test_pend_warn_clamp(): assert pend_warn_seconds("25%:1h:12h", "3-00:00:00") == 12 * 3600
```

- [ ] **Step 2: Run them to see them fail.**: `.venv/bin/pytest tests/py/test_slurm.py -q`
- [ ] **Step 3: Implement `slurm.py` and `tags.py`.**
- [ ] **Step 4: Run them to see them pass**: expected `7 passed`.
- [ ] **Step 5: Commit**: `git add src/mdwatch/slurm.py src/mdwatch/tags.py tests/py/test_slurm.py && git commit -m "Wrap the SLURM clients and job comment tags"`

---

### Task 9: Event emission, hooks and notifications

**Files:**
- Create: `src/mdwatch/emit.py`, `tests/py/test_emit.py`

**Interfaces:**
- Consumes: `Journal`, `job_event_id`, `fsutil` (Task 5), `Config` (Task 4).
- Produces: `class Emitter(cfg: Config, journal: Journal, epoch: int)`:
  - `emit(jobid: str, name: str, state: str, n: int, fields: dict[str, str]) -> Path`: writes `home/events/<iso without colons>_<jobid>_<state>.json` in today's format (2-space indent as bash prints it), appends journal kind `job_event` with id `job_event_id(cluster or "local", jobid, state, n)` and the same fields, starts matching hooks detached (`subprocess.Popen(["timeout", str(hook_timeout), hook], stdin=file, start_new_session=True, stdout/stderr DEVNULL)` with the hook env from Global Constraints), prints `event: PATH`.
  - `notify(jobid, name, state, detail: str, tags: list[str]) -> None`, `notify_host(state: str, text: str) -> None`, `flush() -> None`: the bash `queue_notify`/`queue_host_notify`/`flush_notify` rules, one `curl -s -m 10 -H "Title: ..." -H "Priority: N" --data-binary BODY URL/TOPIC` per pass.

- [ ] **Step 1: Write the failing test**

```python
def test_event_file_matches_bash_format(cfg, journal):
    p = Emitter(cfg, journal, 1).emit("7", 'a "b"', "STARTED", 1, {"node": "n1", "empty": ""})
    assert json.loads(p.read_text()) == {"timestamp": ANY, "cluster": "local", "user": "tester", "jobid": "7",
                                         "name": 'a "b"', "state": "STARTED", "node": "n1"}
    assert list(json.loads(p.read_text()))[:6] == ["timestamp", "cluster", "user", "jobid", "name", "state"]
```

- [ ] **Step 2: Run it to see it fail.**: `.venv/bin/pytest tests/py/test_emit.py -q`
- [ ] **Step 3: Implement `emit.py`.** Hook filtering and ntfy batching are judged by `tests/run.sh` in Task 10.
- [ ] **Step 4: Run it to see it pass.**
- [ ] **Step 5: Commit**: `git add src/mdwatch/emit.py tests/py/test_emit.py && git commit -m "Emit events to files, the journal, hooks and ntfy"`

---

### Task 10: Collector pass: lease, heartbeats, transitions, terminal events

**Files:**
- Create: `src/mdwatch/collector.py`, `src/mdwatch/checks.py` (context and stubs), `tests/py/test_collector.py`
- Modify: `src/mdwatch/cli.py` (`watch`)

**Interfaces:**
- Consumes: Tasks 4-9.
- Produces:
  - `@dataclass JobState`: `state: str`, `flags: set[str]`, `time: int`, `tags: list[str]`, `pend_since: int | None`, `rate: tuple[str, int, int] | None` (log, epoch, step), `slow_at: int | None`, `counts: dict[str, int]`.
  - `@dataclass CollectorState`: `jobs: dict[str, JobState]`, `last_poll: str | None`, `slow_nodesets: list[tuple[int, str, list[str]]]`, `alerted_hosts: set[str]`.
  - `load_state(home: Path, index: Index) -> CollectorState`: reads `home/collector/state.json`; when missing or unreadable, seeds `jobs` from `index.latest_states()` (no flags), keeps the bad file as `state.json.bad-EPOCH`, warns.
  - `save_state(home: Path, st: CollectorState) -> None` (atomic).
  - `run_pass(cfg: Config) -> int`: local lock `flock` on `index_path.parent / "watch.lock"` (non-blocking, prints `another watch is running`, exit 0); heartbeat `home/hosts/HOSTNAME` containing `now()`; `acquire` lease (exit 0 with `lease held by HOST` if refused); host check (bash `check_hosts` on heartbeat contents, alert state in `alerted_hosts`, warnings to `home/logs/warnings.log` once per text); then the bash `cmd_watch` body: SUBMITTED, REQUEUED (clears flags, pend_since, rate, slow_at), STARTED with `slow_nodes_of`, finished and between-poll jobs via `sacct_recent` (keeps `last_poll` when sacct fails), terminal events with efficiency, max RSS, probe `final` keys and `cancel_reason` from `home/intent/JOBID`; prune jobs older than `keep_hours` with their intent files; delete event files older than `event_days`; flush notifications; save state. The `n` passed to `emit` is `counts[state] + 1`, stored back.
  - `checks.py`: `@dataclass Ctx(cfg: Config, st: CollectorState, emit: Emitter, now: int)`; stubs `check_pending(ctx: Ctx, row: QueueRow, js: JobState, prev: str | None) -> None` and `check_running(ctx: Ctx, row: QueueRow, js: JobState) -> None`, filled in by Tasks 11-12.

- [ ] **Step 1: Write the failing tests**

```python
def test_two_collectors_one_event_each(home, fake_slurm):   # Review Focus 3
    run_pass(cfg(host="a")); copy state; run_pass(cfg(host="b", MDWATCH_NOW=+300))  # b takes over with a's state copy
    assert len(open_index(cfg).events()) == len(set(event ids))
def test_lost_state_does_not_reannounce(home, fake_slurm):  # Review Focus 4
    run_pass(cfg); (home / "collector/state.json").write_text("{"); run_pass(cfg)
    assert [e["state"] for e in open_index(cfg).events()] == ["STARTED"]
```

`fake_slurm` puts `tests/fakebin.sh`'s clients on PATH (source it through `bash -c 'source tests/fakebin.sh; make_fakebin DIR'`).

- [ ] **Step 2: Run the tests to see them fail**

Run: `.venv/bin/pytest tests/py/test_collector.py -q; tests/run.sh bin/mdwatch-py | grep -c ^ok`

- [ ] **Step 3: Implement `collector.py`** and wire `watch`.

- [ ] **Step 4: Run the checks**

Run: `.venv/bin/pytest -q && tests/run.sh bin/mdwatch-py | grep -E '^(ok|FAIL)'`
Expected: pytest passes; ok for "pending emits SUBMITTED", "running emits STARTED once", "no duplicate events", "completion emits FINISHED", "cpu efficiency", "terminal event not repeated", "array tasks finish individually", "short-lived job caught from accounting", "mdwatch:off is ignored", "running back to pending is REQUEUED", "slow hook does not block the poll", "hook state filter", "one push for a burst, notify=off respected", "a failed sacct keeps the catch-up window", "stale host reported once", "host back is reported", "known_jobs is pruned" (needs `status --json` from Task 14: may stay FAIL until then), "CANCELLED event carries the reason".

- [ ] **Step 5: Commit**: `git add src/mdwatch/collector.py src/mdwatch/cli.py tests/py/test_collector.py && git commit -m "Port the watch pass behind the collector lease"`

---

### Task 11: Pending checks

**Files:**
- Modify: `src/mdwatch/checks.py`

**Interfaces:**
- Consumes: `CollectorState`, `JobState`, `Emitter`, `slurm.pend_warn_seconds`, `slurm.own_jobs_ahead`.
- Produces: `check_pending(ctx: Ctx, row: QueueRow, js: JobState, prev: str | None) -> None`: the bash `check_pending` (DEPENDENCY_NEVER_SATISFIED once per spell; PENDING_TOO_LONG once per spell after `pend_warn`, clock paused on `Dependency`/`BeginTime`, started at submit time for a job first seen pending, `ahead_own` and the `scontrol update ... Nice=100` hint on Priority; invalid `pend_warn` warned once).

- [ ] **Step 1: Run the pending checks to see them fail**

Run: `tests/run.sh bin/mdwatch-py | grep -iE 'pend|ahead|dependency'`
Expected: FAIL for "PENDING_TOO_LONG once, not while on a dependency", "pending event carries the reason", "pending clock starts when the dependency clears", "pending event names own jobs ahead in the partition", "pend_warn forms, default, off and never-satisfied dependency", "invalid pend_warn is reported once in status".

- [ ] **Step 2: Implement `check_pending`.**

- [ ] **Step 3: Run them to see them pass** (the `status` one may wait for Task 14).

- [ ] **Step 4: Commit**: `git add src/mdwatch/checks.py src/mdwatch/collector.py && git commit -m "Port the pending-time checks"`

---

### Task 12: Running checks: walltime, stall, rate, target, slow node sets

**Files:**
- Modify: `src/mdwatch/checks.py`
- Create: `src/mdwatch/rate.py`

**Interfaces:**
- Produces: `checks.check_running(ctx, row, js) -> None` (NEAR_TIMEOUT once at `walltime_warn`, STALLED once and cleared by activity, using `find -mmin`-equivalent `os.scandir` walk to `stall_depth`, then `rate.check_rate`); `rate.probe_path(cfg, name) -> Path | None`; `rate.run_probe(cfg, name, mode, dirs: list[str], env: dict[str, str]) -> list[tuple[str, str]]` (`MDWATCH_SCAN_DEPTH`, `probe_timeout`, only `^[a-z][a-z0-9_]*=` lines, first 50, unknown probe warned once); `rate.check_rate(ctx, row, js) -> None` (bash `check_rate`: warm-up, window, SLOW with `severe`, `repeat` every `slow_repeat` hours, `suspect_nodes` from `slow_check` with a 120 s timeout and the "node check found no suspect" note, `notify=urgent` when severe, SHORT_OF_TARGET after two short projections); `rate.remember_slow_nodes(st, jobid, nodelist, now, days) -> None`; `rate.slow_nodes_before(st, jobid, nodelist, now, days) -> str` (the bash containment rule).
- The probe `final` call for terminal events (Task 10) moves to `rate.run_probe`.

- [ ] **Step 1: Run the running-job checks to see them fail**

Run: `tests/run.sh bin/mdwatch-py | grep -iE 'timeout|walltime|stall|slow|rate|target|probe|imbalance|lammps|thermo|pipe'`

- [ ] **Step 2: Implement `rate.py` and `check_running`.**

- [ ] **Step 3: Run the checks**

Run: `tests/run.sh bin/mdwatch-py | grep -E '^(ok|FAIL)'`
Expected: every check ok except those waiting for `wait`, `cancel`, `show`, `status` (Tasks 13-14).

- [ ] **Step 4: Commit**: `git add src/mdwatch/checks.py src/mdwatch/rate.py src/mdwatch/collector.py && git commit -m "Port the walltime, stall, rate and target checks"`

---

### Task 13: cancel and wait

**Files:**
- Create: `src/mdwatch/waiting.py`
- Modify: `src/mdwatch/commands.py` (create with `cmd_cancel`), `src/mdwatch/cli.py`

**Interfaces:**
- Produces:
  - `cmd_cancel(cfg, args) -> int`: bash `cmd_cancel` (ids `^[0-9]+(_[0-9]+)?$`, `-m WHY` required, exit 2 on misuse); writes `home/intent/JOBID` as `EPOCH|WHY` (atomic), appends journal kind `cancel` `{jobid, why, ok}`, removes the intents when `scancel` fails and exits 1.
  - `cmd_wait(cfg, args) -> int`: bash `cmd_wait` semantics on the files in `home/events` (mtime newer than `--since` for `--on`) and `sacct_state`; CANCELLED with an intent file is CANCELLED_EXPECTED; sleeps `wait_interval`; after each sleep runs `[MDWATCH_SELF, "version"]` and, when it prints a different `mdwatch X`, `os.execv`s it with the unreported ids and the same options plus `--since T0 --rc RC` and the remaining timeout. It reads no index, so it also runs on compute nodes.

- [ ] **Step 1: Run the checks to see them fail**

Run: `tests/run.sh bin/mdwatch-py | grep -iE 'wait|cancel'`
Expected: FAIL for "wait reports failure", "wait --fail-fast returns on the first failure", "wait --dir picks the jobs under the folder", "wait --on returns on a new warning event only", "cancel calls scancel", "an expected cancel is not a failure", "wait re-execs the upgraded version", "wait keeps waiting through sacct errors".

- [ ] **Step 2: Implement** `cmd_cancel` and `waiting.py`.

- [ ] **Step 3: Run them to see them pass.**

- [ ] **Step 4: Commit**: `git add src/mdwatch/waiting.py src/mdwatch/commands.py src/mdwatch/cli.py && git commit -m "Port cancel and wait"`

---

### Task 14: events, show and status

**Files:**
- Modify: `src/mdwatch/commands.py`, `src/mdwatch/cli.py`
- Create: `tests/py/test_commands.py`

**Interfaces:**
- Consumes: `open_index` (Task 7), `read_lease` (Task 6), `Config.sources`.
- Produces:
  - `cmd_events(cfg, args) -> int`: `events [N] [--json]`, default 10, from the index; text lines `f"{timestamp}  {state:<13} job {jobid:<12} {name:<24} {extra}"` as bash prints them; `--json` a list of event objects.
  - `cmd_show(cfg, args) -> int`: `show JOBID [LINES] [--json]`: latest event from the index printed with `json.dumps(indent=2)` (or `no mdwatch event for job J`), `workdir:` from `sacct_paths`, tails of stdout and stderr; `--json` `{event, workdir, stdout: {path, tail}, stderr: {path, tail}}`.
  - `cmd_status(cfg, args) -> int`: the bash text lines plus `lease:` (holder, epoch, seconds to expiry), `index:` (path or `in memory`) and `settings:` (each non-default setting with its source); `--json` with the Task 1 keys plus `lease`, `index`, `settings` (every setting: `{value, source}`).

- [ ] **Step 1: Write the failing test**

```python
def test_status_json_lists_every_setting_with_source(run):
    s = json.loads(run("status", "--json").stdout)
    assert set(s["settings"]) == set(SETTINGS) and s["settings"]["rate_drop"] == {"value": 25, "source": "default"}
```

- [ ] **Step 2: Run the checks to see them fail**

Run: `.venv/bin/pytest tests/py/test_commands.py -q; tests/run.sh bin/mdwatch-py | grep FAIL`

- [ ] **Step 3: Implement the three commands.**

- [ ] **Step 4: Run the checks**

Run: `.venv/bin/pytest -q && tests/run.sh bin/mdwatch-py`
Expected: pytest passes; `N passed, 0 failed` (the suite is now fully green against the Python CLI).

- [ ] **Step 5: Commit**: `git add src/mdwatch/commands.py src/mdwatch/cli.py tests/py/test_commands.py && git commit -m "Port events, show and status with JSON output"`

---

### Task 15: install, remove, daemon and migrate

**Files:**
- Create: `src/mdwatch/scheduler.py`, `src/mdwatch/migrate.py`, `tests/py/test_migrate.py`
- Modify: `src/mdwatch/cli.py`

**Interfaces:**
- Produces:
  - `scheduler.install(cfg, bin_path: Path) -> str`, `scheduler.remove() -> None`, `scheduler.active() -> str`, `cmd_install`, `cmd_remove`, `cmd_daemon`: bash behaviour (cron line `* * * * * BIN watch # MDWATCH`, else systemd user units `mdwatch.service`/`mdwatch.timer` with `ExecStart=BIN watch`); `install` creates `~/.mdwatch` with `config.toml` (every setting commented out with its default), `hooks.d/00-log-to-file.sh`, `probes/`, and links `~/.local/bin/mdwatch`.
  - `migrate.migrate(cfg, legacy_state: Path, legacy_config: Path, bin_path: Path, force: bool = False) -> list[str]` (report lines). Under the legacy `watch.lock` (`fcntl.flock`, blocking up to 120 s): copy `events/*.json` with `shutil.copy2` (mtimes kept) and journal each as kind `job_event` with id `legacy:<file stem>`; build `collector/state.json` from `known_jobs` (both the current `jobid|state|flags|time|tags|pend` and the pre-0.3 `jobid STATE` lines), `jobs/*.rate`, `jobs/*.slow`, `slow_nodesets`, `last_poll`, with `counts` from the copied events; copy `intent/`, `warnings.log` to `logs/`, `~/.config/mdwatch/hooks.d` to `hooks.d`, `probes.d` to `probes`; write `config.toml` from the `MDWATCH_*` keys of `config.env` that are settings (`config.env` stays for hooks); write `migrated_from` (`{legacy_bin, legacy_state, legacy_config}`); write the marker `legacy_state/migrated` with `bin_path`; point the scheduler at `bin_path`. Refuses when `collector/state.json` exists unless `force`.
  - `migrate.migrate_back(cfg) -> list[str]`: removes the marker, points the scheduler at `legacy_bin`, says that events since migration stay in `~/.mdwatch`. Never deletes the legacy state.
  - `cmd_migrate(cfg, args)`: `migrate [--from DIR] [--force]`, `migrate --back`.

- [ ] **Step 1: Write the failing tests**

```python
def test_migrate_keeps_event_mtimes(legacy, home):        # Review Focus 5
    m = (legacy / "events/x_1_SLOW.json").stat().st_mtime; migrate(...)
    assert (home / "events/x_1_SLOW.json").stat().st_mtime == m
def test_migrate_reads_both_known_jobs_formats(legacy, home):  # replaces the deleted pre-0.3 bash check
    # known_jobs: "1100 RUNNING", "1101 FINISHED", "1102|PENDING|pend|100|stall=5|90"
    assert {j: s.state for j, s in load_state(home, idx).jobs.items()} == {"1100": "RUNNING", "1101": "FINISHED", "1102": "PENDING"}
def test_migrate_then_watch_is_silent(legacy, home, fake_slurm):  # 1100 still RUNNING in squeue -> no new event
def test_migrate_writes_marker_and_toml(legacy, home): ...  # marker line 1 == bin_path; config.toml slow_check kept
def test_migrate_refuses_twice_without_force(legacy, home): ...
def test_back_removes_marker_keeps_state(legacy, home): ...
```

Scheduler calls are made through `crontab`/`systemctl` on PATH; the tests put recording fakes there.

- [ ] **Step 2: Run them to see them fail.**: `.venv/bin/pytest tests/py/test_migrate.py -q`
- [ ] **Step 3: Implement `scheduler.py` and `migrate.py`.**
- [ ] **Step 4: Run all checks**: `.venv/bin/pytest -q && tests/run.sh bin/mdwatch-py`; expected all pass.
- [ ] **Step 5: Commit**: `git add src/mdwatch/scheduler.py src/mdwatch/migrate.py src/mdwatch/cli.py tests/py/test_migrate.py && git commit -m "Add install, remove, daemon and a reversible migrate"`

---

### Task 16: Switch `main` to 1.0, deploy beside 0.x, migrate this account

**Files:**
- Rename: `bin/mdwatch-py` to `bin/mdwatch` (the bash script leaves `main`; it lives on `v0`)
- Modify: `src/mdwatch/__init__.py` (`1.0.0`), `.github/workflows/ci.yml` (shellcheck list, `tests/run.sh` against the shim), `README.md` (layout, `MDWATCH_HOME`, collector and lease, `migrate`, index), `AGENTS.md` (Python 3.12 stdlib rule, check commands, journal and event-file contracts replace the `known_jobs` rule), `tests/run.sh` (drop the 0.x-only block)

- [ ] **Step 1: Switch and run every check**

Run: `.venv/bin/pytest -q && .venv/bin/ruff check src tests/py && tests/run.sh && shellcheck -S warning bin/mdwatch examples/*.sh tests/*.sh probes/*`
Expected: all pass.

- [ ] **Step 2: Commit, PR, CI, merge**

```bash
git add bin/mdwatch src/mdwatch/__init__.py .github/workflows/ci.yml README.md AGENTS.md tests/run.sh
git commit -m "Release mdwatch 1.0 on the Python collector"
```

- [ ] **Step 3: Deploy to a new path**

`git clone <repo> /global/home/groups/nano/share/mdwatch1` (later updates: fast-forward `main`); `/global/home/groups/nano/share/mdwatch1/bin/mdwatch version` prints `mdwatch 1.0.0` on a login node with `/usr/bin/python3.12`.

- [ ] **Step 4: Migrate this account and verify**

Run: `/global/home/groups/nano/share/mdwatch1/bin/mdwatch migrate`, then after two minutes `mdwatch status --json`.
Expected: `lease.host` is a login node with `expires` in the future; `mdwatch events 5` shows the latest events; a bash 0.x `mdwatch wait` started before the switch (lawrencium's campaign waits) keeps running and reports through 1.0; no SUBMITTED or STARTED burst for jobs already known (`mdwatch events 50` after the first pass).

- [ ] **Step 5: Report** the deployment path, the migrate output and the checks above to the user and to the campaign agent (lawrencium), with `mdwatch migrate --back` as the way out.
