#!/usr/bin/env bash
# Scenario tests for mdwatch against fake SLURM clients. Usage: tests/run.sh [path/to/mdwatch]
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
MDWATCH="$(readlink -f "${1:-$here/../bin/mdwatch}")"
source "$here/fakebin.sh"

pass=0 fail=0
setup() {
    T=$(mktemp -d)
    export FAKE_DIR="$T/fake" HOME="$T/home" MDWATCH_USER=tester
    export MDWATCH_HOME="$T/state" MDWATCH_LEASE_SETTLE=0 MDWATCH_INDEX="$T/index.sqlite"
    unset MDWATCH_NOW MDWATCH_SELF
    mkdir -p "$FAKE_DIR/out" "$MDWATCH_HOME/hooks.d" "$HOME"
    make_fakebin "$T/bin"
    export PATH="$T/bin:$ORIG_PATH"
    : > "$FAKE_DIR/squeue.txt"; : > "$FAKE_DIR/sacct.txt"
}
conf() {
    local f="$MDWATCH_HOME/config.toml"
    { grep -v "^$1 = " "$f" 2>/dev/null; printf '%s = "%s"\n' "$1" "$2"; } > "$f.new"; mv "$f.new" "$f"
}
watch() { "$MDWATCH" watch >/dev/null 2>&1; }
tick() { MDWATCH_NOW=$(( ${MDWATCH_NOW:-$(date +%s)} + ${1:-1500} )); export MDWATCH_NOW; }
jstatus() { "$MDWATCH" status --json | python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }
events() { ls "$MDWATCH_HOME/events" 2>/dev/null | sed 's/^[0-9TZ-]*_//; s/\.json$//' | sort | tr '\n' ' '; }
check() {
    if [[ "$2" == "$3" ]]; then pass=$((pass + 1)); echo "ok   $1"
    else fail=$((fail + 1)); echo "FAIL $1"; echo "     expected: $3"; echo "     got:      $2"; fi
}
ORIG_PATH="$PATH"

# pending job gives SUBMITTED only; STARTED when it runs; FINISHED with efficiency
setup
echo "101|PENDING|sim||0:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"
watch
check "pending emits SUBMITTED" "$(events)" "101_SUBMITTED "
echo "101|RUNNING|sim|n1|5:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"
watch
check "running emits STARTED once" "$(events)" "101_STARTED 101_SUBMITTED "
watch
check "no duplicate events" "$(events)" "101_STARTED 101_SUBMITTED "
: > "$FAKE_DIR/squeue.txt"
echo "101|COMPLETED|sim|00:30:00|n1|0:0|$T/w|$T/w/o|$T/w/e|01:00:00|01:00:00|4|4G|" > "$FAKE_DIR/sacct.txt"
echo "101.batch|2G" > "$FAKE_DIR/rss.txt"
watch
check "completion emits FINISHED" "$(events)" "101_FINISHED 101_STARTED 101_SUBMITTED "
f=$(ls "$MDWATCH_HOME"/events/*101_FINISHED.json)
check "cpu efficiency" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["cpu_efficiency"], e["time_used"], e["max_rss"])' "$f")" "50% 50% 2.0G"
watch
check "terminal event not repeated" "$(events)" "101_FINISHED 101_STARTED 101_SUBMITTED "

# array tasks get their own terminal events
setup
printf '%s\n' "200_1|RUNNING|arr|n1|1:00|10:00|$T/w|None||(null)" "200_2|RUNNING|arr|n2|1:00|10:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"
watch
: > "$FAKE_DIR/squeue.txt"
printf '%s\n' "200_1|COMPLETED|arr|00:02:00|n1|0:0|$T/w|||00:10:00|00:02:00|1|1G|" "200_2|FAILED|arr|00:02:00|n2|1:0|$T/w|||00:10:00|00:02:00|1|1G|" > "$FAKE_DIR/sacct.txt"
watch
check "array tasks finish individually" "$(events)" "200_1_FINISHED 200_1_STARTED 200_2_FAILED 200_2_STARTED "

# job that lived and died between polls
setup
watch
echo "300|OUT_OF_MEMORY|oom|00:00:05|n1|0:125|$T/w|||00:10:00|00:00:05|1|1G|" > "$FAKE_DIR/sacct.txt"
watch
check "short-lived job caught from accounting" "$(events)" "300_OUT_OF_MEMORY "

# walltime warning
setup
echo "400|RUNNING|long|n1|55:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"
watch; watch
check "NEAR_TIMEOUT once at 90%" "$(events)" "400_NEAR_TIMEOUT 400_STARTED "

# per-job walltime_warn: off silences it, a higher threshold delays it
setup
printf '%s\n' "410|RUNNING|seg|n1|55:00|1:00:00|$T/w|None||mdwatch:walltime_warn=off" \
    "411|RUNNING|seg|n1|55:00|1:00:00|$T/w|None||mdwatch:walltime_warn=99" > "$FAKE_DIR/squeue.txt"
watch
check "walltime_warn=off and =99 suppress NEAR_TIMEOUT at 91%" "$(events)" "410_STARTED 411_STARTED "

# pend_warn: fires once after HOURS eligible; dependency waits do not count
setup
old=$(date -d '-3 hours' +%FT%T)
printf '%s\n' "420|PENDING|stuck||0:00|3-00:00:00|$T/w|ReqNodeNotAvail, UnavailableNodes:n1|$old|mdwatch:pend_warn=2" \
    "421|PENDING|seg2||0:00|3-00:00:00|$T/w|Dependency|$old|mdwatch:pend_warn=2" > "$FAKE_DIR/squeue.txt"
watch; watch
check "PENDING_TOO_LONG once, not while on a dependency" "$(events)" "420_PENDING_TOO_LONG 420_SUBMITTED 421_SUBMITTED "
f=$(ls "$MDWATCH_HOME"/events/*420_PENDING_TOO_LONG.json)
check "pending event carries the reason" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["reason"], e["pending_hours"])' "$f")" "ReqNodeNotAvail, UnavailableNodes:n1 3"
echo "421|PENDING|seg2||0:00|3-00:00:00|$T/w|Priority|$old|mdwatch:pend_warn=2" > "$FAKE_DIR/squeue.txt"
watch
check "pending clock starts when the dependency clears" "$(events)" "420_PENDING_TOO_LONG 420_SUBMITTED 421_SUBMITTED "

# a Priority wait behind your own higher-priority jobs in the same partition names them
setup
old=$(date -d '-3 hours' +%FT%T)
echo "425|PENDING|eq||0:00|3-00:00:00|$T/w|Priority|$old|mdwatch:pend_warn=1h" > "$FAKE_DIR/squeue.txt"
printf '%s\n' "425|dirac1|14017|Priority" "426|dirac1|14066|Priority" "427|etna|14100|Priority" "428|dirac1|14200|Dependency" > "$FAKE_DIR/squeue_prio.txt"
watch
f=$(ls "$MDWATCH_HOME"/events/*425_PENDING_TOO_LONG.json)
check "pending event names own jobs ahead in the partition" "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["ahead_own"])' "$f")" "426"

# pend_warn units, percent of the limit with clamps, config default, off, invalid values, never-satisfied deps
setup
old=$(date -d '-3 hours' +%FT%T)
conf pend_warn 2h
printf '%s\n' "430|PENDING|min||0:00|3-00:00:00|$T/w|Priority|$old|mdwatch:pend_warn=90m" \
    "431|PENDING|clamp||0:00|3-00:00:00|$T/w|Priority|$old|mdwatch:pend_warn=25%:1h:12h" \
    "432|PENDING|pct||0:00|4:00:00|$T/w|Priority|$old|mdwatch:pend_warn=50%" \
    "433|PENDING|bad||0:00|4:00:00|$T/w|Priority|$old|mdwatch:pend_warn=1.5" \
    "434|PENDING|dep||0:00|4:00:00|$T/w|DependencyNeverSatisfied|$old|mdwatch:pend_warn=off" \
    "435|PENDING|dflt||0:00|4:00:00|$T/w|Priority|$old|" > "$FAKE_DIR/squeue.txt"
watch; watch
check "pend_warn forms, default, off and never-satisfied dependency" "$(events | tr ' ' '\n' | grep -v SUBMITTED | tr '\n' ' ')" \
    "430_PENDING_TOO_LONG 432_PENDING_TOO_LONG 434_DEPENDENCY_NEVER_SATISFIED 435_PENDING_TOO_LONG "
check "invalid pend_warn is reported once in status" "$("$MDWATCH" status | grep -c 'job 433: invalid pend_warn=1.5')" "1"

# stall detection from the job comment; activity clears it
setup
mkdir -p "$T/w"; touch -d '-30 min' "$FAKE_DIR/out/500.out"
echo "500|RUNNING|hang|n1|40:00|5:00:00|$T/w|None||mdwatch:stall=10" > "$FAKE_DIR/squeue.txt"
watch; watch
check "STALLED once when output is idle" "$(events)" "500_STALLED 500_STARTED "
touch "$FAKE_DIR/out/500.out"; watch
check "activity clears the stall without an event" "$(events)" "500_STALLED 500_STARTED "

# mdwatch:off ignores the job entirely
setup
echo "600|RUNNING|quiet|n1|1:00|1:00:00|$T/w|None||mdwatch:off" > "$FAKE_DIR/squeue.txt"
watch
check "mdwatch:off is ignored" "$(events)" ""

# requeue
setup
echo "700|RUNNING|rq|n1|1:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"; watch
echo "700|PENDING|rq||0:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"; watch
check "running back to pending is REQUEUED" "$(events)" "700_REQUEUED 700_STARTED "

# hooks: state filter and detached execution
setup
cat > "$MDWATCH_HOME/hooks.d/10-fail.sh" <<'H'
#!/usr/bin/env bash
# mdwatch-states: FAILED
cat >> "$FAKE_DIR/hook.log"
H
cat > "$MDWATCH_HOME/hooks.d/20-slow.sh" <<'H'
#!/usr/bin/env bash
sleep 5
H
chmod +x "$MDWATCH_HOME"/hooks.d/*.sh
echo "800|PENDING|h||0:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"; watch
: > "$FAKE_DIR/squeue.txt"
echo "800|FAILED|h|00:00:01|n1|1:0|$T/w|||00:10:00|0:01|1|1G|" > "$FAKE_DIR/sacct.txt"
start=$SECONDS; watch; took=$((SECONDS - start)); sleep 2
check "slow hook does not block the poll" "$(( took < 4 ))" "1"
check "hook state filter" "$(grep -c '"state"' "$FAKE_DIR/hook.log")" "1"

# notifications are batched per poll
setup
conf ntfy_topic t
printf '%s\n' "900|RUNNING|a|n1|1:00|1:00:00|$T/w|None||(null)" "901|RUNNING|b|n1|1:00|1:00:00|$T/w|None||mdwatch:notify=off" "902|RUNNING|c|n1|1:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"
watch
check "one push for a burst, notify=off respected" "$(grep -c ^CALL "$FAKE_DIR/curl.log") $(grep -c "2 job events" "$FAKE_DIR/curl.log")" "1 1"

# wait returns the terminal state
setup
echo "950|FAILED|w|00:00:01|n1|1:0|$T/w|||00:10:00|0:01|1|1G|" > "$FAKE_DIR/sacct.txt"
out=$("$MDWATCH" wait 950 --timeout 5); rc=$?
check "wait reports failure" "$out rc=$rc" "950 FAILED rc=1"
out=$("$MDWATCH" wait 951 950 --fail-fast --timeout 30 2>&1); rc=$?
check "wait --fail-fast returns on the first failure" "$out rc=$rc" "950 FAILED
still waiting on: 951  rc=1"

# wait --dir follows the jobs under a folder; --on returns 3 on a warning event raised after the wait started
setup
mkdir -p "$T/p/a" "$T/q" "$MDWATCH_HOME/events"
printf '%s\n' "980|RUNNING|a|n1|1:00|1:00:00|$T/p/a|None||(null)" "981|RUNNING|b|n1|1:00|1:00:00|$T/q|None||(null)" > "$FAKE_DIR/squeue.txt"
echo "980|COMPLETED|a|00:00:01|n1|0:0|$T/p/a|||00:10:00|0:01|1|1G|" > "$FAKE_DIR/sacct.txt"
check "wait --dir picks the jobs under the folder" "$("$MDWATCH" wait --dir "$T/p" --timeout 5)" "980 FINISHED"
echo '{}' > "$MDWATCH_HOME/events/2026-01-01T000000Z_981_SLOW.json"
touch -d '-1 hour' "$MDWATCH_HOME/events/2026-01-01T000000Z_981_SLOW.json"
( sleep 2; echo '{}' > "$MDWATCH_HOME/events/2026-01-01T000001Z_981_SLOW.json" ) &
out=$("$MDWATCH" wait 981 --on SLOW,STALLED --timeout 30 2>/dev/null); rc=$?
check "wait --on returns on a new warning event only" "$out rc=$rc" "981 SLOW rc=3"

# cancel records why: the CANCELLED event carries it and --fail-fast keeps waiting
setup
"$MDWATCH" cancel 990 -m "bad nodes" >/dev/null
check "cancel calls scancel" "$(cat "$FAKE_DIR/scancel.log")" "990"
printf '%s\n' "990|CANCELLED by 1|c|00:01:00|n1|0:0|$T/w|||00:10:00|0:01|1|1G|" "991|COMPLETED|d|00:01:00|n1|0:0|$T/w|||00:10:00|0:01|1|1G|" > "$FAKE_DIR/sacct.txt"
out=$("$MDWATCH" wait 990 991 --fail-fast --timeout 30 2>&1); rc=$?
check "an expected cancel is not a failure" "$out rc=$rc" "990 CANCELLED_EXPECTED
991 FINISHED rc=0"
echo "990|RUNNING|c|n1|1:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"; watch
: > "$FAKE_DIR/squeue.txt"; watch
check "CANCELLED event carries the reason" "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["cancel_reason"])' "$(ls "$MDWATCH_HOME"/events/*990_CANCELLED.json)")" "bad nodes"

# a wait hands its unreported jobs to a newer installed version
setup
cat > "$T/next" <<SH
#!/usr/bin/env bash
[[ \$1 == version ]] && { echo "mdwatch 9.9.9"; exit 0; }
: > "$FAKE_DIR/started.9.9.9"
exec env -u MDWATCH_SELF "$MDWATCH" "\$@"
SH
chmod +x "$T/next"
MDWATCH_SELF="$T/next" MDWATCH_WAIT_INTERVAL=1 "$MDWATCH" wait 996 --timeout 60 > "$T/wait.out" 2>&1 &
for _ in $(seq 20); do [[ -e "$FAKE_DIR/started.9.9.9" ]] && break; sleep 0.5; done
echo "996|COMPLETED|w|00:00:01|n1|0:0|$T/w|||00:10:00|0:01|1|1G|" > "$FAKE_DIR/sacct.txt"
wait $!; rc=$?
check "wait re-execs the upgraded version" "$([[ -e "$FAKE_DIR/started.9.9.9" ]] && echo 1) $(cat "$T/wait.out") rc=$rc" "1 996 FINISHED rc=0"

# wait survives a transient sacct failure instead of dying silently
setup
cat > "$T/bin/sacct" <<'SH'
#!/usr/bin/env bash
echo "sacct: error: slurm_persist_conn_open: failed" >&2
exit 1
SH
chmod +x "$T/bin/sacct"
"$MDWATCH" wait 970 --timeout 2 >/dev/null 2>&1; rc=$?
check "wait keeps waiting through sacct errors" "rc=$rc" "rc=124"
make_fakebin "$T/fakebin2"; cp "$T/fakebin2/sacct" "$T/sacct.fake"
tick
sacct_s() { awk '{ for (i = 1; i < NF; i++) if ($i == "-S") print $(i + 1) }' "$FAKE_DIR/sacct.log" | sed -n "$1"; }
cp "$T/sacct.fake" "$T/bin/sacct"; watch
: > "$FAKE_DIR/sacct.log"
cat > "$T/bin/sacct" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$FAKE_DIR/sacct.log"
echo "sacct: error: slurm_persist_conn_open: failed" >&2
exit 1
SH
tick 60; watch
cp "$T/sacct.fake" "$T/bin/sacct"; tick 60; watch
first=$(sacct_s 1p)
check "a failed sacct keeps the catch-up window" "$(sacct_s '$p')" "${first:-no -S call logged}"

# show and wait honour config.toml clusters
setup
conf clusters lr
echo "960|RUNNING|w|n1|1:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"
watch; sleep 1
: > "$FAKE_DIR/squeue.txt"
echo "960|FAILED|w|00:00:01|n1|1:0|$T/w|||00:10:00|0:01|1|1G|" > "$FAKE_DIR/sacct.txt"
watch
check "show reads events of the configured clusters" "$("$MDWATCH" show 960 | grep -c '"state": "FAILED"')" "1"
echo "961|FINISHED|w|00:00:01|n1|0:0|$T/w|||00:10:00|0:01|1|1G|" > "$FAKE_DIR/sacct.txt"
"$MDWATCH" wait 961 --timeout 5 >/dev/null
check "show and wait pass -M to sacct" "$(grep -vc -- '-M lr' "$FAKE_DIR/sacct.log")" "0"

# hosts sharing the state dir: a stale heartbeat is reported once, and again when it comes back
setup
conf ntfy_topic t
t0=$(date +%s)
MDWATCH_NOW=$((t0 - 1200)) MDWATCH_HOSTNAME=login2 watch
MDWATCH_NOW=$t0 MDWATCH_HOSTNAME=login1 watch; MDWATCH_NOW=$((t0 + 60)) MDWATCH_HOSTNAME=login1 watch
check "stale host reported once" "$("$MDWATCH" status | grep -c 'host login2: no watch pass') $(grep -c 'Title: mdwatch: HOST_DOWN' "$FAKE_DIR/curl.log")" "1 1"
MDWATCH_NOW=$((t0 + 120)) MDWATCH_HOSTNAME=login2 watch; MDWATCH_NOW=$((t0 + 180)) MDWATCH_HOSTNAME=login1 watch
check "host back is reported" "$(grep -c 'running again on login2' "$FAKE_DIR/curl.log")" "1"

# a host whose SLURM commands fail gives up the lease, another takes it and reports it once, and again when it works
setup
conf ntfy_topic t
t0=$(date +%s)
MDWATCH_NOW=$t0 MDWATCH_HOSTNAME=login1 watch
touch "$FAKE_DIR/squeue_down_login1"
MDWATCH_NOW=$((t0 + 60)) MDWATCH_HOSTNAME=login1 watch
MDWATCH_NOW=$((t0 + 70)) MDWATCH_HOSTNAME=login2 watch; MDWATCH_NOW=$((t0 + 130)) MDWATCH_HOSTNAME=login2 watch
check "a host failing SLURM releases the lease to another, which reports it once" \
    "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["host"])' "$MDWATCH_HOME/lease") $(grep -c 'SLURM commands fail on login1 (exit 1: slurm_load_jobs error' "$FAKE_DIR/curl.log")" "login2 1"
rm "$FAKE_DIR/squeue_down_login1"
MDWATCH_NOW=$((t0 + 180)) MDWATCH_HOSTNAME=login1 watch; MDWATCH_NOW=$((t0 + 190)) MDWATCH_HOSTNAME=login2 watch
check "SLURM working again is reported" "$(grep -c 'SLURM commands work again on login1' "$FAKE_DIR/curl.log")" "1"

# subcommand --help prints the usage instead of running the subcommand
setup
check "subcommand --help prints usage" "$("$MDWATCH" events --help 2>&1 | head -n 1) $("$MDWATCH" watch --help >/dev/null; ls "$MDWATCH_HOME/events" 2>/dev/null | wc -l)" "mdwatch - SLURM job event watcher with a local hook system. 0"

# rate=: SLOW, repeated every MDWATCH_SLOW_REPEAT hours, when the LAMMPS log advances too slowly after warm-up; a healthy rate stays quiet
lmplog() {  # lmplog FILE STEP [multi]
    { echo "LAMMPS (22 Jul 2025 - Update 6)"
      if [[ ${3:-} == multi ]]; then echo "------------ Step $2 ----- CPU = 1.0 (sec) -------------"; echo "TotEng = -1.0 KinEng = 2.0"
      else echo "   Step          Temp          PotEng   "; echo "         0   300   -1.0"; echo "      $2   301   -1.1"; fi
    } > "$1"
}
setup
printf '#!/usr/bin/env bash\necho "n2 SLOW_CLOCK 799MHz job $1"\n' > "$T/bin/nodecheck"; chmod +x "$T/bin/nodecheck"
conf ntfy_topic t; conf slow_check nodecheck
mkdir -p "$T/w" "$T/v"
lmplog "$T/w/log.lammps" 1000; lmplog "$T/v/log.lammps" 1000 multi
printf '%s\n' "600|RUNNING|slow|n1,n2|30:00|4:00:00|$T/w|None||mdwatch:rate=10" \
    "601|RUNNING|fine|n3|30:00|4:00:00|$T/v|None||mdwatch:rate=10" \
    "602|RUNNING|warm|n4|5:00|4:00:00|$T/w|None||mdwatch:rate=10" > "$FAKE_DIR/squeue.txt"
watch
check "first rate sample is silent" "$(events)" "600_STARTED 601_STARTED 602_STARTED "
tick
lmplog "$T/w/log.lammps" 2000; lmplog "$T/v/log.lammps" 16000 multi
watch
check "one slow window is not enough (MDWATCH_SLOW_WINDOWS)" "$(events)" "600_STARTED 601_STARTED 602_STARTED "
tick
lmplog "$T/w/log.lammps" 3000; lmplog "$T/v/log.lammps" 31000 multi
watch
check "SLOW when the rate drops, not for a healthy job" "$(events)" "600_SLOW 600_STARTED 601_STARTED 602_STARTED "
f=$(ls "$MDWATCH_HOME"/events/*600_SLOW.json)
check "SLOW carries nodes and rates" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["node"], e["expected_rate"], float(e["rate"]) < 1, e["severe"])' "$f")" "n1,n2 10 True 1"
check "a severe SLOW pushes at urgent priority" "$(grep -c 'Priority: 5' "$FAKE_DIR/curl.log")" "1"
check "SLOW names the suspects from MDWATCH_SLOW_CHECK" "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["suspect_nodes"])' "$f") $(grep -c 'suspects: n2 SLOW_CLOCK' "$FAKE_DIR/curl.log")" "n2 SLOW_CLOCK 799MHz job 600 1"
check "a SLOW whose node check names suspects has cause=node" "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["cause"])' "$f")" "node"
tick; lmplog "$T/w/log.lammps" 2100
watch
check "SLOW does not repeat within MDWATCH_SLOW_REPEAT" "$(events)" "600_SLOW 600_STARTED 601_STARTED 602_STARTED "
tick 14400; lmplog "$T/w/log.lammps" 2200
watch
check "SLOW repeats while the job stays slow" "$(cat "$MDWATCH_HOME"/events/*600_SLOW.json | grep -c '"repeat": *"1"')" "1"
printf '%s\n' "605|RUNNING|again|n2,n1|1:00|4:00:00|$T/w|None||(null)" "606|RUNNING|other|n1,n3|1:00|4:00:00|$T/w|None||(null)" >> "$FAKE_DIR/squeue.txt"
watch
check "a job starting on a SLOW job's nodes is flagged" "$(python3 -c 'import json,sys; print([json.load(open(f)).get("slow_nodes_of", "") for f in sys.argv[1:]])' "$MDWATCH_HOME"/events/*_60[56]_STARTED.json)" "['600', '']"

# CLUSTER_SLOW: most measured jobs on one fabric drop below their healthy rate at once; scoped to the leaf they share
setup
conf ntfy_topic t; conf rate_baseline 1; conf slow_windows 1
printf '%s\n' "SwitchName=ib-etna-1 Level=0 Nodes=n1,n2,n3" "SwitchName=ib-etna-2 Level=0 Nodes=n5" \
    "SwitchName=ib-lr6-1 Level=0 Nodes=n4" "SwitchName=ib-etna Level=1 Nodes=n1,n2,n3,n5" \
    "SwitchName=ib-lr6 Level=1 Nodes=n4" > "$FAKE_DIR/topology.txt"
mkdir -p "$T/a" "$T/b" "$T/c" "$T/d" "$T/e"
for d in a b c d e; do lmplog "$T/$d/log.lammps" 1000; done
printf '%s\n' "640|RUNNING|a|n1|30:00|4:00:00|$T/a|None||mdwatch:rate=25|etna" \
    "641|RUNNING|b|n2|30:00|4:00:00|$T/b|None||mdwatch:rate=10|etna_bigmem" \
    "642|RUNNING|c|n3|30:00|4:00:00|$T/c|None||mdwatch:rate=10|etna" \
    "643|RUNNING|d|n4|30:00|4:00:00|$T/d|None||mdwatch:rate=10|lr6" \
    "644|RUNNING|e|n5|30:00|4:00:00|$T/e|None||mdwatch:rate=10|etna" > "$FAKE_DIR/squeue.txt"
watch; tick
for d in a b c d e; do lmplog "$T/$d/log.lammps" 31000; done; watch; tick
for d in a b c; do lmplog "$T/$d/log.lammps" 52000; done; for d in d e; do lmplog "$T/$d/log.lammps" 61000; done; watch
check "CLUSTER_SLOW names the shared leaf of the slowed jobs, opens one attention item and pushes" "$("$MDWATCH" attention | grep -c 'cluster:CLUSTER_SLOW') $(grep -c '3 of 4 measured jobs on leaf ib-etna-1 of ib-etna run more than 8% below' "$FAKE_DIR/curl.log") $(events)" \
    "1 1 640_SLOW 640_STARTED 641_STARTED 642_STARTED 643_STARTED 644_STARTED "
check "a SLOW on a slow fabric carries cause=fabric and names no node suspect" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["cause"], e["cluster_slow"])' "$MDWATCH_HOME"/events/*_640_SLOW.json) $("$MDWATCH" nodes --json | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["suspects"]))')" "fabric 1 0"
tick; for d in a b c; do lmplog "$T/$d/log.lammps" 82000; done; for d in d e; do lmplog "$T/$d/log.lammps" 91000; done; watch
check "CLUSTER_RECOVERED closes the item" "$("$MDWATCH" attention | grep -c 'cluster:CLUSTER_SLOW') $(grep -c 'Title: mdwatch: CLUSTER_RECOVERED' "$FAKE_DIR/curl.log")" "0 1"

# peer=: a job slow from its first sample, against a faster job with the same peer tag on the same partition
setup
conf ntfy_topic t; conf slow_windows 1
printf '%s\n' "SwitchName=ib-etna-1 Level=0 Nodes=n1,n2" "SwitchName=ib-etna Level=1 Nodes=n1,n2 Switches=ib-etna-1" > "$FAKE_DIR/topology.txt"
mkdir -p "$T/a" "$T/b" "$T/c"
for d in a b c; do lmplog "$T/$d/log.lammps" 1000; done
printf '%s\n' "660|RUNNING|a|n1|30:00|4:00:00|$T/a|None||mdwatch:peer=x|etna" \
    "661|RUNNING|b|n2|30:00|4:00:00|$T/b|None||mdwatch:peer=x|etna" \
    "662|RUNNING|c|n3|30:00|4:00:00|$T/c|None||mdwatch:peer=x|lr6" > "$FAKE_DIR/squeue.txt"
watch; tick
lmplog "$T/a/log.lammps" 31000; lmplog "$T/b/log.lammps" 21000; lmplog "$T/c/log.lammps" 11000; watch
check "peer= flags only the job well below its fastest peer on the same partition, once" "$(events) $(grep -c 'peer 660 on n1 (peer=x)' "$FAKE_DIR/curl.log")" \
    "660_STARTED 661_SLOW 661_STARTED 662_STARTED  1"
check "STARTED and SLOW name the job's leaf switches from scontrol show topology" "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["leaves"], json.load(open(sys.argv[2]))["leaves"])' "$MDWATCH_HOME"/events/*_661_STARTED.json "$MDWATCH_HOME"/events/*_661_SLOW.json)" \
    "ib-etna-1:1 ib-etna-1:1"
check "the peer SLOW names the peer and makes the node a suspect" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["peer"], e["peer_job"])' "$MDWATCH_HOME"/events/*_661_SLOW.json) $("$MDWATCH" nodes --json | python3 -c 'import json,sys; print([s["node"] for s in json.load(sys.stdin)["suspects"]])')" \
    "x 660 ['n2']"
check "nodes --markdown lists a suspect with its leaf switch" "$("$MDWATCH" nodes --markdown | grep -c '^| n2 | ib-etna-1 | 661 | SLOW |')" "1"
tick; lmplog "$T/a/log.lammps" 46000; lmplog "$T/b/log.lammps" 26000; lmplog "$T/c/log.lammps" 21000; watch
check "a peer SLOW re-raises when the job falls more than peer_drop below its alerted rate" "$(printf '%s\n' "$MDWATCH_HOME"/events/*_661_SLOW* | wc -l) $(grep -c 'down from [0-9.]* at the last SLOW' "$FAKE_DIR/curl.log")" "2 1"
mkdir -p "$T/d"; lmplog "$T/d/log.lammps" 1000
echo "663|RUNNING|d|n4|30:00|4:00:00|$T/d|None||mdwatch:peer=x|etna_c40" >> "$FAKE_DIR/squeue.txt"
tick; for d in a b c; do lmplog "$T/$d/log.lammps" 61000; done; lmplog "$T/d/log.lammps" 1000; watch
tick; lmplog "$T/d/log.lammps" 6000; watch
check "a lone peer on a new partition is held to the slowest best rate of the other partitions; its slow rate is not remembered" "$(python3 -c '
import json,sys
e, st = json.load(open(sys.argv[1])), json.load(open(sys.argv[2]))
others = min((v[0], v[2]) for k, v in st["peer_rates"].items() if k != "x|etna_c40")
print(float(e["expected_rate"]) == others[0], e["peer_job"] == others[1], len(st["peer_rates"]))' "$MDWATCH_HOME"/events/*_663_SLOW.json "$MDWATCH_HOME/collector/state.json")" \
    "True True 2"

# pend_move: a move= job pending on Resources is handed to the command after pend_move_after minutes; its output drives MOVE_PLANNED, JOB_MOVED and MOVE_DID_NOT_START
setup
conf ntfy_topic t; conf pend_move_after 10
printf '#!/usr/bin/env bash\necho "$*" >> "%s"\necho "etna: idle=0"\necho "$(cat "%s") $1 from etna to etna_bigmem (idle=3): scontrol ..."\n' "$T/move.log" "$T/verb" > "$T/bin/mover"
chmod +x "$T/bin/mover"; echo "would move" > "$T/verb"; conf pend_move mover
printf '%s\n' "950|PENDING|seg||0:00|1:00:00|$T/w|Resources||mdwatch:move=etna_bigmem:etna_c40|etna" \
    "951|PENDING|dep||0:00|1:00:00|$T/w|Dependency||mdwatch:move=etna_bigmem|etna" \
    "952|PENDING|plain||0:00|1:00:00|$T/w|Resources||(null)|etna" > "$FAKE_DIR/squeue.txt"
watch; tick 900; watch; tick 900; watch
check "pend_move runs only for move= jobs on Resources or Priority, after pend_move_after, every pend_move_every" "$(cat "$T/move.log" | tr '\n' ' ')" "950 etna_bigmem:etna_c40 950 etna_bigmem:etna_c40 "
check "a planned move is journaled once and not pushed" "$(events) $(cat "$FAKE_DIR/curl.log" 2>/dev/null | grep -c MOVE_PLANNED)" "950_MOVE_PLANNED 950_SUBMITTED 951_SUBMITTED 952_SUBMITTED  0"
echo "moved" > "$T/verb"; tick 900; watch
f=$(ls "$MDWATCH_HOME"/events/*950_JOB_MOVED.json 2>/dev/null)
check "JOB_MOVED carries from, to and idle and is pushed" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["from"], e["to"], e["idle"])' "$f") $(grep -c 'from etna to etna_bigmem (3 idle' "$FAKE_DIR/curl.log")" "etna etna_bigmem 3 1"
tick 900; watch
check "a moved job still pending at the next try gives MOVE_DID_NOT_START once" "$(events | grep -o 950_MOVE_DID_NOT_START | wc -l)" "1"

# a log larger than a pipe buffer must not abort the pass with SIGPIPE
setup
mkdir -p "$T/w"
lmplog "$T/w/log.lammps" 1000
for _ in $(seq 4000); do echo "WARNING: earlier run output padding padding padding"; done >> "$T/w/log.lammps"
printf '%s\n' "   Step          Temp          PotEng   " "      1000   301   -1.1" >> "$T/w/log.lammps"
echo "603|RUNNING|big|n1|30:00|4:00:00|$T/w|None||mdwatch:rate=10" > "$FAKE_DIR/squeue.txt"
"$MDWATCH" watch >/dev/null 2>&1; rc=$?
check "large LAMMPS log does not abort the pass" "rc=$rc $(events)" "rc=0 603_STARTED "

# target: SHORT_OF_TARGET after two measurements project the run to stop before its target step
tgtlog() {  # tgtlog FILE RUNLINE STEP
    { echo "LAMMPS (22 Jul 2025 - Update 6)"; echo "New timer settings: style=normal  mode=nosync  timeout=01:00:00"
      echo "$2"; echo "   Step          Temp          PotEng   "; echo "         0   300   -1.0"; echo "      $3   301   -1.1"; } > "$1"
}
setup
mkdir -p "$T/s" "$T/m"
tgtlog "$T/s/log.lammps" "run 100000 upto" 1000; tgtlog "$T/m/log.lammps" "run 2500" 1000
printf '%s\n' "620|RUNNING|short|n1|30:00|4:00:00|$T/s|None||mdwatch:target" \
    "621|RUNNING|makes|n2|30:00|4:00:00|$T/m|None||mdwatch:target" > "$FAKE_DIR/squeue.txt"
watch
for step in 2000 3000; do
    tick
    tgtlog "$T/s/log.lammps" "run 100000 upto" $step; tgtlog "$T/m/log.lammps" "run 2500" $step
    watch
    [[ $step == 2000 ]] && first=$(events)
done
check "SHORT_OF_TARGET needs two short projections" "$first" "620_STARTED 621_STARTED "
check "SHORT_OF_TARGET only for the run that falls short" "$(events)" "620_SHORT_OF_TARGET 620_STARTED 621_STARTED "
f=$(ls "$MDWATCH_HOME"/events/*620_SHORT_OF_TARGET.json)
check "SHORT_OF_TARGET carries the projection" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["target"], e["stop_after"], e["remaining_seconds"], int(e["projected_step"]) < 100000)' "$f")" "100000 3600 1800 True"

# a chain: pending segments in the same workdir add their time to the projection
setup
mkdir -p "$T/c" "$T/d"
tgtlog "$T/c/log.lammps" "run 6000 upto" 1000; tgtlog "$T/d/log.lammps" "run 6000 upto" 1000
printf '%s\n' "622|RUNNING|chain|n1|30:00|4:00:00|$T/c|None||mdwatch:target" \
    "623|PENDING|chain||0:00|4:00:00|$T/c|Dependency||mdwatch:target" \
    "624|RUNNING|alone|n2|30:00|4:00:00|$T/d|None||mdwatch:target" > "$FAKE_DIR/squeue.txt"
watch
for step in 2000 3000; do
    tick; tgtlog "$T/c/log.lammps" "run 6000 upto" $step; tgtlog "$T/d/log.lammps" "run 6000 upto" $step; watch
done
check "a pending segment of the chain covers the shortfall" "$(events)" "622_STARTED 623_SUBMITTED 624_SHORT_OF_TARGET 624_STARTED "
setup
mkdir -p "$T/c"
tgtlog "$T/c/log.lammps" "run 6000 upto" 1000
printf '%s\n' "622|RUNNING|chain|n1|30:00|4:00:00|$T/c|None||mdwatch:target" \
    "623|PENDING|chain||0:00|4:00:00|$T/c|Dependency||mdwatch:target" > "$FAKE_DIR/squeue.txt"
export MDWATCH_TARGET_MARGIN=30
watch
for step in 2000 3000; do tick; tgtlog "$T/c/log.lammps" "run 6000 upto" $step; watch; done
unset MDWATCH_TARGET_MARGIN
check "target_margin asks for spare time" "$(events)" "622_SHORT_OF_TARGET 622_STARTED 623_SUBMITTED "

# probe=NAME: a user probe drives rate= and adds its keys to SLOW and terminal events
setup
conf slow_windows 1
mkdir -p "$T/w" "$MDWATCH_HOME/probes"
cat > "$MDWATCH_HOME/probes/counter" <<'SH'
#!/usr/bin/env bash
[[ $1 == progress ]] && printf 'step=%s\nlog=%s\nphase=md\n' "$(cat "$2/progress")" "$2/progress"
[[ $1 == final ]] && echo "frames=7"
SH
chmod +x "$MDWATCH_HOME/probes/counter"
echo 100 > "$T/w/progress"
printf '%s\n' "610|RUNNING|gmx|n1|30:00|4:00:00|$T/w|None||mdwatch:rate=10,probe=counter" \
    "611|RUNNING|typo|n2|30:00|4:00:00|$T/w|None||mdwatch:rate=10,probe=nosuch" > "$FAKE_DIR/squeue.txt"
watch; tick; echo 200 > "$T/w/progress"; watch; watch
f=$(ls "$MDWATCH_HOME"/events/*610_SLOW.json 2>/dev/null)
check "user probe drives SLOW and adds its keys" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["phase"], e["log"].endswith("progress"))' "$f" 2>&1)" "md True"
check "unknown probe is reported once" "$("$MDWATCH" status | grep -c "unknown probe 'nosuch'")" "1"
: > "$FAKE_DIR/squeue.txt"
echo "610|COMPLETED|gmx|00:30:00|n1|0:0|$T/w|$T/w/o|$T/w/e|04:00:00|01:00:00|4|4G|mdwatch:rate=10,probe=counter" > "$FAKE_DIR/sacct.txt"
watch
f=$(ls "$MDWATCH_HOME"/events/*610_FINISHED.json)
check "probe final keys reach the terminal event" "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["frames"])' "$f")" "7"

# lammps tag: terminal event carries the load-imbalance figures of the timing breakdown
setup
mkdir -p "$T/w"
{ echo "LAMMPS (22 Jul 2025 - Update 6)"; echo "Performance: 8.509 ns/day, 2.821 hours/ns, 98.481 timesteps/s, 4.103 Matom-step/s"; echo "MPI task timing breakdown:"
  echo "Section |  min time  |  avg time  |  max time  |%varavg| %total"
  echo "Pair    | 66.635     | 126.48     | 302.8      | 738.9 | 20.11"
  echo "Kspace  | 34.626     | 215.36     | 277.59     | 584.0 | 34.23"; } > "$T/w/log.lammps"
echo "700|RUNNING|md|n1|5:00|1:00:00|$T/w|None||mdwatch:lammps" > "$FAKE_DIR/squeue.txt"
watch
: > "$FAKE_DIR/squeue.txt"
echo "700|COMPLETED|md|00:30:00|n1|0:0|$T/w|$T/w/o|$T/w/e|01:00:00|01:00:00|4|4G|mdwatch:lammps" > "$FAKE_DIR/sacct.txt"
watch
f=$(ls "$MDWATCH_HOME"/events/*700_FINISHED.json)
check "FINISHED carries imbalance figures and the final rate" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["pair_varavg"], e["kspace_varavg"], e["max_over_avg"], e["steps_per_s"])' "$f")" "738.9 584 2.39 98.481"

# a LAMMPS error on a non-root rank leaves only the MPI_ABORT banner: the FAILED event says so
lmplog "$T/w/log.701.lammps" 15000; sleep 1; lmplog "$T/w/log.702.lammps" 10  # chained next segment, newer
printf 'MPI_ABORT was invoked on rank 204 in communicator MPI_COMM_WORLD\n' > "$T/w/o"
echo "701|RUNNING|md|n1|5:00|1:00:00|$T/w|None||mdwatch:lammps" > "$FAKE_DIR/squeue.txt"
watch
: > "$FAKE_DIR/squeue.txt"
echo "701|FAILED|md|00:30:00|n1|1:0|$T/w|$T/w/o|$T/w/e|01:00:00|01:00:00|4|4G|mdwatch:lammps" > "$FAKE_DIR/sacct.txt"
watch
f=$(ls "$MDWATCH_HOME"/events/*701_FAILED.json)
printf 'ERROR on proc 204: Out of range atoms - cannot compute PPPM (src/KSPACE/pppm.cpp:1936)\n' >> "$T/w/o"
MDWATCH_JOB_STATE=FAILED MDWATCH_JOB_STDOUT="$T/w/o" "$here/../probes/lammps" final "$T/w" > "$T/p.out"
check "an all-rank ERROR line in the job output is reported" "$(grep -c '^lammps_error=ERROR on proc 204: Out of range' "$T/p.out")" "1"
check "FAILED names a lost non-root error and the last thermo" "$(python3 -c 'import json,sys; e=json.load(open(sys.argv[1])); print(e["lammps_error"][:32], "|", e["lammps_last_thermo"])' "$f")" "message lost: rank 204 called MP | Step=15000 Temp=301 PotEng=-1.1"

# a failed SLURM command is logged with its time and error
setup
touch "$FAKE_DIR/squeue_down"; watch; rm "$FAKE_DIR/squeue_down"
check "a failed squeue is logged to slurm_errors.log with its error" "$(grep -c ' squeue exit 1: slurm_load_jobs error: Unable to contact slurm controller' "$MDWATCH_HOME/logs/slurm_errors.log")" "1"

# finished jobs are forgotten after MDWATCH_KEEP_HOURS
setup
echo "1000|RUNNING|k|n1|1:00|1:00:00|$T/w|None||(null)" > "$FAKE_DIR/squeue.txt"
conf keep_hours 48
watch
: > "$FAKE_DIR/squeue.txt"
echo "1000|COMPLETED|k|00:01:00|n1|0:0|$T/w|||00:10:00|0:01|1|1G|" > "$FAKE_DIR/sacct.txt"
watch
kept=$(jstatus '["known_jobs"]')
conf keep_hours 0
tick 1; watch
check "known_jobs is pruned" "$kept $(jstatus '["known_jobs"]')" "1 0"

# agent hook: runs are serialized, siblings see related failures, covered jobs are skipped
setup
mkdir -p "$MDWATCH_HOME/events" "$T/w"
cat > "$T/bin/opencode" <<'O'
#!/usr/bin/env bash
if ! mkdir "$FAKE_DIR/agent.running" 2>/dev/null; then echo overlap >> "$FAKE_DIR/agent.overlap"; fi
prompt="${@: -1}"
sleep 1
ids=$(grep -oE '[0-9]+ FAILED' <<< "$prompt" | cut -d' ' -f1 | tr '\n' ' ')
echo "DIAGNOSIS: shared cause for $ids"
rmdir "$FAKE_DIR/agent.running"
O
chmod +x "$T/bin/opencode"
for j in 1201 1202 1203; do
    touch "$MDWATCH_HOME/events/2026-01-01T000000Z_${j}_FAILED.json"
done
for j in 1201 1202 1203; do
    printf '{"state":"FAILED","jobid":"%s","name":"n","workdir":"%s","tags":""}' "$j" "$T/w" \
        | OPENCODE_BIN="$T/bin/opencode" MDWATCH_AGENT_ENV=/dev/null "$here/../examples/opencode-agent.sh"
done
for _ in $(seq 20); do [[ $(grep -l DIAGNOSIS "$MDWATCH_HOME"/agent_logs/*.log 2>/dev/null | wc -l) -ge 3 ]] && break; sleep 1; done
check "agent runs never overlap" "$(cat "$FAKE_DIR/agent.overlap" 2>/dev/null)" ""
check "one real agent run, two covered" "$(cat "$MDWATCH_HOME"/agent_logs/*.log | grep -c "covered by")" "2"

echo "$pass passed, $fail failed"
(( fail == 0 ))
