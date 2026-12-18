# shellcheck shell=bash
# Fake SLURM clients for tests. Each reads a fixture file from $FAKE_DIR:
#   squeue.txt   rows as printed by squeue -h -o '%i|%T|%j|%N|%M|%l|%Z|%r|%V|%k|%P' (%P optional)
#   squeue_prio.txt  rows as printed by squeue -h -t PD -o '%i|%P|%Q|%r'
#   sacct.txt    rows jobid|state|name|elapsed|node|exit|workdir|stdout|stderr|limit|totalcpu|ncpus|reqmem|comment
#   rss.txt      rows jobid|maxrss (steps allowed, e.g. 12.batch|2G)
make_fakebin() {
    local bin="$1"
    mkdir -p "$bin"
    cat > "$bin/squeue" <<'SH'
#!/usr/bin/env bash
[[ -f "$FAKE_DIR/squeue_down" || -f "$FAKE_DIR/squeue_down_${MDWATCH_HOSTNAME:-}" ]] && { echo "slurm_load_jobs error: Unable to contact slurm controller (connect failure)" >&2; exit 1; }
[[ "$*" == *%Q* ]] && { cat "$FAKE_DIR/squeue_prio.txt" 2>/dev/null; exit 0; }
[[ "$*" == *"%i|%Z"* ]] && { awk -F'|' '{ print $1 "|" $7 }' "$FAKE_DIR/squeue.txt" 2>/dev/null; exit 0; }
cat "$FAKE_DIR/squeue.txt" 2>/dev/null || true
SH
    cat > "$bin/sacct" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$FAKE_DIR/sacct.log"
args=" $* "
ids=""; prev=""
for a in "$@"; do [[ "$prev" == -j ]] && ids="$a"; prev="$a"; done
if [[ "$args" == *"-o JobID,MaxRSS "* ]]; then cat "$FAKE_DIR/rss.txt" 2>/dev/null; exit 0; fi
if [[ "$args" == *"-o JobID,State "* ]]; then
    [[ "$args" == *" -S "* ]] && awk -F'|' '{print $1 "|" $2}' "$FAKE_DIR/sacct.txt" 2>/dev/null
    exit 0
fi
if [[ "$args" == *"-o State "* ]]; then
    awk -F'|' -v id="$ids" '$1==id {print $2}' "$FAKE_DIR/sacct.txt" 2>/dev/null; exit 0
fi
if [[ "$args" == *"-o WorkDir,StdOut,StdErr "* ]]; then
    awk -F'|' -v id="$ids" '$1==id {print $7 "|" $8 "|" $9}' "$FAKE_DIR/sacct.txt" 2>/dev/null; exit 0
fi
awk -F'|' -v ids=",$ids," 'index(ids, "," $1 ",")' "$FAKE_DIR/sacct.txt" 2>/dev/null
SH
    cat > "$bin/scontrol" <<'SH'
#!/usr/bin/env bash
[[ "$1 $2" == "show hostnames" ]] && { tr ',' '\n' <<< "$3"; exit 0; }
[[ "$1 $2" == "show topology" ]] && { cat "$FAKE_DIR/topology.txt" 2>/dev/null; exit 0; }
echo "JobId=${@: -1} StdOut=$FAKE_DIR/out/${@: -1}.out StdErr=$FAKE_DIR/out/${@: -1}.out"
SH
    cat > "$bin/scancel" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$FAKE_DIR/scancel.log"
SH
    cat > "$bin/curl" <<'SH'
#!/usr/bin/env bash
printf "CALL %s\n" "$*" >> "$FAKE_DIR/curl.log"
SH
    chmod +x "$bin"/*
}
