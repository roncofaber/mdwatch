# Slowdown diagnosis: node, fabric and benchmarks (draft for review)

Status: approved 2026-12-15 (decisions below). Spans mdwatch and nano-lrc-skills.

## Why

On 2026-12-14/15 the CIWE campaign lost days of 6-node MD to slowdowns that mdwatch either missed or misattributed:

| Case | What happened | Why detection failed |
|---|---|---|
| Bad single nodes (n0005, n0018, n0031, n0086, n0225) | 15-20% slow in pair benches; each slowed a whole 6-node job by the same share | Invisible to clocks, swap and IB counters; under the 25% `rate=` threshold; job baselines learned the slow rate |
| 0 V anneal alone on etna_c40 at 34 vs 46-100 elsewhere | 9 h unflagged | No running peer, no `rate=` tag (fixed in 0.27.1 with remembered peer rates) |
| Restart write inside a 20-min window | False SLOW, 63 vs 77 | Single-window decision (fixed in 0.27.2, `slow_windows=2`) |
| ib-etna spell: 5 of 5 etna/bigmem jobs 4-25% down, lr6 unchanged | No CLUSTER_SLOW | Old rule: 3 jobs >15% on 2 partitions. The per-fabric 8% share rule (0.28.0) fired but was too close to noise and was reverted |
| r3 on lr6 flagged during the etna spell | `cluster_slow=1` on an lr6 job; 89.5 vs r2's 110.7 | Spell flag is global; peer reference is the fastest replica, ignoring each replica's own healthy rate (r3 runs 97-106) |
| lr6 spell 2026-12-18 15:30 PST: 3 of 4 tagged lr6 jobs on separate node sets down 10-15% together (two on leaf ib-lr6-17, one on other leaves), the fourth flat | Three peer SLOWs in 40 min against -1.0 V's best (112.5), no CLUSTER_SLOW | 15% drop and 2-partition rule; fastest-replica reference. A fabric verdict should have fired and excused the three SLOWs |
| n0322.lr6 | Pairs with partners on its own leaf at 73%, one pair at full speed 22 s earlier | Single-node bench cannot see it; same-leaf slow partners mean a node fault (adapter, cable or port), not a leaf fault |
| 28947924 stall at 54.9M on 2026-12-16 | Nodes bench clean; same window as an r2 dip on lr6 and a controller contact error | Site cause: shared storage or controller |
| c40 anneal nodes | Not one bad node: contention within leaf ib-etna-12 plus maybe a flaky adapter | No leaf or fabric information anywhere |

Today a human (lawrencium) does the diagnosis by hand: hold, cancel, pair-bench, exclude, release. It works but costs a segment restart each time, and about 1 in 6 tested etna nodes was bad.

## Goals

- Tell three causes apart and act differently: a bad node in my job, a degraded fabric or leaf, a job that is just a slower replica.
- Catch a bad node before a multi-day segment commits to it, not after.
- Every threshold is a visible setting; every alert says what it compared against.
- Code-agnostic: LAMMPS is one engine among several.

Non-goals: fixing nodes (admins do that), placing other users' jobs, a GUI.

## Three signals

**1. Job against its own healthy rate.** Each workdir|partition keeps a rolling healthy rate: the median of windows that were not flagged, not the first 3 samples. A job is down when it is more than `rate_drop` below that for `slow_windows` windows. `rate=` stays as an optional fixed floor. Replica spread stops mattering because each job is compared with itself.

**2. Peers at the same moment.** Jobs with the same `peer=` tag on the same partition. A job whose own relative rate (now / its healthy rate) drops while its peers' stay near 1 points at its nodes. A job slow from its first sample (no healthy rate yet) is compared with the peer group's remembered healthy rate on that partition, with a tolerance equal to the group's observed replica spread rather than the fastest replica.

**3. Fabric and leaf.** Each node's leaf and top switch come from `scontrol show topology`, recorded by `mdwatch hardware`. Two independent sources:
- passive: relative rates of our jobs grouped by fabric (several jobs, several windows, not one share cut);
- active: a scheduled small benchmark on idle nodes (OSU bandwidth/latency pairs within and across leaves) compared with its own history.

A fabric verdict applies only to jobs on that fabric, never globally.

## What each verdict does

| Verdict | Alert | Action |
|---|---|---|
| node (job down, peers and fabric fine) | SLOW naming the job's nodes, `cause=node` | nodes become suspects; optional automation below |
| fabric or leaf (most jobs and the probe down there) | one FABRIC_SLOW with the switch name | SLOWs on it carry `cause=fabric`; no cancels or benches; pend_move stops moving jobs into it |
| replica (down only against the fastest peer, not against itself) | none | - |
| site (dips on several fabrics at once, with SLURM errors in `logs/slurm_errors.log` or a log that stops advancing) | one SITE_SLOW | SLOWs carry `cause=site`; no cancels, benches or moves |
| unknown (too few jobs, no probe) | SLOW with `cause=unknown` | human decides |

## Benchmarks (`lrc-bench`)

Built on ReFrame (CSCS): Slurm support, per-system/partition performance references, perflog history. Our layer adds Lawrencium partitions and accounts (`lrc-xbatch`), exclusion lists, and tests: STREAM (node), OSU pairs (link), LAMMPS LJ pair (existing), app specs such as `ciwe41k`. History replaces the hand-picked "good" reference node. Uses:
- `lrc-exclude recheck` against history;
- the active fabric probe above;
- a segment-start preflight: a 1-2 min all-pairs check inside the job on its own nodes; on a bad node the job adds it to the personal list and requeues itself, before the long run starts.

## Automation (each opt-in, needs approval)

1. Preflight in the segment script: no running job is touched; costs 1-2 min per segment.
2. Suspect layer: nodes with N node-cause SLOWs in M days kept off tagged jobs for a short TTL, cleared by a clean bench.
3. Rebench loop on a mid-run node SLOW: hold next segment, cancel, pair-bench, exclude, release. Only for `peer_action=rebench` jobs.

## Decisions (Fabrice, 2026-12-15)

1. The active fabric probe runs on demand, not on a schedule.
2. Verdicts at both levels: a leaf when the slow jobs cluster on one leaf, else the fabric.
3. During a fabric or leaf verdict, pend_move avoids moving jobs into it.
4. `lrc-bench` is built on ReFrame.
5. Automation order: preflight, then suspect layer, then rebench loop.

## Placement

The cluster runs `topology/tree`; etna leaves hold 3-28 nodes (most 24-28). On 2026-12-15 every running 6-node CIWE job spanned 2-5 leaves, so all of its traffic crossed the top switch; the slowest lr6 replica (r3) spanned 5. SLURM's native `--switches=1@WAIT` keeps a job under one leaf, waiting up to WAIT before relaxing. It is a placement option to A/B with `lrc-bench` (ciwe41k with and without) before any default changes; pend_move must keep it when moving a job.

## Phasing

1. `mdwatch hardware` records leaf and fabric; SLOW events name them.
2. Rolling per-job healthy rate; peer tolerance from replica spread; verdict `cause=` field; fabric verdict scoped to its fabric (passive signal only).
3. `lrc-bench` on ReFrame with node and pair tests; recheck uses history.
4. Preflight; then active fabric probe; then the automation steps approved.
