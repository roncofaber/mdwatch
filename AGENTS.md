# Agent instructions

mdwatch is one bash script, `bin/mdwatch`, a SLURM job event watcher with hooks; `examples/` holds hook scripts and `tests/` the scenario tests against fake SLURM clients (`tests/fakebin.sh`). The README documents every command, event, per-job option and setting.

## Before saying a change is done

```bash
tests/run.sh && shellcheck -S warning bin/mdwatch examples/*.sh tests/*.sh probes/*
```

Both must pass (CI runs the same). A new event, option or setting gets a scenario test, a line in the README table and in the usage header of `bin/mdwatch`; bump `VERSION` for user-visible changes.

## Rules that are easy to miss

- Runtime dependencies stay bash, the SLURM client tools, python3 3.6+ and coreutils: no new tools, no root, no daemon.
- `squeue` fields are `|`-separated with the free-text job comment last; add new fields before it and update the fixtures in `tests/run.sh` and the format line in `tests/fakebin.sh`.
- `known_jobs` is read by older versions after a downgrade and by newer ones after an upgrade: only append fields, never reorder them.
- Hooks run detached with a timeout; nothing in a poll may block on a hook, the network or a slow filesystem.
- Site notes (Lawrencium) stay in the README's site section; the tool itself is site-independent.
- Deployments (e.g. `/global/home/groups/nano/share/mdwatch`) are never edited in place; the 0.x deployment follows branch `v0` by fast-forward, and `main` becomes the Python 1.0 line.
