# Agent instructions

mdwatch is a SLURM job event watcher with hooks, written in Python: `bin/mdwatch` is a small shell shim that runs the package in `src/mdwatch`. `examples/` holds hook scripts, `tests/py/` the unit tests and `tests/run.sh` the integration tests of the CLI against fake SLURM clients (`tests/fakebin.sh`). The README documents every command, event, per-job option and setting.

## Before saying a change is done

```bash
.venv/bin/pytest -q && .venv/bin/ruff check src tests/py && tests/run.sh
```

All three must pass (CI runs the same, plus shellcheck on the shell files). A new event, option or setting gets a test, a line in the README table and in the usage text in `src/mdwatch/cli.py`; bump `__version__` for user-visible changes.

## Rules that are easy to miss

- Runtime dependencies stay Python >= 3.12 stdlib, the SLURM client tools and coreutils: no third-party packages, no root.
- The journal (`journal/*.ndjson`) and event-file formats (`events/`), the hook environment (`MDWATCH_HOME`, `MDWATCH_EVENT_FILE`, the `[hook_env]` table) and the arguments and exit codes of `wait` are contracts that agents and hooks depend on: add fields, never rename, remove or reorder them.
- `squeue` fields are `|`-separated with the free-text job comment last; add new fields before it and update the fixtures in `tests/run.sh` and the format line in `tests/fakebin.sh`.
- Hooks run detached with a timeout; nothing in a poll may block on a hook, the network or a slow filesystem.
- Site notes (Lawrencium) stay in the README's site section; the tool itself is site-independent.
- Deployments (e.g. `/global/home/groups/nano/share/mdwatch-py`) are never edited in place; they follow `main` by fast-forward.
