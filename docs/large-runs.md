# Monitoring and retrieving large Runs

The existing commands and Run IDs work across the upgrade. No daemon,
new project key or migration command is required. Back up or move the
Run store as a unit (including the SQLite Task sidecars), never just the
Run JSON file.

## Polling

Use `rundr status RUN_ID --summary --json` for current counts,
`rundr inspect RUN_ID --summary --json` for the saved record and
`rundr tasks RUN_ID --offset 0 --limit 100 --json` for individual Tasks.
For an unattended campaign, use `rundr await CAMPAIGN_ID --json`.

With compact worker pools the first observation indexes the current
journals in the existing SQLite sidecar. Unchanged observations reuse
worker assignments and counts. A verified append reconciles just the
Tasks it touches; a worker state change can require updating all of its
unfinished Tasks. Final Task outcomes do not replace the worker's own
completion signal. A replacement, truncation or transition from lane to
aggregate journals can require a full replay. A transport without delta
support continues to use the full snapshot path.

The target still hashes the prefix to detect replacements. One delta
request handles small updates across lanes; larger replies use bounded
ranges checked against the observed journal. Temporary space for new
journal bytes is needed on the client. Cursor, event, Task and count
updates commit together. Malformed or conflicting events fail the poll;
they are not successes. On a transient failure keep the same Run ID
and data directory. Never submit another Run as a polling workaround.

CLI `wait` and `await` start with the usual 2 and 15 second intervals.
Two consecutive unchanged observations double the delay, up to 30
seconds. Progress resets it. Consecutive transient failures use a
separate backoff up to 60 seconds; failure limits and timeouts still
apply. Use e.g. `rundr wait RUN_ID --poll-interval 2` for fixed timing.
The attached compact `run` path also backs off. Campaign status and
multi-Run await can observe up to four independent children at once.
Results stay in request order. Submission and cancellation are not
parallelized by this change.

## Interrupted retrieval

Repeat the same command with the same destination, for example:

```sh
rundr fetch "$id" --mode copy --extract --destination "$dest" --summary --json
```

For a single Task, add `--task 42`. If a verified Task-to-shard mapping
already exists for every selected Task, only those archives and their
checksums are requested for output. Otherwise Rundra discovers the
shards normally. A previous download is not proof of present coverage.
Each archive needs its checksum and each Task needs a matching outcome.
Rundra checks for duplicate coverage before extraction. It verifies
existing sealed member contents before skipping a rewrite.

For rsync copy retrieval a previous destination serves as a checksum
basis. A private `.rundra-partial-*` directory can retain interrupted
flat shard transfers outside output. Keep it to resume; remove it only
when no fetch is active if you prefer a fresh transfer. No local-only
file is evidence of a newly received artifact. Allow space for the
incoming tree, temporary coverage index and extracted results.
Other staging backends do not promise byte-range resume.

## Resource limits and measurements

Compact planning and pages do not enumerate the seed range. Initial
submission and reconciliation still need disk proportional to Task and
event counts. Failed-Task retry allocates the selected failures. Fetch
processes one bounded shard index at a time using a temporary SQLite
coverage table; ordinary results and explicit extraction still record
individual artifacts. Export processes one Run at a time and spools
indexes and the archive catalog to disk, not a second list of all
results. Full records, explicitly requested details and single large
indexes still have a cost. Prefer manifests when individual files are
not needed.

Run the local synthetic workload without a cluster or registry:

```sh
uv run python tools/benchmark_scale.py --tasks 1000 10000
uv run python tools/benchmark_scale.py --tasks 100000
```

The benchmark uses a simulated scheduler and real journal commands
and SQLite. Compare initial, unchanged, single-append and terminal
observations separately. Timings and peak memory are machine dependent;
the fast path is intended to limit bytes, state updates and remote calls,
not guarantee a particular wall time. Planning-only sizes do not imply
that a Run of that size was executed.
