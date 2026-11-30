# Job and Task resource usage

`rundr usage` reads actual usage for a saved Run. It does not submit a job,
refresh Run state, or add queries to `wait` and `await`.

```bash
rundr usage RUN_ID --json
rundr usage RUN_ID --preparation --json
rundr usage RUN_ID --limit 20 --offset 20 --json
```

Use the same `--data-dir` as submission. For per-target totals, pass a
campaign ID; for individual samples, pass a child Run ID. A compact worker
allocation is reported once, even if it ran many
logical Tasks. MCP `get_usage` exposes the same
[version-1 result](schemas/usage-success-v1.json) and options for the server's
Run store.

| Backend | Running and finished jobs | Memory scope |
| --- | --- | --- |
| Slurm | `sacct` allocation CPU-seconds and elapsed time. For active Runs, `sstat` supplements available accounting with live step samples. | `max_task_rss` is the highest task RSS seen in the reported steps. It is not the peak memory of the whole allocation. |
| OpenPBS | `qstat` live or retained `resources_used`, including CPU time, walltime, and native CPU percent when published. | `job_reported` is PBS's reported memory resource. |
| HTCondor | `condor_q` and `condor_history` job ads. CPU time uses cumulative attempt counters when provided, or the backend's non-cumulative counters otherwise. | `job_peak` is the reported job memory peak. |
| Local | No scheduler accounting. | Enable Task measurement to observe local commands. |

`cpu_seconds` is CPU time, not elapsed seconds. A parallel job can use more
CPU-seconds than seconds of elapsed time. The Slurm live
`average_task_cpu_seconds` is reported only when there is one observed step.
PBS's native CPU percentage can exceed 100. Neither is a node load average.

Metrics not reported by the backend are null. `not_recorded` can mean the
job has not produced an accounting observation or that history has expired.
`unavailable` means Rundra could not read the source. Use the observation
timestamp and source when comparing samples. Ordinary monitoring does not
persist scheduler accounting or bypass the site's accounting policy.

### Campaign reports and retained accounting

```bash
rundr usage CAMPAIGN_ID --json
rundr usage CAMPAIGN_ID --tasks --offset 0 --limit 10 --json
rundr export CAMPAIGN_ID --include-usage --destination evidence.tar.gz
```

Campaign pages contain targets in name order. The default scope counts
scientific scheduler jobs. `--preparation` counts preparation jobs;
`--tasks` counts logical Tasks and requires task measurement at execution.
These scopes overlap: do not add their CPU-hours together. For one seed's
measurement, query its child Run with `--task TASK_ID`.

Compare `measured` and `expected` before comparing targets. If a child
record is unavailable and the job count is unknown, `expected` is null.
`observed_cpu_hours` sums only samples that report CPU time; `cpu_samples`
gives their count. Elapsed time has its own sample count. Memory peaks stay
separate by measurement scope. See the [JSON example](schemas/campaign-usage-success-v1.json).

Use `--include-usage` before the scheduler expires its history. This opt-in
export reads accounting and any enabled Task measurements. It writes timed
pages under `usage/RUN_ID/` and their per-target summary in
`usage/summary.json` inside the checksummed archive. Missing samples remain
missing. A normal export stays local and makes no accounting queries.

## Measure individual Tasks

Add this to an experiment definition:

```yaml
version: 2
measure_tasks: true
```

Keep the existing command, experiment, and resources sections. New Runs of
this experiment measure each Task when the command exits. This includes
Tasks in worker pools; it does not require one scheduler job per seed.

```bash
rundr usage RUN_ID --tasks --json
rundr usage RUN_ID --task task_000003 --json
```

The execution host needs GNU Time at `/usr/bin/time`. Rundra runs the Task
without measurement if the utility or metadata directory is unavailable.
The sample includes wall time, user plus system CPU time, and
`max_process_rss`. The latter is a largest-process measurement, not a sum of
memory across concurrent processes. A container launcher is inside the
measurement boundary. A Task killed before the wrapper can publish a sample
may have no measurements.

Samples live in private Run metadata, separate from scientific outputs. If a
Task executes again, its latest completed sample replaces the previous one.
The reader can report completed Tasks while other Tasks are still running.
Removing the Run's target workspace removes these files. Older Runs that
did not opt in report `not_enabled` for Task usage.
