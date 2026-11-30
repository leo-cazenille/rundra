# Job and Task resource usage

`rundr usage` reads actual usage for a saved Run. It does not submit a job,
refresh Run state, or add queries to `wait` and `await`.

```bash
rundr usage RUN_ID --json
rundr usage RUN_ID --preparation --json
rundr usage RUN_ID --limit 20 --offset 20 --json
```

Use the same `--data-dir` as submission. For a campaign, query each child
Run ID. A compact worker allocation is reported once, even if it ran many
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
timestamp and source when comparing samples. Rundra does not persist scheduler
accounting locally, and the query does not bypass the site's accounting policy.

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
