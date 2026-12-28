# Reliability follow-up: M4-M7

Continue the [worker reliability plan](worker_reliability_plan.md) without
changing Run IDs, public record formats, scheduler permissions or CLI syntax.

1. **M4: campaign lifecycle.** Serialize submit, resume, cancel and purge across
   processes. Validate policy and logical assignment before a resumed launch.
   Preserve unknown outcomes for recovery, distinguish stopped submissions
   from pending work, preflight destructive operations and scope fetches to
   explicitly selected children.
2. **M5: recovery and retry.** Bound polling failures, including concurrent
   record updates. Use the same limits for campaign waits. Read failed compact
   coordinates without materializing successes. Check retained metadata and
   image identity before retrying and keep child lineage deterministic.
3. **M6: placement.** Check whole worker allocations and partition walltime,
   using scheduler-visible CPU, RAM and GPU capacity on individual nodes.
   Exclude ambiguous candidates and guard the final seed assignment against
   changed routes and requests. Preserve explicit target selection.
4. **M7: failure matrix.** Exercise contention, interrupted submission, invalid
   selectors, transient failures, inconsistent retained state and fragmented
   capacity in normal CI. Extend opt-in Docker Slurm campaign coverage.

Validate with isolated local tests, Ruff, mypy and a repeated fixed-seed
minimal run. Live targets and Docker jobs remain opt-in. The changes do not
replay, cancel or purge historical Runs as a migration.
