# Worker reliability: M1-M3

Scope: existing materialized and compact worker pools. Preserve Run IDs,
CLI flags, Task coordinates, result formats and existing records. No new
submissions, live cluster changes or migration of historical terminal Runs.

1. **M1: reconcile Task evidence.** Share the decision for START, FINISH,
   missing journals, accounting gaps and terminal workers. Persist preparation
   failure/cancellation in compact Task state before closing the Run. Preserve
   recorded terminal outcomes across polls.
2. **M2: wait for publication.** Keep Task completion separate from worker
   completion. Require terminal scheduler evidence from every worker before
   closing a pool, including when a sibling fails. Prevent aggregate repair
   from skipping this check. Preserve ordinary non-pool aggregate repair.
3. **M3: protect scientific results and resources.** Recover completed,
   unsealed work on scheduler restart without rerunning it. Attribute only
   files received for the current fetch. Preserve a single-slot GPU request
   and reject worker shapes the adapters cannot execute.

Validation: exercise interrupted and completed lanes, delayed accounting,
mixed worker outcomes, repeated polls during publication, reused destinations
and resource planning. Run local quality checks and a fixed-seed example.
Leave broad fault injection and opt-in cluster workflows to M7.
