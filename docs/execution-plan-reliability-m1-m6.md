# Reliability milestones M1 through M6

Preserve CLI arguments, existing Run IDs, public configuration and historical
records. Prefer an explicit unknown outcome to a second scheduler submission.
Each milestone includes focused regression coverage.

1. Classify lost transport replies as uncertain in Slurm, PBS and HTCondor;
   preserve rejection for actual scheduler errors and pre-dispatch failures.
2. Reopen the compact Task sidecar from the receipt root on resume and operator
   resolution. Never discard durable acceptance. Replay interrupted resolutions.
3. Distinguish an undispatched campaign reservation from an unknown attempt.
   Record preparation separately from scientific submission and expose stranded
   preparation IDs for explicit cancellation. Never submit jobs during Run resume.
4. Isolate in-tree Run stores during preview, preparation and staging. Check
   image identity and verify copied bytes before publishing cache receipts.
5. Verify shard coverage per ingestion transaction. Export partial campaign
   evidence without concealing missing records for submitted children.
6. Bound SSH polling, probe independent placement candidates concurrently,
   preserve deterministic decisions and expose nonzero Slurm signals.

Run the local quality workflow after the milestones. Use fake schedulers and
local fixtures, not a live cluster. Keep scaling changes and the broader
fault-injection matrix separate. Old image receipts should fall back to
measurement; no bulk migration of existing stores is required.
