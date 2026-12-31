# M8: systematic fault injection and recovery

Scope: existing Run and campaign lifecycles, not a second retry engine.
No new scheduler, daemon, schema, runtime fault flag or automatic resubmission.

1. Exercise submission before intent, during dispatch, after scheduler
   acceptance, after a durable identity and during Run publication. Keep the
   builder and science boundaries separate. Require evidence before
   cancelling a Run without a scientific job ID. A candidate job ID that
   has not reached durable storage is not a receipt.
2. Interrupt ordinary clients without unwinding their operation locks.
   Reopen the same directory for wait, await, cancel, fetch, retry,
   export, purge and campaign recovery. Check identities and actual side
   effects, not just status strings. Never retry a whole campaign.
3. Exercise worker termination, journal replacement, delayed observations,
   storage write failures, corrupt shards and competing readers/writers.
   Include reproducible seeded event sequences and compare to an
   independent outcome model. Terminal outcomes cannot regress.
4. Run small deterministic cases in the existing pytest quality gate.
   Add a bounded Docker SSH/Slurm case to the existing opt-in system suite
   and a scheduled larger seeded matrix. Keep all injection in the tests.
   No live endpoint is required or selected by the local suite.

Acceptance: unknown dispatch never becomes permission to submit or to
report cancellation. Accepted identities survive recovery; no completed
Task is rerun to publish results. Bad or interrupted transfers cannot
promote retrieval. An aborted transaction preserves prior durable state.
Every crash test must prove it reached its specified checkpoint and must
have a timeout. Record commands, limitations and operator guidance.
