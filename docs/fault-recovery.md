# Recovery after a lost client

Keep the original Run or campaign ID and use the same persistent `--data-dir`
for every command. A timeout, disconnected client or missing job ID is not a
scheduler rejection. **Do not submit a replacement while the outcome is unknown.**

## What to do

| Interrupted operation | Next step |
| --- | --- |
| `submit` or the submission part of `run` | `rundr resume RUN_ID --json`. A durable receipt recovers the original job. For compact workers, the task database may already contain the scheduler IDs even if the receipt was not finalized. |
| Campaign submission | Resume the original campaign using the same frozen launch plan. Do not start a fresh placement. A reserved, undispatched child and a child with uncertain dispatch need different handling. |
| Waiting or monitoring | Reattach with `rundr await RUN_ID --json` or `rundr wait RUN_ID --progress`. A failed query does not cancel the workers. |
| Cancellation | Query `rundr status RUN_ID --summary --json` first. If the submission was interrupted, use `resume` before deciding whether cancellation is still needed. |
| Fetch | Check the retrieval state, not just the presence of files. Repeat `rundr fetch RUN_ID --mode copy --extract --summary --json` for materialized worker results. Keep incomplete copies out of analysis. |
| Retry | Inspect the original and child IDs and the retry lineage first. A confirmed retry creates a new Run; it is not a way to reattach. |
| Export | Check whether the destination archive was published. Export does not overwrite an existing destination. |
| Purge | Repeat the dry run for the same scope. Confirm only the original ID and scope if deletion is still intended. Do not escalate output cleanup to workspace removal. |

If `resume` reports `PREPARATION_ONLY`, inspect the independent builder job.
Use `rundr cancel RUN_ID` to close it if appropriate. Rundra refuses to report
a successful cancellation based only on missing scientific job IDs. It
checks again under the submission lock and preserves outstanding submission
evidence. A builder cancellation still in progress is not confirmation.

If `resume` reports an unknown outcome or a missing or invalid receipt, keep
the records intact. Ask the scheduler operator to locate the original job.
Do not declare non-submission just because a queue query returned nothing.
Use `resolve-submission` only for a supported unresolved receipt, after
independent confirmation that no job was submitted.

## Reproduce the failure matrix

The default quality suite includes `tests/faults`. Run it in isolation with:

```sh
uv run pytest -q tests/faults
RUNDRA_FAULT_SEEDS=128 uv run pytest -q tests/faults/test_journal_sequences.py
RUNDRA_FAULT_SEEDS=128 uv run pytest -q 'tests/faults/test_journal_sequences.py::test_reordered_repeated_and_interrupted_observations[37]'
```

The journal test uses four seeds by default. The count is bounded to 1-256.
The weekly and manually dispatched **Recovery stress** workflow uses 128.
The pytest case ID is the random seed, not a timing-dependent iteration number.

- Disposable clients exit at named boundaries without unwinding locks. Tests
  require the expected exit code and checkpoint, reopen the store, and compare
  durable identities against a separate simulated scheduler log.
- Generated worker scripts run locally. A missing finish event may permit a
  retry within budget, so payloads should tolerate repeated side effects. An
  existing finish event prevents rerunning the payload just to seal an archive.
- Journal cases replay duplicate, delayed, conflicting and truncated events.
  They compare per-task outcomes and counts with the original payload codes.
  Concurrent writers race from the same snapshot rather than using sleeps.
- Storage faults cover both sides of atomic replacement, malformed receipts,
  an aborted SQLite transaction, partial coverage and damaged archive copies.

The opt-in Docker Slurm suite also interrupts a real SSH/Slurm submission after
the compact receipt is durable. It resumes twice and checks the original
scheduler identity, completion and extracted results. Use the existing Docker
Slurm workflow on a suitable runner. No production fault flag, remote account
or live cluster is needed for the default tests.

These tests cover process loss and selected I/O failures. They do not emulate
power loss, prove filesystem durability on a specific site, or guarantee
exactly-once execution of a payload interrupted before its finish event.
