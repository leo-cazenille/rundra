# Campaign recovery and placement

Use the original Run store for every command below. Replace `$campaign` with
the recorded campaign ID and `left` with a launch name, not a target alias.

```sh
rundr status "$campaign" --summary --json
rundr wait "$campaign" --query-failure-limit 10 --timeout 300 --json
rundr fetch "$campaign" --task left/task_000000 --mode copy --extract --json
```

A selected fetch validates the complete selector list before the first
transfer. It never fetches a sibling just because that sibling has no
selector. Inside a selected child, an archive may still cover multiple Tasks.
Task pagination counts only launches with observable child Runs.

## Interrupted submission

Keep the parent and child IDs. An unresolved submission is not an empty or
successful campaign. Use `rundr resume "$campaign" --json` with the original
Run store, targets file and launch inputs. Do not start a new campaign.
If Rundra cannot determine whether a scheduler accepted the child submission,
follow the reported child recovery instructions. Never mark a child as
not submitted without independent evidence.

Only one submit, resume, cancel or purge coordinator can act on a campaign
at once. A competing operation reports a store error. Check the original
operation before retrying. Newly submitted campaigns store an assignment
fingerprint in `campaign-plans/` alongside any automatic placement snapshot.
Preserve that directory with the records. The fingerprint covers seed bounds,
effective configuration hashes, experiment contents, target and path choices,
worker settings and fetch mode. It is not a snapshot of source file contents.
Historical campaigns without this file retain structural compatibility checks.

With a stop or cancel policy, a rejected launch leaves following launches
unattempted. Resume does not start them. Use `wait` to observe any already
submitted work. The campaign fails once active children finish. Aggregate
`await` reports an incomplete submission rather than silently waiting on
only a successful subset. Retryable query failures are bounded; waiting
does not cancel the underlying work.

Cancel attempts every submitted child and reports failures by Run ID. Inspect
each failed cancellation. Preview purge with `rundr purge "$campaign" --dry-run`.
Confirmation preflights every eligible child before deletion. This prevents
deletion when another child is still active; it is not a distributed rollback
if a remote filesystem fails during deletion.

## Automatic placement

Review `rundr plan experiment.yaml --seeds 0:99 --placement auto --json`.
Rundra estimates how many complete allocations fit instead of dividing
aggregate idle CPUs by the cost of a single Task. For example, two nodes
with four CPUs free each cannot currently fit one eight-CPU worker.
Slurm estimates use partition membership, effective idle CPUs, configured
minus allocated RAM and, when requested, unallocated scheduler GPU units.
This is not a GPU VRAM measurement. Missing node evidence does not establish
a fit. PBS and HTCondor use their scheduler-specific eligibility rules.

A candidate with insufficient walltime or no usable allocation is rejected.
The final contiguous seed ranges are checked against the observed capacity
and routes. If the split needs a different, unverified allocation, review a
new plan or use an explicit target. Observations are estimates, not reservations;
other jobs can still consume resources before submission.
