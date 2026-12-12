# Diagnose a Run before taking action

```bash
rundr status RUN_ID --diagnostics --json
rundr await RUN_ID --diagnostics --json
```

Use the same Run store as at submission. In diagnostics, `explanation.stage`
distinguishes a preparation dependency from a scheduler queue, execution,
or a terminal outcome. The timestamp is labeled with its source. For an
older Run without a scheduler observation time, Rundra can show when it was
submitted or started without claiming that the scheduler was reachable then.

If a preparation job times out, use the suggested
`rundr logs RUN_ID --preparation`. Its dependent scientific jobs could not
start. If a status query loses its connection, the error instead carries
`stage: observation_unavailable`, the last recorded state, and the next
command. Reattach to the same Run ID after connectivity returns. Do not
submit a replacement based on a failed observation.

Use `rundr list` or `rundr inspect RUN_ID` to see the last recorded
scheduler observation when the scheduler is unreachable. These commands do
not refresh the scheduler state. An old `RUNNING` observation does not say
whether the Run is still active, and `unknown` means no observation time
was stored. Usage measurements and output files alone do not establish the
Run's terminal outcome.

### What an image check proves

For a prepared experiment, inspect `plan.preparation.image_selection` in
`plan --json`. The candidate templates show the search order without
accessing the registry or the cluster. `registry_fallback: true` means a
pull is permitted if no matching file exists; it does not mean the image is
missing. An unpinned recipe trusts only an existing file and never falls
back to a pull.

Run `doctor EXPERIMENT --connect` with the same profile, project file and
source options as submission. For prebuilt images, the `image_selection`
check reports the client or target login host where the file was checked.
Target preparation checks its own cache and named search directories.
Client preparation also searches the project directory. A named file must
match the configured digest when pinned. An unpinned file gets a warning
and a measured digest, not a claim of verified identity.

A file visible over SSH may still be absent in an allocation. To exercise
an existing SIF on a compute node, request a bounded allocation explicitly:

```bash
rundr doctor EXPERIMENT --profile PROFILE --connect --scheduler-probe \
  --probe-container /absolute/target/path/to/existing.sif
```

The probe exercises that path on the allocated node. It neither builds an
image nor guarantees that every other node mounts the same filesystem.

### What placement can prove

Keep using `--placement auto` or the existing project policy. Inspect the
accepted and rejected targets in the plan. Slurm uses its partition
inventory. For single-node CPU allocations, OpenPBS checks the requested or
server-default execution queue, server and queue headroom, and whether the
allocation fits a vnode's available CPU and memory. A routing queue or an
account limit the client cannot evaluate is a reason to skip the target.

For HTCondor, Rundra considers fresh idle slot advertisements with an
unconditional match. It checks CPU and memory, excludes dynamic children of
partitionable slots, and declines job-dependent match expressions and native
accounting constraints it cannot evaluate. These conservative checks can
skip a site where an explicit submission would succeed. Use an explicit
target when you know the site's policy.

Placement estimates are observations, not reservations. The scheduler still
decides admission and start time. Resuming a campaign uses its saved
assignments even if the cluster has since become idle.
