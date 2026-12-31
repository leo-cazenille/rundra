# v0.1 CLI reference

The supported executable is `rundr`. `--json` may appear before or after every
command. `-h`/`--help` is human-oriented and its formatting is not stable.

## Command surface

| Command | Positional | Options | Semantics |
|---|---|---|---|
| `validate` | `EXPERIMENT` or `CAMPAIGN_FILE` | `--campaign`, `--project-file`, `--json` | Validate experiment or campaign YAML without executing. |
| `plan` | `EXPERIMENT` or `CAMPAIGN_FILE` | launch options, `--campaign`, `--placement`, repeated `--candidate-target`, `--source-root`, `--data-dir`, preparation options, `--execution-strategy`, `--retrieval`, `--workers`, `--task-slots-per-worker`, `--json` | Resolve and inspect execution. Pass the same `--data-dir` as `submit` to exclude an in-tree Run store from the source preview. Ordinary plans are offline; automatic placement performs declared read-only target observations. |
| `targets` | none | `--targets-file`, `--json` | Validate and list configured targets. |
| `doctor` | optional `EXPERIMENT` | launch path overrides, seed selectors for placement, `--placement`, repeated `--candidate-target`, `--connect`, `--offline`, `--local-target-access`, `--prepare-location`, `--scheduler-inventory`, `--scheduler-probe`, `--probe-container TARGET_IMAGE`, `--probe-gpu`, `--probe-timeout`, `--no-write-probe`, `--agent`, `--verify-run-store TOKEN`, `--json` | Audit installation, durable sandbox storage, target access, reversible staging, preparation caches, read-only scheduler inventory, and an optional bounded scheduler submission. |
| `run` | `EXPERIMENT` | plan options plus `--source-root`, `--destination`, `--data-dir`, `--workers`, `--task-slots-per-worker`, `--verbose`, `--progress`, `--progress-interval`, `--json` | Execute synchronously, persist, reconcile, and fetch requested outputs. |
| `wait` | `RUN_ID` or `--last` | `--timeout`, `--poll-interval`, `--query-failure-limit N`, `--notify`, `--notify-file PATH`, `--data-dir`, `--verbose`, `--progress`, `--progress-interval`, `--json` | Reconcile until terminal or a renewable timeout; optionally emit an alert or atomic terminal JSON file. |
| `await` | one or more `RUN_ID` values | `--until all`/`any`, `--timeout`, `--poll-interval`, `--query-failure-limit N`, `--fail-on-run-failure`, `--diagnostics`, `--notify-file PATH`, `--data-dir`, `--json` | Wait silently for an aggregate terminal condition and emit one compact final result. |
| `agent-guide` | none | `--write PATH`, `--check PATH`, `--topic TOPIC`, `--list-topics`, `--json` | Print, install, check, or select bounded portable agent instructions. |
| `help` | optional `COMMAND` | none | List commands and the common workflow, or show one command's detailed arguments and options. |
| `submit` | `EXPERIMENT` | same as `run` | Submit asynchronously when the selected scheduler supports it. |
| `resume` | `RUN_ID`, `CAMPAIGN_ID`, or `--last` | launch paths, `--confirm-tasks`, `--data-dir`, `--json` | Recover an interrupted submission without duplication. |
| `retry` | `RUN_ID` or `CAMPAIGN_ID` | `--failed`, `--launch`, `--target`, `--targets-file`, `--image`, `--confirm-tasks`, `--destination`, `--data-dir`, `--json` | Preview failed Task coordinates and start a linked retry only after confirming the count. |
| `export` | `RUN_ID` or `CAMPAIGN_ID` | `--destination`, `--include-results`, `--include-usage`, `--include-hardware`, `--data-dir`, `--json` | Write a checksummed evidence archive. |
| `resolve-submission` | `RUN_ID` or `--last` | `--not-submitted`, `--confirm RUN_ID`, `--data-dir`, `--json` | Close an unknown submission only after proving no scheduler job exists. |
| `status` | `RUN_ID` or `--last` | `--summary`, `--diagnostics`, `--data-dir`, `--json` | Reconcile scheduler state; `--summary` omits per-Task detail. |
| `tasks` | `RUN_ID` or `--last` | `--offset`, `--limit`, `--data-dir`, `--json` | Return one bounded Task-state page. |
| `artifacts` | `RUN_ID` or `--last` | `--offset`, `--limit`, `--data-dir`, `--json` | Return one bounded persisted-artifact page. |
| `list` | none | `--kind run|campaign|all`, `--offset`, `--limit`, `--include-tasks`, `--data-dir`, `--json` | Page through compact Run and/or campaign summaries. |
| `logs` | `RUN_ID`, `CAMPAIGN_ID`, or `--last` | `--task`, `--launch`, `--preparation`, `--data-dir`, `--json` | Read framework-managed Task or preparation logs. |
| `fetch` | `RUN_ID` or `--last` | `--destination`, repeatable `--task`, `--mode`, `--extract`, `--summary`, progress options, `--data-dir`, `--json` | Retrieve all or selected artifacts idempotently; `--summary` omits the artifact list. |
| `inspect` | `RUN_ID` or `--last` | `--summary`, `--diagnostics`, `--hardware`, `--hardware-offset`, `--data-dir`, `--json` | Return the complete RunRecord, a lifecycle summary, or a diagnostic report. |
| `cancel` | `RUN_ID` or `--last` | `--data-dir`, `--json` | Reconcile and cancel active scheduler work. |
| `purge` | `RUN_ID` or `--last` | `--workspace`, `--confirm RUN_ID`, `--dry-run`, `--data-dir`, `--json` | Preview or delete terminal Run data. |

`--verbose` prints lifecycle details and `--progress` displays a TQDM phase
bar. They may be combined. Both write only to stderr, preserving the final
human or JSON result on stdout.

Submit and Run output distinguish `preparation_scheduler_job_id`, which owns
target-side image/application preparation, from `scientific_scheduler_job_ids`,
which own scientific Tasks. Do not infer that a preparation job ID executed a
scientific Task. For large Runs, use `status --summary --json` and
`inspect --summary --json`, then page individual records with `tasks` and
`artifacts`.

`list` and `inspect` show saved state and the last recorded scheduler
observation. They do not refresh it. The JSON field
`last_scheduler_observation_at` is a timezone-aware timestamp or `null`
when no observation time was saved; human output shows `unknown` in that
case. Use `status` for a fresh scheduler query.

For command examples, retained-input requirements, and archive contents, see
[Retry failed Tasks and export recorded evidence](retry-and-export.md).

## Worker and Task diagnostics

Use `rundr status RUN_ID --diagnostics --json` to refresh Run status and
include diagnostic events. Use `rundr inspect RUN_ID --diagnostics --json`
for a compact report based on the saved Run state. The report may read the
target workspace to retrieve events. Reuse the Run's `--data-dir` when it is
nondefault. `rundr await RUN_ID... --diagnostics --json` retrieves diagnostics
once for the final result. For a campaign, pass a child Run ID to `status` or
`inspect`, or pass the campaign ID to `await` to get reports for all children.

Reports include Task counts, scheduler job IDs, node names, runtime identity,
and framework reason codes. A rejected scratch symlink produces
`SCRATCH_SYMLINK` with the worker's original exit code 72 alongside the
reconciled `BUNDLE_JOURNAL_MISSING` outcome. The report uses fixed framework
messages. Use `rundr logs RUN_ID` for application stdout and stderr.
An older Run can report `not_recorded`, and an inaccessible workspace can
report `unavailable`. These values describe diagnostic availability.

For a Slurm target with an existing Apptainer-compatible image, opt into a
container check inside the scheduler allocation:

```bash
rundr doctor experiment.yaml --profile cluster --scheduler-probe \
  --probe-container /shared/images/my-image.sif --json
```

The experiment selects the partition and resource class. The probe requests one
CPU, 256 MiB, one minute, and one GPU for a GPU experiment. It checks target
workspace access, configured allocation scratch, job UID resolution, image
readability, and `exec --cleanenv` of `/bin/true` with the configured runtime.
Use an image containing `/bin/true`. The result includes the node hostname
when the probe reaches the allocation. Supply an absolute image path on the
target. Plain `--scheduler-probe` retains its workspace and configured CPU
scratch checks.

## Required Task outputs

Experiment YAML v2 adds `outputs.required`. Each entry is a literal path
relative to that Task's output directory, with optional `{seed}` substitution.
Quote paths containing braces in YAML flow lists. `outputs.include` selects
retrieval patterns independently.

```yaml
version: 2
experiment: {name: required-result}
command:
  argv:
    - python3
    - main.py
    - --config
    - "{config}"
    - --seed
    - "{seed}"
    - --output
    - "/workspace/output/results/result-{seed}.json"
resources: {}
outputs:
  include: ["results/**"]
  required: ["results/result-{seed}.json"]
```

After a successful command, Rundra checks that every required path exists as a
regular file in the Task's output tree. The check rejects symlinks and paths
with parent-directory segments. A failed check records
`REQUIRED_OUTPUT_MISSING` and exits with code 86. Application failures keep
their original exit code. Version-1 experiments and version-2 experiments
without required paths retain their existing success criteria.

## Campaigns

Project-v7 named campaigns use `--campaign NAME`; standalone version-1 files
with `kind: campaign` are detected automatically. Campaign assignments are
static and explicit in YAML. Per-Task CLI launch overrides are rejected.

`submit` returns a `campaign_*` ID plus one reserved child Run ID per launch.
The existing `wait`, `await`, `status`, `tasks`, `artifacts`, `logs`, `fetch`,
`inspect`, `resume`, `cancel`, and `purge` commands accept that campaign ID.
Campaign Task selectors use `launch-name/task_NNNNNN`. `logs --launch NAME`
selects preparation or default Task logs for one child. An explicit fetch
destination creates one child destination below it per launch.

Campaign targets must support detached submission. Duplicate logical Tasks are
rejected unless the definition explicitly opts in. Submission policy is
`cancel`, `stop`, or `continue`; unknown scheduler outcomes always stop and
must be recovered with `resume CAMPAIGN_ID`. Manual outcome resolution still
requires the uncertain child Run ID. Purging a campaign cascades to eligible
child Runs and requires `--confirm CAMPAIGN_ID`.

`--placement auto` creates the same static campaign plan from read-only live
target observations. Project-v8 `placements` provide named candidate lists and
utilization/capacity thresholds in `rundra.yaml`; no additional file type is
required. Automatic placement currently requires structured scheduler CPU
inventory and returns a campaign ID even when one target is selected. Its plan
JSON sets `campaign.safety.contacts_targets` and records accepted/rejected
candidates. Submission persists a frozen explicit campaign for recovery.
Progress redraws are deduplicated and throttled to `--progress-interval`
seconds (10 by default), except for phase and terminal updates. Captured
`--json --progress` emits a warning because terminal redraws may inflate agent
transcripts. Agent harnesses should use `await RUN_ID... --json` and block on the
single foreground process rather than wake a model to poll.
`wait --notify-file PATH` writes nothing until a terminal observation, then
atomically replaces a mode-0600 JSON document containing the Run ID, state, and
observation time. A path already owned by another Run and symlinks are rejected.
`await --notify-file PATH` provides the equivalent aggregate signal only after
the selected all/any condition is satisfied.
Worker-pool Tasks remain `QUEUED` while an `afterok` preparation dependency is
pending, even though no bundle journals exist yet. Journal reconciliation is
idempotent across identical canonical and temporary fragments and fails only
for malformed or contradictory Task events. `status` retries one transient
journal transport/read failure. Scheduler queries explicitly classified as
transport-unavailable are retryable too; Slurm remote-command exit code 255 is
classified this way. `wait` and `await` tolerate ten consecutive failed status
snapshots by default; `--query-failure-limit N` changes that positive bound. A
successful snapshot resets the counter. Structural journal errors, malformed
scheduler output, and non-transport scheduler failures are never retried. Status
omits throughput and ETA
until at least 20 Tasks and 10 percent of the Run have completed over a
60-second observation window; heterogeneous Task durations can still make the
resulting estimate noisy.
For synchronous arrays the bar total is six lifecycle units plus the number of
Tasks; scheduler updates show terminal/total, running, queued, failed, and
allocated-node counts.

Bare `doctor` performs reversible local write probes in the effective Run store
and preparation cache. A Codex audit also creates a private Run-store challenge
and returns `ready: false` plus `run_store_durability.verification_argv`. Execute
that argv as a separate command. `--verify-run-store TOKEN` succeeds only when
the challenge survived the command boundary, then writes a private durability
receipt for later audits. A missing challenge identifies transient sandbox
storage; grant persistent access or select a persistent `--data-dir`. With an
experiment doctor also checks the source, config,
and retrieval destination. `--connect` creates and removes a private target
workspace and performs a one-token staging round trip. `--scheduler-probe`
implies connection, submits at most one 1-CPU, 256-MiB, 60-second probe job, and
cancels it on timeout. For a target-v10 Slurm scratch policy, that allocation
also validates the configured CPU variable and performs a reversible scratch
write, durable-workspace copy-back, and cleanup. `--no-write-probe` leaves write capabilities untested and cannot be
combined with `--scheduler-probe`. Doctor JSON version 4 distinguishes `ready`
from complete requested verification and can generate, but never apply, a
Codex permission profile.

`--local-target-access` requires a selected target and audits the target
workspace, target preparation cache, and configured target image-search paths
from the client. Use it for cluster system tests and when an SSH target's
filesystem is also mounted on the client. Shared staging implies this audit;
ordinary rsync targets do not, so remote-only laptops are not required to see
cluster paths locally. A failed required local probe makes `ready` false and
the generated Codex profile includes the missing paths.

New Runs persist the absolute destination resolved by `run` or `submit`.
`fetch` reuses that path when `--destination` is omitted; an explicit fetch
destination always overrides it. Legacy records without persisted retrieval
intent retain their historical derived fallback.

`--seeds START:STOP` is an inclusive integer range. Seed selectors are mutually
exclusive. If no seed is supplied, launch resolution uses a configured seed or
generates and persists one; `--random-seed` forces generation even when a fixed
default exists. `--task` accepts a stable `task_NNNNNN` ID or zero-based
ordinal. Without a selector, `fetch` addresses all Tasks and `logs` requires a
single-Task Run.

Lifecycle commands accepting a Run ID also accept `--last`, which resolves once
to the newest Run in the selected `--data-dir`. Scripts and agents should retain
explicit stable Run IDs; `--last` is intended for interactive use. `purge --last`
still requires `--confirm` with the resolved concrete Run ID.

A config with `_rundr: {version: 1}` may define deterministic YAML dimensions
using `batch_options`, `batch_options_range`, and
`batch_hierarchical_options`. `plan`, `run`, and `submit` expand parameter sets
automatically. `_rundr.seeds` supplies an integer or inclusive range unless a
CLI seed selector overrides it. Sweep plans and Runs use format version 3.

Target configuration version 3 enables constant-memory version-4 planning.
`--execution-strategy auto|multi-array|worker-pool` selects or previews the
target-bounded strategy, while `--retrieval all|manifest|none` records the
intended output policy. Version-4 plan JSON reports the exact TaskSpace count,
a maximum ten-Task preview, scheduler batch or worker counts, target limits,
and confirmation threshold. Planning remains network-free.

The optional target-v3 execution field `max_concurrent_jobs` defaults to 256.
It limits submitted scheduler jobs and array elements, not only simultaneously
running elements. On Slurm, materialized `run` and `submit` operations above
this limit may use a bounded worker array whose elements execute logical Tasks
sequentially, with isolated outputs, per-Task timeouts, and atomic exit
journals. OpenPBS supports compact workers through its own bounded scheduler
arrays but requires `requeue_limit: 0`.

For compact worker-pool execution with at least 1,000 logical Tasks, `run` and
`submit` automatically replace the accepted materialized definition with a
version-4 `CompactRun`. Per-Task scheduler, execution, exit, and retrieval state
lives in `<RUN_ID>.tasks.sqlite3`; the JSON RunRecord contains no Task array or
unbounded Task maps. `status`, `wait`, `await`, `cancel`, `tasks`, and `fetch` use this
sidecar automatically when invoked with the same `--data-dir`.

Compact archive fetch verifies every copied shard checksum and index, then
transactionally records exact per-Task shard coverage in the sidecar. Missing,
duplicate, or outcome-mismatched coverage fails without partial retrieval
success. `--extract` additionally verifies member hashes and materializes
individual files; omit it when analysis can read compact shards directly.

```yaml
execution:
  max_concurrent_jobs: 128
```

Prepared project-v2/v3/v4 operations accept `--prepare-location auto|local|target`,
`--rebuild`, `--rebuild-image`, and `--offline`. `--rebuild` bypasses only the
compiled-application cache; `--rebuild-image` bypasses only the definition-image
cache. `plan` additionally accepts `--source-root` to
describe mutable-working-tree mode; it snapshots nothing and does not probe
caches. On `run` and `submit`, an explicit `--source-root` selects that mode,
while omission uses the recipe's pinned Git commit.

Project schema v3 definition recipes require targets schema v8
`preparation.definition_build` policy. `auto` prefers a client build only when
the target policy authorizes `local`; otherwise it selects a scheduler build
when `target` is authorized. Client builds publish by measured SHA-256 for
remote execution. Forced or automatic target builds run as bounded scheduler
work, not on an SSH controller, and complete before scientific submission
because their SIF digest is not known in advance. `plan --json` reports the
original `requested_location` and policy-derived `selected_location`; this
selection reads configuration only and does not probe caches or the target.

For a prebuilt image recipe without an application `build`, target preparation
uses a framework-owned bound of one CPU, 2 GiB memory, and 15 minutes. This
allows source sealing and verified image resolution to remain scheduler-side
without requiring a synthetic build recipe. Explicit application and definition
builds continue to use their declared resource requests.

Project schema v4 additionally requires `definition.context.include`, a list of
exact safe snapshot-relative files or directories. The definition itself is
always included. Only these inputs identify the definition-image recipe, while
v3 retains whole-source identity for compatibility. Resource-bound changes do
not invalidate an otherwise identical image recipe.

Large Run JSON is bounded. Responses with at least 1,000 materialized Tasks use
format version 5 and return aggregate `task_space`, `tasks`, and worker progress
instead of complete seed, exit-code, or Task-detail arrays. Use paginated
`rundr tasks` for individual state and `rundr inspect` only when the complete
durable record is specifically required.

Launch values resolve in this order: explicit CLI, selected project profile,
project defaults, user defaults, then built-ins. Automatic locations are:

- targets: `~/.config/rundra/targets.yaml`;
- user launch defaults: `~/.config/rundra/config.yaml`;
- adjacent project launch defaults: `rundra.yaml`;
- client RunRecords: `~/.local/share/rundra/runs`.
- omitted destination: `<project-root>/retrieved/<config-stem>`, or the same
  path below the current working directory without project discovery.

See [agent target setup](agent-setup.md) for safe sandbox access to user
configuration, host trust, and SSH-agent authentication.
SSH targets may set an absolute `transport.config_file` and optional
`transport.executable`; these are used consistently by execution, retrieval,
and `doctor`.

`plan` creates no snapshot, retrieval, or RunRecord. Automatic placement derives
preview child destinations from project defaults; `run` and `submit` accept
explicit destination and Run-store overrides. Local `submit` returns
`ASYNC_UNAVAILABLE`; SSH/Slurm, SSH/OpenPBS, and SSH/HTCondor submission persist
scheduler identities before returning so later processes can operate by Run ID.

## Machine output and exits

All programmatically useful commands support the checked versioned
[JSON contracts](schemas/README.md). Versions are operation-specific rather than
one global CLI version. The current maxima are plan v9, RunRecord v7,
status/tasks/logs/inspect v6, target-list and Run-list v2, doctor v3, and await
v1. Consumers must branch on each document's `format_version`; older supported
documents retain their original shape.
JSON goes to stdout with an empty stderr. Human errors go to stderr. Both
renderers consume the same operation result.

| Exit | Meaning |
|---|---|
| 0 | the requested operation completed successfully |
| 1 | CLI usage or an operation failed |
| 2 | synchronous `run` returned a durable failed or cancelled experiment |

Operation success is distinct from scientific success: a successful `status`,
`logs`, `fetch`, or `inspect` may describe a failed Run. Read `ok` first, then
the nested execution and retrieval states.

See [running and managing experiments](usage.md) for executable workflows and
[v0.1 interface stability](stability.md) for compatibility guarantees.

## Target-v6 worker scale

Target configuration version 6 separates conservative defaults from hard
site-owned ceilings:

```yaml
execution:
  max_active_tasks: 320
  max_concurrent_jobs: 8
  worker_pool:
    activation_threshold: 10000
    default_workers: 1
    max_workers: 8
    default_task_slots_per_worker: 1
    max_task_slots_per_worker: 40
    tasks_per_lease: 100
    infrastructure_retry_limit: 2
    requeue_limit: 8
```

Use `--workers N --task-slots-per-worker M` or equivalent project-profile
values to request scale. Requests above a target ceiling fail rather than being
silently clamped. Without a request, target defaults apply; permitting eight
workers therefore does not reserve eight workers by default.

To fill every site-approved CPU slot inside each selected cluster worker, set
`default_task_slots_per_worker` equal to `max_task_slots_per_worker` and retain
a conservative `default_workers`. The packaged local target instead derives its
default slots from the CPU affinity available to the Rundra process, divided by
each logical Task's CPU request.

Project-derived worker scale is bound to the target selected by that project.
When an explicit `--target` selects a different target, Rundra discards project
and profile `workers` and `task_slots_per_worker` values so the selected target's
conservative defaults apply. Pass either option explicitly when cross-target
execution needs a deliberate non-default scale.

Local targets with an execution policy support synchronous materialized worker
pools. Rundra starts at most `workers * task_slots_per_worker` local subprocesses,
also bounded by `max_active_tasks` and `max_concurrent_jobs`, and waits for every
Task before `run` returns. Local `submit` remains unavailable because no durable
external scheduler owns the subprocesses. Local pools materialize Task state and
therefore do not advertise the compact worker-pool capability used for very large
remote Runs.

## Target-v7 worker memory ceiling

Target configuration version 7 optionally limits the aggregate memory of each
worker allocation before scheduler contact:

```yaml
execution:
  max_memory_per_worker: 60GiB
```

Rundra multiplies declared logical Task memory by the effective Task slots per
worker. If the result exceeds this site-owned ceiling, `plan`, `run`, and
`submit` fail with `WORKER_MEMORY_LIMIT_EXCEEDED`. Reduce
`--task-slots-per-worker` or correct the experiment's per-Task memory request;
Rundra does not infer node memory or silently lower either value.

`rundr plan` remains offline and does not probe node topology. Target v6
returns plan format 6 with requested and effective scale, policy ceilings,
worker resources, and scheduler-controlled placement. Operators must configure
limits and defaults from known site policy; Rundra does not infer cores,
exclusive placement, or memory overcommit.

Target v10+ may declare `execution_storage.type: slurm_scratch`. Human plans
show the CPU/GPU variable names, image staging, and per-Task copy-back. JSON
target documents expose the strict `execution_storage` mapping. This is a
site-owned execution contract: Rundra does not invent scratch paths and fails
if the scheduler does not provide a safe writable directory. Run inspection
records the policy under `scheduler_metadata` keys prefixed with
`execution_storage.`; it does not retain the allocation's concrete path.

`rundr targets --json`, `rundr doctor --json`, and plan format 8 or later expose the
selected scheduler's typed capabilities. These include arrays, dependencies,
compact worker pools, scheduler-driven rerun recovery, and probes. Consult
these flags instead of inferring features from a scheduler name. OpenPBS
supports bounded worker pools but requires `requeue_limit: 0`; Slurm supports
scheduler-driven worker reruns.

Target v11 may declare `scheduler.partition_routes` with exact Slurm partition
names, CPU/GPU resource classes, and maximum walltimes. A routed experiment
must declare walltime. `plan` selects the shortest compatible route offline and
reports the effective `native_options.slurm.partition`; undeclared explicit
partitions are rejected rather than treated as overrides.

Target v11 may also select the site-provided name of an Apptainer-compatible
runtime. Use `container: {type: apptainer, executable: singularity}` for sites
that expose Singularity CE instead of the `apptainer` command. The value is one
executable argument, not a command line, and applies consistently to diagnosis,
execution, image acquisition, definition builds, and application compilation.

`doctor --connect --scheduler-inventory --json` queries partition metadata
without submitting a job. It is intended for operator onboarding and route
validation. `--scheduler-probe` remains a separate, explicitly resource-
consuming check.

Use `rundr nodes --target NAME [--node NODE] [--json]` for a
[read-only node resource snapshot](node-inventory.md) on Slurm, OpenPBS,
HTCondor, or local. It reports scheduler CPU counts, logical threads, RAM, and
GPU inventory when available, with pagination via `--limit` and `--offset`.
See [GPU probes and saved hardware evidence](node-inventory.md#check-gpu-hardware-in-an-allocation)
for the separate opt-in allocation and provenance features.

`rundr usage RUN_ID` reads job accounting. `--preparation` selects the
preparation job, and `--tasks` or `--task TASK_ID` reads measurements from
experimental Runs that opted in. See
[Job and Task resource usage](resource-usage.md) for the configuration,
backend limits, and matching MCP tool.

`rundr doctor EXPERIMENT --offline` performs an additional cache-only audit for
preparation. Use `--prepare-location local` to require client caches,
`--prepare-location target --connect` to probe exact target-side cache keys, or
`auto` to audit the effective route. It verifies the exact pinned Git commit
and verified immutable image identity without fetching or pulling. A cold
cache sets `ready` to false and returns an actionable source or image cache
miss; warm the selected cache with one preparation run that omits `--offline`.

## Zero-configuration local launch

Without an adjacent `rundra.yaml`, launch commands conventionally resolve
`config.yaml` beside the experiment, the experiment directory as source root,
the packaged native local target, a generated recorded seed, and
`retrieved/<config-stem>` as destination. Human output labels the effective
config source. CLI, project, and user layers retain precedence over these
built-ins; remote target details are never inferred.
