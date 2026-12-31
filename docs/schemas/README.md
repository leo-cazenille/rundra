# Versioned JSON contracts

These checked examples define Rundra's public versioned machine-readable
interfaces. They are concrete contract fixtures, not JSON Schema documents.
Contract tests construct or execute the corresponding operation and compare the
parsed result with each file.

M6.7 freezes these version-1 structures for the v0.1 release. The checked
[`cli-surface-v1.json`](cli-surface-v1.json) fixture separately freezes command,
positional, and option names; their semantics are in the
[CLI reference](../cli-reference.md).

Every CLI document has a `format_version`, an `operation` name, and an `ok`
flag. Schema versions are operation-specific: current maxima are plan v10,
RunRecord v7, status/tasks/logs/inspect v6, doctor v4, target-list and Run-list
v2, and await v1. A successful document contains an operation-specific value;
a failed document contains `error.code`, `error.message`, and
`error.details`. Use fields, not object-key order or human output, as the
interface. Campaign definitions, CampaignRecords, and campaign operation
payloads currently use format version 1; child Runs retain their existing
operation-specific versions.

## Contract inventory

| Operation or document | Checked example | Primary payload |
|---|---|---|
| CLI surface | [`cli-surface-v35.json`](cli-surface-v35.json) | current program, commands, positionals, options |
| MCP launcher surface | [`rundr-mcp-surface-v1.json`](rundr-mcp-surface-v1.json) | stdio and authenticated Streamable HTTP options |
| `validate` | [`validate-success-v1.json`](validate-success-v1.json) | `experiment` |
| `plan` | [`plan-success-v1.json`](plan-success-v1.json) | `plan`, plus launch resolution |
| parameterized `plan` | [`plan-success-v3.json`](plan-success-v3.json) | Task parameter sets and effective-config hashes |
| `targets` | [`targets-success-v2.json`](targets-success-v2.json) | `targets` |
| `run` | [`run-success-v1.json`](run-success-v1.json) | terminal `run`, plus launch resolution |
| `submit` | [`submit-success-v1.json`](submit-success-v1.json) | submitted `run` |
| `status` | [`status-success-v1.json`](status-success-v1.json) | aggregate and Task status |
| `wait` | composed and contract-tested | status, terminal/timeout flags, elapsed duration |
| `await` | composed and contract-tested | bounded aggregate state for one or several Runs |
| `tasks` | composed and contract-tested | bounded v4 Task-state page |
| `artifacts` | composed and contract-tested | bounded persisted-artifact page |
| `list` | [`list-success-v2.json`](list-success-v2.json) | ordered `runs` summaries |
| `logs` | [`logs-success-v1.json`](logs-success-v1.json) | one Task's stdout/stderr and paths |
| `fetch` | [`fetch-success-v1.json`](fetch-success-v1.json) | destination, selected Tasks, artifacts |
| `cancel` | [`cancel-success-v1.json`](cancel-success-v1.json) | reconciled cancellation status |
| `purge` | composed and contract-tested | scope, backend, outcome, paths, receipt |
| `agent-guide` | composed and contract-tested | action, path, canonical Markdown content |
| `inspect` | composed and contract-tested | `record` equal to the RunRecord below |
| operation failure | [`error-v1.json`](error-v1.json) | structured `error` |
| CLI usage failure | [`cli-usage-error-v1.json`](cli-usage-error-v1.json) | `CLI_USAGE_ERROR` |
| persisted state | [`run-record-v1.json`](run-record-v1.json) | one complete unprepared RunRecord |
| campaign persisted state | composed and contract-tested | CampaignRecord v1 with child Run IDs and submission states |
| previous persisted state | [`run-record-v5.json`](run-record-v5.json) | canonical Run kind and retrieval destination |
| previous persisted state | [`run-record-v6.json`](run-record-v6.json) | typed fetch mode and verified preparation identity |
| current routed persisted state | composed and contract-tested | RunRecord v7 with target-owned Slurm routing identity |

Each Run in `list` v2 and the top-level `inspect` response report
`last_scheduler_observation_at`. This is a timezone-aware ISO 8601 timestamp,
or `null` if no observation time was recorded. It applies to the saved state
and does not imply a live query. Full `inspect` still embeds an unchanged
RunRecord.

Plan envelope version 10 adds a top-level `source_snapshot` preview. For a
working-tree source it reports the source root, included file count and logical
bytes, effective exclusions, largest top-level contributors, and whether the
estimate is exact. Acquired Git preparation sources report `null` because a
pure plan does not fetch them. The nested `plan.version` continues to describe
the execution-plan representation independently.

The [v35 CLI surface](cli-surface-v35.json) adds `plan --data-dir` so the
source preview excludes the same in-tree Run store as execution. This does
not create the store or change the plan v10 JSON structure.

The [v30 CLI surface](cli-surface-v30.json) adds `retry` and `export`.

The [v31 CLI surface](cli-surface-v31.json) adds `nodes`. Both that command
and MCP `list_nodes` return the [node inventory v1](nodes-success-v1.json)
document. Its `nodes` object contains the observation time and a page of
node rows. The additive RAM fields use bytes and separate configured,
scheduler-allocated, and OS-free memory. GPU inventory is an object containing
`total`, `allocated`, and `models` with per-model counts. Unknown values are
`null`; zero is a known zero. See [Node inventory](../node-inventory.md).

The [v34 CLI surface](cli-surface-v34.json) adds the opt-in GPU probe and
hardware evidence flags. Doctor v4 can include partition `gres_groups` and
`gpu_probe` v1. The latter reports the partition, node, stage, host and
container observations, and a nullable device match flag. Inspect's optional
`hardware` page v1 has an offset, limit, total, next offset, and one item per
selected Task. An observation contains a node, time, GPU scope, and device
model, VRAM bytes, and driver fields. These fields are additive; the embedded
RunRecord is unchanged.

The [v32 CLI surface](cli-surface-v32.json) adds `usage`. The command and
MCP `get_usage` both return [usage v1](usage-success-v1.json). It separates
job, preparation, and Task scopes and uses null for unavailable metrics.
Their version-1 result documents contain `retry` or `export` respectively.
See the checked [retry preview](retry-preview-v1.json) and
[export result](export-success-v1.json).
A retry preview has null `run_id` and `state` and up to 50 coordinate mappings.
A confirmed retry includes the child Run ID and execution state. The export
document includes the selector, destination, Run and included result file
counts, and archive SHA-256. Its `manifest.json` version 1 includes `run_ids`,
nullable `campaign`, `results_included`, and a `files` map keyed by archive member
name. Each entry has `size_bytes` and `sha256`. See the
[retry and export guide](../retry-and-export.md) for retained-input rules.

The [v29 CLI surface](cli-surface-v29.json) adds
`doctor --probe-container TARGET_IMAGE` and `--diagnostics` for `inspect`,
`status`, and `await`. The optional [diagnostics v1 report](run-diagnostics-v1.json)
appears under `diagnostics` at the top level of `inspect` and `status`, or in
each `await.runs` item. An `inspect` report takes the place of `record`.
Reports contain up to eight events, 16 nodes, and 16 scheduler job IDs.
The independently versioned report is absent from existing invocations.
The optional `doctor.container_probe` v1 object contains `partition` and `node`
(nullable strings) and `stage` (`not_started`, `scratch`, `account`, `image`,
`container`, or `complete`).

Experiment YAML v2 adds optional `outputs.required`. A plan for an experiment
that declares required outputs includes `plan.required_outputs` as a list of
path templates. Its persisted `experiment` object has `version: 2` and a
`required_outputs` list, which is empty when the experiment omits the option.
The experiment v1 object and prior RunRecord envelopes retain their fields.

Project-managed preparation uses format version 2. Version-2 plans and
RunRecords add preparation source, image, build, cache, output-hash, and log
metadata; version-1 documents do not gain optional fields. The CLI option
surface introduced for preparation is frozen in
[`cli-surface-v2.json`](cli-surface-v2.json), while the v1 fixture remains as
the historical contract.

The version-3 CLI surface added the original non-mutating `doctor` diagnostic.
Doctor JSON version 2 expands it into a bootstrap and sandbox capability audit
with typed requirements, verification coverage, reversible-probe results, and
generated remediation. It reports credential paths when OpenSSH requires them
but never reads credential contents into output.
The representative contract is [`doctor-success-v2.json`](doctor-success-v2.json).
The expanded command options are frozen in
[`cli-surface-v13.json`](cli-surface-v13.json); versions 11 and 12 remain historical.
Doctor version 4 adds structured cross-command Run-store durability status and
a verification argv for agent sandboxes. Its challenge token is short-lived
diagnostic state, not a credential or a persisted Run field.

Version-3 parameterized documents add a `parameter_set` object to each Task,
permit a seed to recur in different parameter sets, and stage a distinct
effective config per Task. Lifecycle envelopes retain version 3 when operating
on such a Run. Version-1 and version-2 documents do not silently gain these
fields.

`inspect` deliberately embeds `run-record-v1.json` unchanged beneath `record`.
Keeping one RunRecord fixture avoids two copies of the durable schema drifting.

Version-4 plans replace complete Task arrays with a compact arithmetic seed
range, parameter-set count, exact product, and bounded preview. Version-4
RunRecords identify the sparse SQLite task-state sidecar and record execution
and retrieval strategies. The `tasks` operation returns at most 1,000
individually identified states per request. Older documents do not gain
version-4 fields.

RunRecord version 5 introduced the canonical durable shape for all Runs.
It adds an explicit `run_kind`, mandatory absolute `retrieval_destination`,
nullable preparation, and nullable compact-state fields. Materialized tasks
always include a nullable `parameter_set`. This decouples durable schema
evolution from plan, preparation, sweep, and compact-execution versions.

Accepted compact worker-pool Runs at or above 1,000 Tasks use the compact Run
kind and Task-state sidecar automatically. The Run store permits only a
validated one-way conversion from historical materialized records:
Run identity, target, experiment, source/provenance, Task IDs, seed order, and
current lifecycle state must remain identical. Scheduler manifest and recovery
receipt generation are still transiently materialized and are not part of the
v4 RunRecord.

Version-5 large-Run CLI envelopes bound serialized materialized state at the
public interface. They provide TaskSpace identities, aggregate counts, worker
activity, throughput, and ETA when measured. Existing v1-v4 durable RunRecords
remain unchanged; this envelope version does not claim that a historical
materialized record has been migrated to compact persistence.

RunRecord version 6 makes `fetch_mode` a typed durable field and separates a
definition image's deterministic recipe key from its measured SIF SHA-256.
Pending target definition builds leave `container_digest` and `image_sha256`
unavailable; successful preparation records the verified equal digest in both.
Readers continue accepting versions 1 through 6 without rewriting them.

RunRecord version 7 and plan version 9 preserve target-owned Slurm partition
routing. Routed experiments record the selected partition and route identity
without changing the portable experiment resource model. Version 7 otherwise
retains the version-6 fetch and verified-preparation fields.

For shell pipelines, use an available JSON parser rather than matching text:

```bash
uv run rundr plan examples/minimal/experiment.yaml --seed 17 --json \
  | python3 -m json.tool
```

`--json` may instead appear before the command. Machine-readable usage and
operation failures write JSON to stdout, leave stderr empty, and exit 1.
Successful operations exit 0. Only synchronous `run` uses exit 2 after it has
successfully returned a durable failed or cancelled experiment result.

The version-6 CLI surface adds `purge`. Purge results use operation format
version 1 and strict receipt version 1. An inspected Run with purge history uses
inspect format version 5 and adds a `retention` sibling without changing the
embedded RunRecord. Inspecting an unpurged Run remains unchanged.

## RunRecord and lifecycle semantics

[`run-record-v1.json`](run-record-v1.json) is a complete checked persisted
RunRecord. Unlike a CLI envelope, it is durable state rather than an operation
result. Optional unavailable provenance uses JSON `null` or an empty collection;
values are never inferred while loading. Computation state is stored in
`run.state`, while result-transfer state is stored independently in
`run.retrieval_state` and `task_retrieval_states`.

The example demonstrates its artifact manifest, scheduler reference,
timestamps, Task exit code, successful retrieval, and optional bounded Git
provenance. Immutable scalar `scheduler_metadata` can retain available
accounting source, allocated-node, accounting-delay, and normalized log paths.

The same version-1 fields represent ordered multi-Task Runs. Every `run.tasks`
entry carries its stable ordinal ID, explicit seed, effective config, resources,
and state. `task_exit_codes`, `task_scheduler_ids`, `task_native_states`,
`task_retrieval_states`, and Task-specific artifacts refer back to those IDs.
`task_array_mapping` records the explicit Task ID, seed, and contiguous
zero-based array index; native job IDs are stored separately and never inferred
at the planning boundary.

The `launch` sibling in checked `plan` and `run` results records the selected
profile, every launch value consumed by the operation, and each value's
resolution source. A generated seed is therefore concrete and replayable.

## Compatibility rules

The CLI JSON renderer and human renderer consume the same typed operation
result. Consumers should require the supported `format_version`, branch on
`ok`, and tolerate additive fields within version 1. Removing a documented
field, changing its meaning, or changing its type requires a new format
version.

Persisted RunRecords are stricter than CLI results: they reject unknown fields,
credential-bearing field names, and unsupported format versions rather than
silently reinterpreting them. Older version-1 records may omit documented
additive fields such as `task_array_mapping`; loading supplies the version-1
empty/default meaning described above.
The version-20 CLI surface adds the cache-only `--offline` audit to `doctor`.
Version 19 remains available as the preceding public surface contract.

The version-21 CLI surface adds `doctor --prepare-location`; plan v8, doctor
v3, and targets v2 expose derived scheduler capabilities. Version 22 adds the
aggregate `await` command, and version 23 adds read-only
`doctor --scheduler-inventory`.

Version 26 adds bounded `--summary` output to `status`, `inspect`, and `fetch`,
plus the paginated `artifacts` operation. Additive lifecycle fields distinguish
preparation scheduler identity from scientific scheduler identities and retain
the total artifact count when fetch detail is omitted.

Scheduler capability fields are added only to those new versions. Older plan,
doctor, and target-list documents retain their previous shapes.
