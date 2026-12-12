# Node resource inventory

Use `rundr nodes` to check one configured target before submitting work.
No experiment file or Run ID is needed.

```bash
rundr nodes --target shoal
rundr nodes --target shoal --node shoal3 --json
rundr nodes --target local
```

To list only nodes with known GPU resources, filter the JSON rows. Use
`--limit 200` to see up to 200 nodes in one query:

```bash
rundr nodes --target TARGET --limit 200 --json |
  jq '.nodes.items[] | select((.gpus.total // 0) > 0) |
      {name, availability, gpus, memory_total_bytes, memory_allocated_bytes}'
```

With a separate targets file, add `--targets-file PATH`. The MCP tool
`list_nodes(target, node=None, limit=50, offset=0)` uses the server's configured
targets file and returns the same [version-1 JSON](schemas/nodes-success-v1.json).
Node filtering matches an inventory name exactly. Pages default to 50 rows and
allow up to 200. Follow `nodes.next_offset` until it is null. Each call takes a
fresh snapshot, so an inventory that changes between pages can move rows.

| Backend | What a row represents | CPU observations | RAM and GPUs |
| --- | --- | --- | --- |
| Slurm | One scheduler node | Configured, allocated, and idle CPUs; logical threads from the advertised topology. | Configured RAM, job-allocated RAM, OS-reported free RAM, and GPU GRES by model when advertised. |
| OpenPBS | One vnode | Available and assigned `ncpus` and idle CPUs where known. | Configured and assigned `mem` and `ngpus`. GPU models are not inferred. Several vnodes can share a host. |
| HTCondor | One execution machine | Configured, claimed, and idle slot capacity. | Configured and allocated slot RAM where the layout is unambiguous. Dynamic children are not counted on top of their partitionable parent. GPU inventory is unknown. |
| Local | The client host | OS logical CPUs and process CPU affinity where supported. | OS-reported total and free RAM where supported. These are host values, not cgroup limits. GPU inventory is unknown. |

Scheduler CPUs are the units the scheduler accounts for. They may differ from
the node's logical-thread count. `cpu_idle` is capacity observed at query time.
Job eligibility still depends on factors such as account, queue, memory, and
resource constraints. `null` means unknown; zero means a known zero.
`availability` is `available`, `unavailable`, or `unknown` and does not imply
that a particular job can start.

RAM fields use bytes: `memory_total_bytes`, `memory_allocated_bytes`, and
`memory_free_bytes`. Allocated RAM is scheduler bookkeeping, not how much RAM
jobs currently use. Free RAM is an OS observation, not the amount the scheduler
will grant. It may be absent from older or unavailable nodes.

`gpus` contains `total`, `allocated`, and a `models` list with the same counts
per model. A null model label means the scheduler advertised a generic GPU.
`gpus: null` means Rundra could not determine the inventory; a zero total means
the scheduler reported no GPUs. Slurm counts GPU GRES units, which can include
GPU slices. It reports whole-unit allocations separately from shared GPU
resources such as shards. Rundra does not infer exact VRAM or how many GPUs a
particular job can obtain.

The remote query uses the configured connection to the scheduler endpoint. It
does not submit jobs, connect to compute nodes, or write a Run record. It needs
`scontrol` for Slurm, `pbsnodes` with JSON output for OpenPBS, or `condor_status`
with JSON output for HTCondor. Missing inventory support is reported as
`NODE_INVENTORY_UNAVAILABLE`. A failed or malformed query reports
`NODE_INVENTORY_QUERY_FAILED`. A node not present in a successful query
reports `NODE_NOT_FOUND`.

`doctor --scheduler-inventory` still reports partition metadata. Neither
command changes automatic placement or the CPUs requested by a Run.
