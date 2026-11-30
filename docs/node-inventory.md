# Node CPU inventory

Use `rundr nodes` to check one configured target before submitting work.
No experiment file or Run ID is needed.

```bash
rundr nodes --target shoal
rundr nodes --target shoal --node shoal3 --json
rundr nodes --target local
```

With a separate targets file, add `--targets-file PATH`. The MCP tool
`list_nodes(target, node=None, limit=50, offset=0)` uses the server's configured
targets file and returns the same [version-1 JSON](schemas/nodes-success-v1.json).
Node filtering matches an inventory name exactly. Pages default to 50 rows and
allow up to 200. Follow `nodes.next_offset` until it is null. Each call takes a
fresh snapshot, so an inventory that changes between pages can move rows.

| Backend | What a row represents | CPU observations |
| --- | --- | --- |
| Slurm | One scheduler node | Configured CPU total, allocated CPUs, idle capacity after effective CPU limits, and logical threads calculated from the advertised topology when complete. |
| OpenPBS | One vnode | Available and assigned `ncpus`, and idle capacity when the counts and vnode state are known. Several vnodes can share a host. |
| HTCondor | One execution machine | Configured and claimed slot capacity, plus idle capacity. Dynamic children are not counted on top of their partitionable parent. Overlapping slot layouts can leave capacities unknown. |
| Local | The client host | OS logical CPU count and the CLI or MCP process's CPU affinity when available. No scheduler idle count. |

Scheduler CPUs are the units the scheduler accounts for. They may differ from
the node's logical-thread count. `cpu_idle` is capacity observed at query time.
Job eligibility still depends on factors such as account, queue, memory, and
resource constraints. `null` means unknown; zero means a known zero.
`availability` is `available`, `unavailable`, or `unknown` and does not imply
that a particular job can start.

The remote query uses the configured connection to the scheduler endpoint. It
does not submit jobs, connect to compute nodes, or write a Run record. It needs
`scontrol` for Slurm, `pbsnodes` with JSON output for OpenPBS, or `condor_status`
with JSON output for HTCondor. Missing inventory support is reported as
`NODE_INVENTORY_UNAVAILABLE`. A failed or malformed query reports
`NODE_INVENTORY_QUERY_FAILED`. A node not present in a successful query
reports `NODE_NOT_FOUND`.

`doctor --scheduler-inventory` still reports partition metadata. Neither
command changes automatic placement or the CPUs requested by a Run.
