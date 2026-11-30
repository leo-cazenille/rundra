# Resource usage implementation plan

1. Add a read-only scheduler usage port and adapters for Slurm, OpenPBS, and
   HTCondor. Query only saved job references. Keep each observation scoped to
   one scheduler job, avoid summing duplicate job/step data, and label the
   source and meaning of memory and CPU observations.
2. Add `measure_tasks: true` as an optional experiment-v2 setting. Enable
   a GNU Time wrapper at the staged execution boundary for local, materialized,
   and compact Tasks. Publish one bounded sample per completed logical Task
   into shared Run metadata. Missing instrumentation must not block execution.
3. Add paginated `rundr usage` and MCP `get_usage`. Use stored scheduler IDs
   and Task coordinates without submitting jobs or reconciling lifecycle state.
   Document unavailable data, attempts, and accounting retention.
4. Cover backend parsing and command scope with fake transports. Run a
   measured local experiment through the CLI and check output parity with MCP.
   Keep old configuration and public JSON fixtures unchanged by default.
