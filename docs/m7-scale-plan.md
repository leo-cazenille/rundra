# M7: large Run performance

Keep the existing CLI, JSON versions, Task identities, scheduler policy and
RunRecord format. Use private, rebuildable SQLite indexes instead of a daemon.
No tests submit scientific work or assume live SSH access.

1. Establish a repeatable local scale benchmark. Measure real compact planning,
   SQLite initialization, full/unchanged/append observations, summary, paging,
   sparse retry, wire bytes, query counts and memory. Use bounded CI cases and
   opt-in larger samples. Distinguish representable Tasks from executed Tasks.
2. Keep the existing worker outcome rules. Verify each journal prefix at the
   target, spool large replies, and commit parsed facts, cursors and changed
   Tasks together. Rebuild on replacement or disappearance, preserve terminal
   evidence and retain the full reader for unsupported targets. Index summary
   counts and failed ordinals. Never materialize the TaskSpace for recovery.
3. Limit independent observations in flight, propagate deadlines, preserve
   launch order, back off on inactivity and transient failures and reset after
   progress. Honor explicit intervals and existing failure limits.
4. Keep current-transfer inventories authoritative. Reuse earlier bytes only
   as rsync comparison data; bound shard coverage and export working sets.
   Check hashes before reuse and coverage before extraction. Do not equate
   an interrupted transfer or an old local file with retrieved output.

Validate with deterministic regression tests, local scale samples, quality
checks and repeated fixed-seed execution. Treat wall times as measurements,
not portable CI pass criteria. M8's broader fault matrix is separate.
