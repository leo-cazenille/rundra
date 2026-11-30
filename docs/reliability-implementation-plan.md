# Run reliability and campaign accounting

Keep existing Run IDs, campaign assignments, default launch commands and
unprepared-plan JSON intact. No daemon, automatic resubmission or extra site
configuration file is needed.

1. Attach a bounded explanation to Run diagnostics. Distinguish a recorded
   preparation failure from a failed observation of work that may still run.
   Only report observation times for which the client has evidence.
2. Use one candidate order for prebuilt images. An offline plan predicts;
   doctor states where verification happened; submission checks the file it
   will actually use. A compute-node probe remains an explicit allocation.
3. Exercise loss of the monitoring connection, loss of submission acknowledgement,
   and an image missing in an allocation. Measure the number of journal reads
   and bytes returned for a synthetic 10,000-Task workload.
4. Aggregate accounting from child Runs without double-counting worker jobs.
   Preserve missing measurements, memory scope and acquisition time. Include
   accounting in an evidence archive only on request.
5. Extend one-shot placement to additional schedulers only when there is
   evidence of usable capacity. Skip ambiguous targets; never infer eligibility
   from installed CPU counts or change saved assignments on resume.

Validation uses fake transports and schedulers, local execution, CLI contract
fixtures, formatting, lint and type checks. Live sites are not test fixtures.
