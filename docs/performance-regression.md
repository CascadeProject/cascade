# Performance regression gate

I keep a short, exact-count performance check in CI so an obviously slower or memory-hungry change cannot merge only
because its correctness tests pass. This is a regression guard on a shared CI runner, not a production capacity
benchmark.

The policy lives in `performance/ci-thresholds.json`. The workload produces and consumes exactly 50,000 records with a
512-byte payload, four partitions, two producers, two consumers, LZ4 compression, and periodic flushing. The run writes
atomic JSON evidence and fails when the workload differs from the reviewed profile, the consumed count is not exact,
throughput drops below either floor, acknowledgement latency exceeds its ceiling, heap crosses its ceiling, or the
report is incomplete.

I run the same gate locally with:

```powershell
./sbt.bat "Test / runMain cascade.performance.LoadTest --records 50000 --payload-bytes 512 --partitions 4 --producers 2 --consumers 2 --compression lz4 --report artifacts/performance-regression.json"
node scripts/check-performance-regression.mjs artifacts/performance-regression.json performance/ci-thresholds.json
```

CI archives `artifacts/performance-regression.json` for every run. I review threshold changes like code: a slower result
does not justify weakening the policy without a measured explanation. The gate is deliberately much smaller than the
one-million and ten-million development-host runs, and it does not represent RF=3, synchronous disk durability, TLS,
dedicated hardware, saturation behavior, or a service-level objective.
