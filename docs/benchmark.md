# Benchmark

On one arm64 macOS 26.6.2 host, five paired trials returned the same ordered row fingerprints in both modes. Grouped admission reduced the batch reservation peak and produced more spill files. Interactive latency was similar in this run.

| Median observed metric | Shared | Grouped |
| --- | ---: | ---: |
| Sort wall time | 980.26 ms | 980.87 ms |
| Interactive wall time | 4.85 ms | 4.90 ms |
| Batch reservations when interactive SQL started | 9.94 MiB | 15.48 MiB |
| Batch peak tracked reservations | 69.38 MiB | 17.75 MiB |
| Batch peak after a successful fallible admission | 63.75 MiB | 15.56 MiB |
| Interactive peak tracked reservations | 0.50 MiB | 0.50 MiB |
| Sort plan spill bytes | 126,081,096 | 131,594,792 |
| Sort plan spill files | 11 | 47 |
| Infallible batch charges over the group ceiling | 46 | 41 |

In all ten measured trials, the sort returned 300,000 rows with checksum `aee315a378a4e9e0`. The aggregation returned eight rows with checksum `76139284227709b4`. Both queries overlapped and left zero tracked reservations and zero live spill bytes or files. See the [full CLI output](observed-run.json).

## Method

```sh
cargo run --locked -- demo --rows 300000 --trials 5 --json
```

- Rust 1.95.0, DataFusion 56.0.0, Cargo's unoptimized development profile. The demo uses three Tokio workers and targets one DataFusion partition per query.
- The fixture has 300,000 rows and occupies 66,041,742 Parquet bytes. The sorter reads and orders the full file by a reproducible key and ID. The interactive request filters early rows and aggregates eight buckets. The queries use the same fixture, SQL and streaming checksum logic in both modes.
- One unmeasured run warms the fixture. The five measured pairs alternate policy order with a fresh runtime and ledger each time. Each pair keeps the global admission limit at 64 MiB and the batch and interactive disk caps at 512 and 32 MiB.
- The short request starts after the harness observes at least 1 MiB of batch reservations, or after the sort finishes or the wait reaches three seconds. The JSON records the observed batch reservations at submission and the overlapping wall time.
- Wall time includes SQL planning, execution and streaming fingerprint calculation. Fingerprints feed the Arrow encoding of each ordered row into Rust's default hasher on the pinned toolchain. Batching does not affect the result. The test checks an identical workload in the same toolchain, where separately comparing every result row would require retaining or re-reading the output.
- Plan spill bytes are the native operator metric summed across the plan. They can count rewritten runs during merge. Live disk bytes and file counts come separately from the native disk manager.

The 64 MiB global and 16 MiB grouped batch ceilings govern fallible admissions. The native external sort can charge an already materialized batch through the infallible reservation path while it spills. The full peaks show that temporary overage. The closest example in the pinned source is the [materialized batch charge in SortExec](https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-plan/src/sorts/sort.rs#L580-L594).

The comparison measures this workload with warm file cache and no CPU isolation. It establishes a resource tradeoff and functional equivalence in the recorded runs. A single fixture and five trials provide limited timing evidence.
