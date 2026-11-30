# Query Budget

Query Budget embeds Apache DataFusion and gives concurrent SQL workloads separate memory reservation budgets under a shared ceiling. The demo runs an external sort alongside a short Parquet aggregation and reports the changes in memory pressure, spill volume and wall time.

## Run the demo

Use Rust 1.95.0 through rustup. The repository pins Apache DataFusion 56.0.0 and resolves dependencies from the lockfile.

```sh
cargo run --locked -- demo
cargo run --locked -- demo --rows 300000 --trials 5 --json
cargo test --locked
```

The CLI generates Parquet in an automatically managed temporary directory. It compares two policies under the same 64 MiB global reservation limit. **Shared** gives both groups one common admission limit. **Grouped** adds 16 MiB for the sort and 6 MiB for the short query. The same SQL and disk budgets apply in both policies. The run fails if ordered result fingerprints and row counts differ.

[Observed results and method](docs/benchmark.md)

## How the limits work

The custom DataFusion `MemoryPool` puts group and global counters under one lock. A fallible reservation checks both ceilings before charging either. DataFusion releases the bytes when its native `MemoryReservation` is dropped. Each group's DataFusion runtime also has its own disk manager with a bounded spill directory. The tests abort an active external sort and check that reservations and spill files are reclaimed.

DataFusion also has an infallible accounting path for already materialized batches. External sort uses it briefly during spilling. The demo reports the full peak, the peak after a successful fallible admission, and the count of infallible charges that went over a ceiling. Limits cover tracked DataFusion reservations and spill writes. Process RSS, intervening Arrow buffers and filesystem capacity are outside those counters. This is a local experiment for trusted SQL.

[Third party sources and notices](THIRD_PARTY.md)
