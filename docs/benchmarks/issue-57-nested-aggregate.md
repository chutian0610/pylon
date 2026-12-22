# Issue #57 nested aggregate materialization timing

- Generated: 2026-12-22T10:40:00+08:00
- Host: macOS arm64
- CPU: Apple M5 Pro
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Build: release
- Workload: 1,000,000 rows; 100,000 groups; one Parquet file; inner `SUM` materialized by an outer aggregate
- Method: one warmup followed by five measured runs per worker count; median reported
- Command: `cargo test -p pylon-exec --release --test exec nested_aggregate_parallel_materialization_timing_evidence -- --ignored --exact --nocapture`

| Revision | Configuration | Median (ms) |
|---|---|---:|
| `16b87df` | 1 worker | 76.079 |
| `16b87df` | 4 workers requested | 76.768 |
| `1bed6a5` | 1 worker | 162.904 |
| `1bed6a5` | 4 workers | 63.306 |

`16b87df` pinned aggregate-barrier workers to one even when four were requested.
The follow-up allows four workers and improves the measured median by 17.5%
relative to the baseline's forced-serial result.

After the `1bed6a5` executor change, representative M3 distributed acceptance
passed with 2 workers at SF1 for Q13 and Q15.
