## M2 distributed latency baseline (reference, no target)

- Generated: 2026-12-07T08:17:04Z
- Scale factor: 0.0001
- Workers: 2
- Builds: debug; runs: 3; warmups: 1
- Host: macOS-27.2.1-arm64-arm-64bit-Mach-O
- CPU: Apple M5 Pro
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)

| Topology | Query | Mean (ms) | Median (ms) | Min (ms) | Max (ms) | Samples |
|---|---|---:|---:|---:|---:|---:|
| 2W | group-by | 45.132 | 45.979 | 43.110 | 46.306 | 3 |
