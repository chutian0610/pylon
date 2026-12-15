## M3 distributed TPC-H baseline (reference, no target)

- Generated: 2026-12-15T05:06:54Z
- Scale factor: 0.01
- Workers: 2
- Builds: debug; runs per query: 1
- Host: macOS-27.2.1-arm64-arm-64bit-Mach-O
- CPU: Apple M5 Pro
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- Checks: Q1-Q22 local vs distributed semantic row match

| Query | Description | Mean (ms) | Median (ms) | Min (ms) | Max (ms) | Samples |
|---|---|---:|---:|---:|---:|---:|
| Q1 | pricing summary report | 44.733 | 44.733 | 44.733 | 44.733 | 1 |
| Q2 | minimum cost supplier | 328.073 | 328.073 | 328.073 | 328.073 | 1 |
| Q3 | shipping priority | 151.890 | 151.890 | 151.890 | 151.890 | 1 |
| Q4 | order priority checking | 81.823 | 81.823 | 81.823 | 81.823 | 1 |
| Q5 | local supplier volume | 251.138 | 251.138 | 251.138 | 251.138 | 1 |
| Q6 | forecasting revenue change | 25.619 | 25.619 | 25.619 | 25.619 | 1 |
| Q7 | volume shipping | 330.604 | 330.604 | 330.604 | 330.604 | 1 |
| Q8 | national market share | 477.494 | 477.494 | 477.494 | 477.494 | 1 |
| Q9 | product type profit measure | 364.179 | 364.179 | 364.179 | 364.179 | 1 |
| Q10 | returned item reporting | 200.864 | 200.864 | 200.864 | 200.864 | 1 |
| Q11 | important stock identification | 145.205 | 145.205 | 145.205 | 145.205 | 1 |
| Q12 | shipping modes and order priority | 148.741 | 148.741 | 148.741 | 148.741 | 1 |
| Q13 | customer distribution | 134.998 | 134.998 | 134.998 | 134.998 | 1 |
| Q14 | promotion effect | 87.462 | 87.462 | 87.462 | 87.462 | 1 |
| Q15 | top supplier | 151.841 | 151.841 | 151.841 | 151.841 | 1 |
| Q16 | parts/supplier relationship | 87.888 | 87.888 | 87.888 | 87.888 | 1 |
| Q17 | small-quantity-order revenue | 146.359 | 146.359 | 146.359 | 146.359 | 1 |
| Q18 | large volume customer | 425.843 | 425.843 | 425.843 | 425.843 | 1 |
| Q19 | discounted revenue | 141.841 | 141.841 | 141.841 | 141.841 | 1 |
| Q20 | potential part promotion | 146.905 | 146.905 | 146.905 | 146.905 | 1 |
| Q21 | identifying supplier problems | 260.504 | 260.504 | 260.504 | 260.504 | 1 |
| Q22 | global sales opportunity | 147.809 | 147.809 | 147.809 | 147.809 | 1 |
