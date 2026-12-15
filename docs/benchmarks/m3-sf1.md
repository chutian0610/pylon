## M3 distributed TPC-H baseline (reference, no target)

- Generated: 2026-12-15T07:35:10Z
- Scale factor: 1
- Workers: 2
- Builds: debug; runs per query: 1
- Host: macOS-27.2.1-arm64-arm-64bit-Mach-O
- CPU: Apple M5 Pro
- Rust: rustc 1.100.1 (20ddd0171 2026-11-25)
- DuckDB: 2.0.1
- Checks: Q1-Q22 local vs distributed vs DuckDB semantic row match; NULL semantics via Q13/Q22; exact join-type and unreachable-worker messages; exchange memory limit is covered by a workspace test
- Acceptance result: Q1-Q22 PASS; worker-unreachable PASS; join-type-error PASS

| Topology | Query | Description | Mean (ms) | Median (ms) | Min (ms) | Max (ms) | Samples |
|---|---|---|---:|---:|---:|---:|---:|
| local | Q1 | pricing summary report | 1761.460 | 1761.460 | 1761.460 | 1761.460 | 1 |
| local | Q2 | minimum cost supplier | 3248.322 | 3248.322 | 3248.322 | 3248.322 | 1 |
| local | Q3 | shipping priority | 3007.771 | 3007.771 | 3007.771 | 3007.771 | 1 |
| local | Q4 | order priority checking | 1015.465 | 1015.465 | 1015.465 | 1015.465 | 1 |
| local | Q5 | local supplier volume | 3158.147 | 3158.147 | 3158.147 | 3158.147 | 1 |
| local | Q6 | forecasting revenue change | 99.117 | 99.117 | 99.117 | 99.117 | 1 |
| local | Q7 | volume shipping | 6883.536 | 6883.536 | 6883.536 | 6883.536 | 1 |
| local | Q8 | national market share | 5016.128 | 5016.128 | 5016.128 | 5016.128 | 1 |
| local | Q9 | product type profit measure | 4701.421 | 4701.421 | 4701.421 | 4701.421 | 1 |
| local | Q10 | returned item reporting | 3511.455 | 3511.455 | 3511.455 | 3511.455 | 1 |
| local | Q11 | important stock identification | 955.448 | 955.448 | 955.448 | 955.448 | 1 |
| local | Q12 | shipping modes and order priority | 1250.075 | 1250.075 | 1250.075 | 1250.075 | 1 |
| local | Q13 | customer distribution | 3107.124 | 3107.124 | 3107.124 | 3107.124 | 1 |
| local | Q14 | promotion effect | 1209.323 | 1209.323 | 1209.323 | 1209.323 | 1 |
| local | Q15 | top supplier | 2018.569 | 2018.569 | 2018.569 | 2018.569 | 1 |
| local | Q16 | parts/supplier relationship | 1214.806 | 1214.806 | 1214.806 | 1214.806 | 1 |
| local | Q17 | small-quantity-order revenue | 4040.653 | 4040.653 | 4040.653 | 4040.653 | 1 |
| local | Q18 | large volume customer | 9009.953 | 9009.953 | 9009.953 | 9009.953 | 1 |
| local | Q19 | discounted revenue | 1236.176 | 1236.176 | 1236.176 | 1236.176 | 1 |
| local | Q20 | potential part promotion | 943.194 | 943.194 | 943.194 | 943.194 | 1 |
| local | Q21 | identifying supplier problems | 5664.597 | 5664.597 | 5664.597 | 5664.597 | 1 |
| local | Q22 | global sales opportunity | 2061.008 | 2061.008 | 2061.008 | 2061.008 | 1 |
| 2W | Q1 | pricing summary report | 1315.099 | 1315.099 | 1315.099 | 1315.099 | 1 |
| 2W | Q2 | minimum cost supplier | 16426.308 | 16426.308 | 16426.308 | 16426.308 | 1 |
| 2W | Q3 | shipping priority | 9407.390 | 9407.390 | 9407.390 | 9407.390 | 1 |
| 2W | Q4 | order priority checking | 3289.495 | 3289.495 | 3289.495 | 3289.495 | 1 |
| 2W | Q5 | local supplier volume | 12201.160 | 12201.160 | 12201.160 | 12201.160 | 1 |
| 2W | Q6 | forecasting revenue change | 186.077 | 186.077 | 186.077 | 186.077 | 1 |
| 2W | Q7 | volume shipping | 15387.553 | 15387.553 | 15387.553 | 15387.553 | 1 |
| 2W | Q8 | national market share | 23327.882 | 23327.882 | 23327.882 | 23327.882 | 1 |
| 2W | Q9 | product type profit measure | 18992.529 | 18992.529 | 18992.529 | 18992.529 | 1 |
| 2W | Q10 | returned item reporting | 11787.108 | 11787.108 | 11787.108 | 11787.108 | 1 |
| 2W | Q11 | important stock identification | 4609.919 | 4609.919 | 4609.919 | 4609.919 | 1 |
| 2W | Q12 | shipping modes and order priority | 4459.896 | 4459.896 | 4459.896 | 4459.896 | 1 |
| 2W | Q13 | customer distribution | 5977.303 | 5977.303 | 5977.303 | 5977.303 | 1 |
| 2W | Q14 | promotion effect | 3429.854 | 3429.854 | 3429.854 | 3429.854 | 1 |
| 2W | Q15 | top supplier | 4570.837 | 4570.837 | 4570.837 | 4570.837 | 1 |
| 2W | Q16 | parts/supplier relationship | 3140.142 | 3140.142 | 3140.142 | 3140.142 | 1 |
| 2W | Q17 | small-quantity-order revenue | 9990.803 | 9990.803 | 9990.803 | 9990.803 | 1 |
| 2W | Q18 | large volume customer | 24865.293 | 24865.293 | 24865.293 | 24865.293 | 1 |
| 2W | Q19 | discounted revenue | 3323.206 | 3323.206 | 3323.206 | 3323.206 | 1 |
| 2W | Q20 | potential part promotion | 2368.937 | 2368.937 | 2368.937 | 2368.937 | 1 |
| 2W | Q21 | identifying supplier problems | 10536.194 | 10536.194 | 10536.194 | 10536.194 | 1 |
| 2W | Q22 | global sales opportunity | 2735.646 | 2735.646 | 2735.646 | 2735.646 | 1 |
