# TPC-H Q3 canonical deterministic tie-break

决策：`scripts/tpch_queries.py` 中的 canonical TPC-H Q3 SQL 有意扩展标准 Q3 的
排序契约，在标准排序键 `revenue DESC, o_orderdate, o_shippriority` 后追加
final `l_orderkey`。标准 Q3 只要求返回前 10 行，但不提供最后的 order-key
全序。当 revenue、order date 和 ship priority 完全相同时，不同 engine 可能选择
不同的 `l_orderkey` 子集来填充 LIMIT 边界，输出顺序也不稳定。追加 final
`l_orderkey` 后，相同输入下 Pylon 和
DuckDB 的 top-10 选集与输出顺序都可复现。

这是一个明确的 canonicality trade-off：Q3 对拍基准使用的是 Pylon canonical
contract，不是 strict TPC-H conformance。该扩展让 DuckDB oracle comparison 获得
稳定的选集和便于诊断的输出顺序；若未来需要官方 Q3 合规性验证，必须另行使用
标准 SQL，而不是把这里的扩展当成意外漂移删除。

## Considered Options

- 使用标准 Q3 SQL，排序后按语义行集合比较——被否：行集合比较可以忽略输出顺序，
  但不能对齐两个 engine 在 LIMIT 边界选择的互斥 tied 子集。
- 只在失败诊断时重跑非 canonical 查询——被否：验收路径和诊断路径会使用不同 SQL，
  增加结果不可比和遗漏差异的风险。
- 继续使用 deterministic tie-break——接受：这是对 canonical SQL 的有意、可追溯
  扩展，使 Pylon/DuckDB 比较和回归诊断可复现。

## Consequences

- 修改 Q3 时必须保留 final `l_orderkey` tie-break，除非先修订或取代本 ADR。
- `scripts/duckdb_oracle.py` 和 `scripts/m3_acceptance.py` 仍会对 normalized rows
  排序后比较，验收不依赖逐行同序；该排序键解决的是 tied LIMIT 选集的确定性。
- M3 benchmark 的 Q3 记录和验收结果受这一 canonical contract 约束，相关入口是
  `scripts/m3_acceptance.py` 与 `docs/benchmarks/m3-sf1.md`。
