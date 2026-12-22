# 并行聚合数值确定性

决策：嵌套聚合并行物化时，分组键按排序键编码，聚合结果也按排序键 finalize。
COUNT、integer / decimal 的 SUM 与 AVG、以及 MIN / MAX 在选定 merge 语义下是精确
的；integer / decimal 溢出仍按正常错误处理。Float64 的 SUM 与 AVG 可能受并行
Morsel 调度顺序影响，测试和结果对拍必须使用有界误差容忍，不做 bit-for-bit 比较。

## Considered Options

- 强制所有浮点聚合 bit-for-bit 可复现——被否：需要固定数据分区和合并树，代价会
  削弱并行聚合的收益。
- 只按调度到达顺序合并——被否：分组输出顺序不稳定，会放大验收和回归诊断成本。

## Consequences

- 相同输入的分组集合与输出顺序保持确定。
- 浮点聚合的正确性以误差边界表达；要获得精确可复现浮点结果，后续需要确定性
  分区或 Kahan 类补偿求值。
