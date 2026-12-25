# Partial aggregate wire same-version contract

决策：partial aggregate wire fragment 采用 same-version contract。`WireAggregateSpec.partial_aggregate`
与 `WireAggExpr.partial_role` 都是必填 typed 字段，serde 不提供 legacy default 或 fallback；
缺少任一字段的旧片段必须 decode 失败，不能被 coordinator 或 worker 猜测式解释。
该契约由
`crates/pylon-distributed/tests/typed_partial_aggregate.rs` 中的 legacy fragment
decode-failure 测试锁定。

部署上，参与同一个 distributed aggregate query 的 coordinator 和 workers 必须运行
相同的 Pylon 版本，且该版本必须包含 typed partial aggregate envelope 契约。
包含 #56 之后的 coordinator 不能与包含 #56 之前的 worker 协作；反向混布同样不支持。
升级时必须先终止旧版本的 in-flight query fragments，再以兼容批次替换 coordinator
和 workers；partial fragment 是查询执行中的临时数据，不应跨版本边界持久化或复用。

## Considered Options

- 为 typed 字段添加 serde defaults 并把旧裸 payload 翻译成 typed envelope——被否：
  旧 wire 只有裸 `Binary` payload 和 `distinct` 标记，缺少 role/kind，无法在多聚合
  场景下安全区分 partial payload；fallback 会把协议不匹配变成错误语义。
- 继续要求 same-version decode，并在边界 fail-fast——接受：保持 #56 引入的显式
  typed 契约，部署错误立即暴露，避免不同版本对同一批 partial bytes 做不同解释。

## Consequences

- 当前实现中，同版本 coordinator/worker 可以交换 aggregate fragment；跨契约版本
  混布时 `decode_fragment` 返回 `FragmentError::Decode`。
- 修改 partial aggregate wire 字段时必须同步升级 coordinator 与 workers；若未来要
  支持滚动混布，必须先修订或取代本 ADR，并引入显式版本协商与 legacy fixture。
- Same-version contract 只覆盖 partial aggregate wire，不禁止其他非 aggregate
  fragment 的兼容性；如需统一版本策略，应另行记录。
