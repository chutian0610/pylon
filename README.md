# Pylon

Pylon 是一个 Rust 编写、Arrow-native 的分布式 SQL 查询引擎：读 Iceberg 湖仓表、
面向交互式分析负载（TPC-H 族），执行模型采用 morsel-driven push pipeline，
架构目标是存算分离与无状态计算节点。对标 Trino 的 workload 家族，但更云原生、
scale 更强。

## 当前状态

**M1 已收口（#9，PR #13）。** 首条端到端弹道（M1/T1，#2）已落地，SQL 文本进、Arrow 结果出的
规格级接缝自第一天贯通：

```
pylon "SELECT a, b FROM t LIMIT 10"   # 表 t = <data-dir>/t/*.parquet
```

链路 = 自研 parser（手写 lexer + nom 语法层）→ planner（列绑定 + 投影裁剪下推）
→ morsel push 执行器（tokio IO 预取 + 有界队列 + 专用计算线程，算子内无 await）
→ stdout 表格。TableFormat 接缝已定形（schema / scan 契约，产出可并行打开的
Morsel 流），首个实现为本地 Parquet 目录 fixture，T5 由 Iceberg adapter 取代。

Parser 已覆盖 M1 全部语法面（#3）与 M3 新增构造：算术/比较/逻辑运算、IS NULL、BETWEEN、
date 与 interval 字面量及运算、WHERE、GROUP BY、聚合（参数含表达式、COUNT(*)）、
显式 SELECT 别名、SQL-86 comma JOIN、EXTRACT、SUBSTR/SUBSTRING、COUNT(DISTINCT)、
非相关标量子查询与 IN/NOT IN 子查询、SELECT DISTINCT、ORDER BY、LIMIT、
SHOW TABLES、DESCRIBE；每个构造有 AST golden
快照（`crates/pylon-sql/tests/golden/`），非法输入返回带行列与脱字符的错误。
Planner 已分层（#4，M1/T3）：AST lowering 为 LogicalPlan（含聚合/排序/DISTINCT 的
完整逻辑计划），谓词下推 / 投影裁剪 / 常量折叠三条规则，再物理化为线性 Pipeline；
`pylon --explain "<sql>"` 打印优化前后逻辑计划与物理计划。执行面（#5，M1/T4）=
Scan（列裁剪 + 谓词下推提示，TableFormat 契约已定形）→ Filter → 表达式
Project → HashAggregate / materialized Sort → Sink(LIMIT)；GROUP BY、聚合表达式、
SELECT DISTINCT、ORDER BY 与 LIMIT 组合已有跨 Morsel 测试。表达式层（pylon-expr）
按 ADR-0005 用 Arrow 类型做裁决与
求值：整数提升、Decimal128 Hive 精度规则、date 与 interval 运算、NULL 三值逻辑。
`pylon --parse "<sql>"` 可打印完整 AST：

```bash
cargo build --release
cargo test --workspace          # 集成测试含 DuckDB 对拍（PATH 上有 duckdb 即跑；
                                # 设 PYLON_REQUIRE_DUCKDB=1 可强制要求）
./target/release/pylon --data-dir <目录> "SELECT a, b FROM t LIMIT 10"
./target/release/pylon --data-dir <目录> "SELECT a + 1 FROM t WHERE a BETWEEN 0 AND 5"
./target/release/pylon --data-dir <目录> --explain "SELECT b, COUNT(*) FROM t WHERE a > 0 GROUP BY b"
./target/release/pylon --parse "SELECT l_returnflag, SUM(l_quantity) FROM lineitem \
  WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY GROUP BY l_returnflag"
```

术语表见 [CONTEXT.md](CONTEXT.md)，决策记录见 [docs/adr/](docs/adr/)，参考延迟基线见
[docs/benchmarks/](docs/benchmarks/)。

## 已定架构决策

| 决策 | 出处 |
|---|---|
| 全自研查询栈（含自研 SQL parser：手写 lexer + nom，Trino 语法族），不使用 DataFusion 运行时 | [ADR-0001](docs/adr/0001-self-built-query-stack.md) |
| 执行模型：morsel-driven push pipeline，聚合是 pipeline 的墙 | [ADR-0002](docs/adr/0002-morsel-driven-push-pipelines.md) |
| Worker 无状态原则；明确不做 serverless | [ADR-0003](docs/adr/0003-stateless-workers.md) |
| 能力面仅 SELECT；写路径整体后置，解禁条件 = iceberg-rust DML 原语成熟 | [ADR-0004](docs/adr/0004-write-scope-select-and-append-insert.md)、[ADR-0009](docs/adr/0009-iceberg-only-select-only.md) |
| 类型系统：Arrow 即逻辑即物理类型 | [ADR-0005](docs/adr/0005-arrow-unified-type-system.md) |
| 线程模型：专用计算线程（无 await）+ tokio 异步 IO 供给 | [ADR-0006](docs/adr/0006-dedicated-compute-threads-async-io.md) |
| 数据源仅 Iceberg，经自有 TableFormat 接缝；直接依赖 iceberg-rust 读路径，全仓 arrow/parquet 锁 ^58 | [ADR-0007](docs/adr/0007-tableformat-seam-hive-iceberg.md)、[ADR-0009](docs/adr/0009-iceberg-only-select-only.md) |
| Shuffle：Arrow Flight DoExchange P2P 直连为默认，对象存储为演进模式，Redis 只做协调元数据 | [ADR-0008](docs/adr/0008-shuffle-p2p-by-default.md) |

## 路线图

- **M1 单机 Iceberg SELECT**：自研 parser → 逻辑/物理计划 → morsel push 执行器；
  算子面 = Scan（谓词/列裁剪下推）/ Filter / Project / HashAggregate / Sort（聚合后
  小结果）/ TopN。验收：TPC-H SF1（PyIceberg 造数）中无 JOIN 且无子查询的 Q1、Q6
  对拍 DuckDB，加自建套件覆盖其余 SQL 面。
- **M2 分布式骨架**：coordinator + worker，hash 分区聚合经 Arrow Flight P2P
  shuffle。
- **M3 JOIN（已完成）**：单机与分布式 hash join build/probe 两段式 pipeline。
  验收：TPC-H 22 条在单机、2 worker 与 DuckDB 三方语义对拍全通，并记录
  local/2W 参考基线。
- **M4 容错与弹性**：查询级任务重派、扩缩容。
- 条件触发：写路径（append INSERT 及后续 DML），随 iceberg-rust 上游成熟度解禁。

## 明确不做 / 已知边界

- 不自建存储；不做 serverless（Worker 常驻、可弹性伸缩，不随查询起灭）。
- 数据文件只读 Parquet（无 ORC）；数据源仅 Iceberg（Hive 已评估并排除，
  见 ADR-0009）。
- 不使用 DataFusion 运行时；UPDATE / DELETE / MERGE INTO / CTAS 不在当前范围。
- 分布式 JOIN 支持链式 hash join 与 JOIN 后过滤/投影/聚合/HAVING/排序/LIMIT；
  无关联子查询会在 coordinator 侧先物化，`COUNT(DISTINCT)` 使用精确去重集合
  做可合并聚合；关联子查询目前仅单机执行，未物化子查询 fragment 会明确拒绝。

## 快速上手

### 依赖

- Rust 1.85+
- Docker Compose（本地使用 `docker-compose` 命令）
- uv，`check_python.sh` 会用它临时提供 `scripts/python-dependencies.txt`
  中锁定版本的 Python 依赖
- Python 虚拟环境 `.venv`，包含 `pyiceberg`、`pyarrow`、`duckdb`
- 仓库根目录 `.env` 提供 `PYLON_MINIO_PASSWORD`

常规 Cargo 检查使用项目级缓存入口；TPC-H 与 M1 验收入口会先执行环境预检：

```bash
./scripts/cargo.sh fmt --all -- --check
./scripts/cargo.sh clippy --workspace --all-targets -- -D warnings
./scripts/cargo.sh test --workspace
./scripts/check_python.sh
./scripts/check_ci.sh
./scripts/check_env.sh
```

`check_python.sh` 同时执行 Ruff、Python oracle 单元测试和 TPC-H parser/plan
能力守卫；依赖由 uv 临时环境提供，守卫前会构建 `pylon` CLI。

### 本地 SQL 快速验证

先构建 CLI，再用任意包含 `<table>/*.parquet` 的目录查询：

```bash
./scripts/cargo.sh build -p pylon
./target/debug/pylon --data-dir <data-dir> "SELECT a, b FROM t LIMIT 10"
```

本地 Iceberg SQLite catalog 也可通过环境变量切换：

```bash
PYLON_ICEBERG_DB=<catalog.db> \
PYLON_ICEBERG_WAREHOUSE=<warehouse> \
  ./target/debug/pylon "SHOW TABLES"
```

### TPC-H SF1 验收（Issue #31）

`.env` 中配置 `PYLON_MINIO_PASSWORD` 后，一键重建 Lakekeeper + MinIO + Postgres、
写入确定性 SF1 形态的 8 张表，执行 Q1–Q22 DuckDB oracle，并按查询编号输出
能力分类。一键验收只自动对拍 `pylon-supported` 查询：

```bash
bash scripts/run_tpch_acceptance.sh
```

独立检查 Q1–Q22 编号、canonical 语义和 Pylon parser/plan 能力标注：

```bash
.venv/bin/python scripts/duckdb_oracle.py --check-capabilities
```

脚本默认在结束后执行 `docker-compose down -v`。如需保留环境继续手工查询：

```bash
PYLON_TPCH_KEEP_ENV=1 bash scripts/run_tpch_acceptance.sh
```

只查看查询编号和能力边界：

```bash
.venv/bin/python scripts/duckdb_oracle.py --list
```

单独执行 oracle 查询：

```bash
.venv/bin/python scripts/duckdb_oracle.py --query 6 --oracle-only
```

脚本要求 `.venv/bin/python` 可用。如需指定宿主机可达的 MinIO endpoint：

```bash
PYLON_ICEBERG_S3_ENDPOINT=http://<host-ip>:9000 \
  bash scripts/run_tpch_acceptance.sh
```

### M1 验收收口（Issue #9）

统一入口执行格式检查、Clippy、全量测试、构建、TPC-H 对拍，并把延迟基线写入
`docs/benchmarks/`：

```bash
bash scripts/run_m1_acceptance.sh
PYLON_TPCH_SCALE_FACTOR=1 PYLON_BENCHMARK_RUNS=5 bash scripts/run_m1_acceptance.sh
```

脚本会重建 Lakekeeper + MinIO + Postgres，bootstrap warehouse `pylon`，用 PyIceberg
写入确定性 SF1 形态的 8 张 TPC-H 表，再通过 DuckDB 读同一批 Parquet 执行
查询对拍。运行前需要本仓库根目录存在 `.venv`（含 `pyiceberg`、`pyarrow`、
`duckdb`）。如需指定宿主机可达的 MinIO endpoint：

```bash
PYLON_ICEBERG_S3_ENDPOINT=http://<host-ip>:9000 \
  bash scripts/run_tpch_acceptance.sh
```

### M2 分布式快速上手（Issue #21）

M2 验收使用本地 Parquet 目录（无需 Docker/Iceberg 环境），一键生成确定性
TPC-H SF1 形态 `lineitem` 数据、启动静态 worker 拓扑、执行 GROUP BY、
对拍 local Pylon（有 DuckDB CLI 时也对拍 DuckDB），并输出延迟参考基线：

```bash
# 2 worker 拓扑（默认），基线写入 docs/benchmarks/m2-sf1.md
bash scripts/run_m2_acceptance.sh --workers 2 --output docs/benchmarks/m2-sf1.md

# 1 worker 拓扑
bash scripts/run_m2_acceptance.sh --workers 1

# 固定端口（避免残留 worker 冲突）并保留数据目录
PYLON_M2_PORT_START=51000 PYLON_M2_KEEP_DATA=1 \
  bash scripts/run_m2_acceptance.sh --workers 2
```

等价手工流程：

```bash
./scripts/cargo.sh build -p pylon -p pylon-worker

# 终端 1/2：启动 worker
./target/debug/pylon-worker --bind 127.0.0.1:50051 --data-dir <data-dir>
./target/debug/pylon-worker --bind 127.0.0.1:50052 --data-dir <data-dir>

# 终端 3：coordinator 查询（1W 走远程扫描，2W+ 走 hash shuffle）
PYLON_WORKERS=127.0.0.1:50051,127.0.0.1:50052 \
  ./target/debug/pylon --remote --data-dir <data-dir> \
  "SELECT l_returnflag, l_linestatus, COUNT(*), SUM(l_quantity) FROM lineitem \
   GROUP BY l_returnflag, l_linestatus"
```

`PYLON_WORKERS` 配置 1 个 worker 时查询走远程扫描路径；配置 2 个及以上时
GROUP BY 走 partial → hash shuffle（Arrow Flight DoExchange）→ final merge
路径。worker 不可达时返回用户可见错误（`--check-workers` 或查询时均可触发）。

### M3 分布式 JOIN 验收（Issue #33）

M3 验收使用本地 Parquet 目录（无需 Docker/Iceberg 环境），一键生成确定性
TPC-H 形态的 8 张表、启动静态 worker 拓扑，对拍 Q1–Q22 的 local、distributed
与 DuckDB 行集合，并输出 local/2W 每条查询的延迟参考基线。验收还包含 NULL
语义、JOIN 类型错误、worker 不可达和 exchange 内存限制语义。local 与
distributed 在归一化后精确比较行集合；两者分别与 DuckDB 做数值容差比较：

```bash
# 2 worker 拓扑（默认），基线写入 docs/benchmarks/m3-sf1.md
bash scripts/run_m3_acceptance.sh --workers 2 --output docs/benchmarks/m3-sf1.md

# 固定端口并保留数据目录
PYLON_M3_PORT_START=51000 PYLON_M3_KEEP_DATA=1 \
  bash scripts/run_m3_acceptance.sh --workers 2

# 只复测 Q1 和 Q13；数字可使用空格或逗号分隔
bash scripts/run_m3_acceptance.sh --query 1 13

# 检查解析后的查询选择；这是 CLI 防回归用的诊断入口
bash scripts/run_m3_acceptance.sh --print-query-selection --query 1,13

# 复用上一次验收保留的 Parquet 目录，并把失败日志放到指定目录
bash scripts/run_m3_acceptance.sh \
  --data-dir /tmp/pylon-m3-acceptance.example \
  --log-dir /tmp/pylon-m3-acceptance.example-logs \
  --query 1
```

默认规模为 `1`，可用 `PYLON_TPCH_SCALE_FACTOR` 覆盖。结果中的数值行
先做 decimal/浮点归一化，再按 SQL 语义比较行集合；因此 `ORDER BY` 键相同
时的稳定顺序差异不会误报。

`--data-dir` 会复用已包含全部 8 张表 Parquet 的目录；目录为空或不完整时
仍会重新生成。`--log-dir` 固定 worker 与失败产物位置；未指定时默认使用
`<data-dir>-failure-logs`，传 `--artifact-dir` 的 CI 流程则把失败产物放入
同一 artifact 目录。查询失败时会写出每个 topology 的 stdout/stderr、
worker 日志、DuckDB 归一化行、归一化行 TSV、`comparison.json` 和
`summary.md`，并在摘要中直接给出第一个失败 topology 和第一个 mismatch。
完整验收中的 worker 不可达或 JOIN 类型错误失败时，也会保留对应命令、
Pylon stdout/stderr、`details.json` 和 `summary.md`。验收失败时会保留
临时数据目录和默认日志目录。`--query` 只做选定查询的语义复测；完整
Q1–Q22 默认验收仍包含 benchmark 报告、worker 不可达、JOIN 类型错误和
exchange 内存限制测试。`--print-query-selection` 只解析并打印查询选择，
不启动 worker 或生成数据。
验收失败时会保留临时数据目录和默认日志目录。`--query` 只做选定查询的
语义复测；完整 Q1–Q22 默认验收仍包含 benchmark 报告、worker 不可达、
JOIN 类型错误和 exchange 内存限制测试。
脚本生成的目录会记录 scale factor 元数据；复用时如果元数据与当前
`PYLON_TPCH_SCALE_FACTOR` 不一致会直接失败。

### M3 定时验收（Issue #54）

`M3 acceptance` workflow 在每日 UTC 03:00 运行 SF0.01、2 worker 验收，
并在 `workflow_dispatch` 上显式选择 SF0.01 或 SF1。PR 添加 `ci-m3`
标签后，后续推送会运行小规模验收。workflow 会上传 acceptance 输出、
基线报告和 worker 日志；验收失败会通过 gate step 让 schedule 运行保持可见。
SF0.01 是已验证的 M3 语义验收规模下限；不要用更小的 scale factor 替代它。
