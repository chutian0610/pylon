//! Planner：AST → LogicalPlan →（折叠/裁剪/下推）→ PhysicalPlan（M1/T3）。
//!
//! 职责分层：
//! - [`lower`]（私有）：绑定与校验（列名、类型裁决、聚合提取、GROUP BY 合法性），
//!   错误带位置；
//! - [`rules`]（私有）：三条优化规则，纯函数重写逻辑计划；
//! - 物理 lowering：逻辑树 → 线性 [`Pipeline`]（Scan → Filter → Project → Sink，
//!   LIMIT 在 Sink 生效）。Aggregate/Sort 的物理算子随 T4 加入，物理化拒绝时返回
//!   带位置的 [`PlanError::Unsupported`]。
//!
//! 规格级接缝不变：SQL 文本进，Arrow 结果（或带位置用户可见错误）出。

pub mod logical;
mod lower;
pub mod partial;
pub mod render;
mod rules;

use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use pylon_expr::Expr;
use pylon_sql::{Direction, Ident, JoinKind, Span, Statement, SyntaxError, render_at};
use pylon_table::{ScanPlan, TableError, TableFormat, normalize_projection};

pub use logical::AggExpr;
use logical::{LogicalPlan, subtree_has_join};
use lower::SubqueryLogicalPlan;
pub use partial::{
    PARTIAL_AGGREGATE_METADATA_KEY, PartialAggKind, PartialAggregateEnvelope,
    PartialAggregateField, PartialAggregateRole, PartialAggregateValue, partial_aggregate_envelope,
    partial_aggregate_schema, partial_aggregate_spec,
};
pub use pylon_expr::{SharedBool, SharedList, SharedScalar};

/// 物理计划：一条线性 Push Pipeline。执行器（pylon-exec）直接消费。
#[derive(Debug)]
pub struct Pipeline {
    pub table: String,
    pub scan: ScanPlan,
    /// Scan 产出的 morsel schema：表 schema 在 `scan.projection` 上的子集（表序）。
    pub scan_schema: SchemaRef,
    pub ops: Vec<Operator>,
    pub output_schema: SchemaRef,
    pub limit: Option<u64>,
    /// 全局聚合 barrier：为空表示普通线性流水线。
    pub aggregate: Option<AggregateSpec>,
    /// JOIN 子计划中的首个聚合；存在时先于 `aggregate` 物化执行。
    pub pre_aggregate: Option<AggregateSpec>,
    /// `pre_aggregate` 后的 HAVING。
    pub pre_aggregate_filter: Option<Expr>,
    /// `pre_aggregate` 后、`aggregate` 前的投影。
    pub pre_aggregate_projection: Option<(Vec<Expr>, SchemaRef)>,
    /// 聚合 barrier 之后的最终投影；普通查询的投影仍在 `ops` 中。
    pub post_aggregate_projection: Option<(Vec<Expr>, SchemaRef)>,
    /// 聚合或投影后的 barrier 排序；`limit` 仅在排序后生效。
    pub sort: Option<SortSpec>,
    /// 按 SQL 文本顺序排列的完整本地 join 阶段。
    pub join_stages: Vec<JoinStage>,
    /// 聚合 barrier 后的 HAVING 过滤。
    pub post_aggregate_filter: Option<Expr>,
    /// 单引用 CTE probe 侧子计划；执行时替代主 Scan。
    pub source_pipeline: Option<Box<Pipeline>>,
    /// 非相关 EXISTS 子计划；主 pipeline 开始前物化共享布尔值。
    pub subqueries: Vec<SubqueryPipeline>,
}

/// 物理聚合描述：先按可求值键分组，再执行聚合函数；输出 schema 为 keys + aggs。
#[derive(Debug, Clone)]
pub struct AggregateSpec {
    pub keys: Vec<Expr>,
    pub aggs: Vec<AggExpr>,
    pub schema: SchemaRef,
}

/// `ORDER BY` 的物理描述；输出排序由执行器在 barrier 后物化。
#[derive(Debug, Clone)]
pub struct SortSpec {
    pub keys: Vec<SortKey>,
}

#[derive(Debug, Clone)]
pub struct SortKey {
    pub expr: Expr,
    pub direction: Direction,
}

/// 物理 INNER hash join 描述：probe/build key 相对各自输入，residual 相对合并输出。
#[derive(Debug, Clone)]
pub struct JoinSpec {
    pub kind: JoinKind,
    pub probe_keys: Vec<Expr>,
    pub build_keys: Vec<Expr>,
    pub residual: Option<Expr>,
    pub schema: SchemaRef,
}

/// 物理执行中的一个 build 侧 join 阶段；probe 侧是前一阶段（或首表扫描）。
#[derive(Debug)]
pub struct JoinStage {
    pub spec: JoinSpec,
    pub build_table: String,
    pub build_scan: Option<ScanPlan>,
    pub build_schema: Option<SchemaRef>,
    /// build 侧为 CTE/derived source 时的子计划。
    pub build_pipeline: Option<Box<Pipeline>>,
}

/// 可执行 EXISTS 子计划及其共享结果。
#[derive(Debug)]
pub struct SubqueryPipeline {
    pub value: SubqueryValue,
    pub pipeline: Pipeline,
}

#[derive(Debug)]
pub enum SubqueryValue {
    Bool(SharedBool),
    Scalar(SharedScalar),
    List(SharedList),
}

/// 元数据查询计划：`SHOW TABLES` / `DESCRIBE` 直接查询 TableFormat catalog。
#[derive(Debug)]
pub enum MetadataPlan {
    /// `SHOW TABLES`
    ShowTables(Span),
    /// `DESCRIBE <table>`
    Describe { table: Ident, span: Span },
}

/// 元数据查询结果：与普通查询一样渲染为 Arrow 表格。
#[derive(Debug)]
pub struct QueryResult {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// Pipeline 中的算子，按数据流向排列。
#[derive(Debug, Clone)]
pub enum Operator {
    /// 谓词过滤：表达式须产出 Boolean。
    Filter { predicate: Expr },
    /// 表达式投影：逐列求值，输出 schema 由 `schema` 给定。
    Project { exprs: Vec<Expr>, schema: SchemaRef },
}

#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    #[error(transparent)]
    Syntax(#[from] SyntaxError),
    #[error("table not found: {}", ident.name)]
    TableNotFound { ident: Ident },
    #[error("column not found: {}", ident.name)]
    ColumnNotFound { ident: Ident },
    #[error("column reference is ambiguous: {}", ident.name)]
    AmbiguousColumn { ident: Ident },
    /// 绑定/校验错误（类型不兼容、非法聚合位置、无效字面量…），带位置。
    #[error("{message}")]
    Bind { span: Span, message: String },
    /// 语法已解析、执行能力未跟上（M1 后续 ticket）：指向对应构造的位置
    #[error("{what} is not supported yet")]
    Unsupported { span: Span, what: &'static str },
    #[error(transparent)]
    Table(#[from] TableError),
    #[error("internal planner error: {0}")]
    Internal(String),
}

impl PlanError {
    pub fn span(&self) -> Option<Span> {
        match self {
            PlanError::Syntax(e) => Some(e.span),
            PlanError::TableNotFound { ident }
            | PlanError::ColumnNotFound { ident }
            | PlanError::AmbiguousColumn { ident } => Some(ident.span),
            PlanError::Bind { span, .. } | PlanError::Unsupported { span, .. } => Some(*span),
            PlanError::Table(_) | PlanError::Internal(_) => None,
        }
    }

    /// 渲染为用户可见错误；带位置的错误附源码行与脱字符。
    pub fn render(&self, source: &str) -> String {
        match self {
            PlanError::Syntax(e) => e.render(source),
            other => match other.span() {
                Some(span) => render_at(source, span, &format!("error: {other}")),
                None => format!("error: {other}"),
            },
        }
    }
}

/// 计划一条语句：查询走绑定与物理 lowering；元数据语句产出独立计划。
pub fn plan(sql: &str, format: &dyn TableFormat) -> Result<Pipeline, PlanError> {
    match plan_statement(sql, format)? {
        PlannedStatement {
            kind: PlannedStatementKind::Query(query),
            ..
        } => {
            let bound = lower_and_optimize_query(query, format)?;
            Ok(physical(&bound.after, format, &bound.subqueries)?)
        }
        PlannedStatement {
            kind: PlannedStatementKind::Metadata(plan),
            ..
        } => Err(metadata_unsupported(&plan)),
    }
}

/// 计划一条查询并保留两级逻辑计划与物理化结果（`--explain` 用）。
///
/// 与 [`plan`] 不同：物理化失败（如聚合在 T4 前无算子）不整体报错——explain 的
/// 价值恰在于此，能单独展示逻辑计划与优化效果。
pub fn plan_explain(sql: &str, format: &dyn TableFormat) -> Result<ExplainPlan, PlanError> {
    let planned = plan_statement(sql, format)?;
    match planned {
        PlannedStatement {
            kind: PlannedStatementKind::Metadata(plan),
            ..
        } => Err(metadata_unsupported(&plan)),
        PlannedStatement {
            kind: PlannedStatementKind::Query(query),
            ..
        } => {
            let bound = lower_and_optimize_query(query, format)?;
            let pipeline = physical(&bound.after, format, &bound.subqueries);
            Ok(ExplainPlan {
                logical_before: bound.before,
                logical_after: bound.after,
                pipeline,
            })
        }
    }
}

struct PlannedStatement {
    kind: PlannedStatementKind,
}

enum PlannedStatementKind {
    Query(Box<pylon_sql::Query>),
    Metadata(MetadataPlan),
}

fn metadata_unsupported(plan: &MetadataPlan) -> PlanError {
    match plan {
        MetadataPlan::ShowTables(span) => PlanError::Unsupported {
            span: *span,
            what: "SHOW TABLES",
        },
        MetadataPlan::Describe { span, .. } => PlanError::Unsupported {
            span: *span,
            what: "DESCRIBE",
        },
    }
}

fn plan_statement(sql: &str, _format: &dyn TableFormat) -> Result<PlannedStatement, PlanError> {
    match pylon_sql::parse(sql)? {
        Statement::ShowTables(span) => Ok(PlannedStatement {
            kind: PlannedStatementKind::Metadata(MetadataPlan::ShowTables(span)),
        }),
        Statement::Describe { table } => Ok(PlannedStatement {
            kind: PlannedStatementKind::Metadata(MetadataPlan::Describe {
                span: table.span,
                table,
            }),
        }),
        Statement::Query(query) => Ok(PlannedStatement {
            kind: PlannedStatementKind::Query(query),
        }),
    }
}

pub fn plan_metadata(sql: &str, format: &dyn TableFormat) -> Result<MetadataPlan, PlanError> {
    match plan_statement(sql, format)? {
        PlannedStatement {
            kind: PlannedStatementKind::Metadata(plan),
            ..
        } => Ok(plan),
        PlannedStatement {
            kind: PlannedStatementKind::Query(_),
            ..
        } => Err(PlanError::Internal(
            "query passed to metadata planner".into(),
        )),
    }
}

pub fn execute_metadata(
    plan: MetadataPlan,
    format: &dyn TableFormat,
) -> Result<QueryResult, PlanError> {
    match plan {
        MetadataPlan::ShowTables(_) => show_tables(format),
        MetadataPlan::Describe { table, .. } => describe_table(format, &table),
    }
}

fn show_tables(format: &dyn TableFormat) -> Result<QueryResult, PlanError> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "table",
        DataType::Utf8,
        false,
    )]));
    let tables = StringArray::from(format.list_tables()?);
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(tables)])
        .map_err(|error| PlanError::Internal(error.to_string()))?;
    Ok(QueryResult {
        schema,
        batches: vec![batch],
    })
}

fn describe_table(format: &dyn TableFormat, table: &Ident) -> Result<QueryResult, PlanError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("column_name", DataType::Utf8, false),
        Field::new("data_type", DataType::Utf8, false),
        Field::new("nullable", DataType::Boolean, false),
    ]));
    let arrow_schema = format
        .table_schema(&table.name)
        .map_err(|error| match error {
            TableError::TableNotFound(_) => PlanError::TableNotFound {
                ident: table.clone(),
            },
            other => PlanError::Table(other),
        })?;
    let names = StringArray::from(
        arrow_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>(),
    );
    let types = StringArray::from(
        arrow_schema
            .fields()
            .iter()
            .map(|field| field.data_type().to_string())
            .collect::<Vec<_>>(),
    );
    let nullables = BooleanArray::from(
        arrow_schema
            .fields()
            .iter()
            .map(|field| field.is_nullable())
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(names), Arc::new(types), Arc::new(nullables)],
    )
    .map_err(|error| PlanError::Internal(error.to_string()))?;
    Ok(QueryResult {
        schema,
        batches: vec![batch],
    })
}

pub struct ExplainPlan {
    /// 优化前的逻辑计划（绑定后）
    pub logical_before: LogicalPlan,
    /// 优化后的逻辑计划
    pub logical_after: LogicalPlan,
    /// 物理计划；Err = 物理化拒绝（Aggregate/Sort 随 T4 加入），带位置
    pub pipeline: Result<Pipeline, PlanError>,
}

struct OptimizedQuery {
    before: LogicalPlan,
    after: LogicalPlan,
    subqueries: Vec<SubqueryLogicalPlan>,
}

/// 绑定并优化已解析查询，返回优化前后两级逻辑计划。
fn lower_and_optimize_query(
    query: Box<pylon_sql::Query>,
    format: &dyn TableFormat,
) -> Result<OptimizedQuery, PlanError> {
    let bound = lower::lower(&query, format)?;
    let before = bound.logical.clone();
    let after = rules::optimize(before.clone());
    Ok(OptimizedQuery {
        before,
        after,
        subqueries: bound.subqueries,
    })
}

/// 物理 lowering：线性树 → Pipeline。全局 `COUNT(*)` 已接入；GROUP BY、聚合表达式
/// 与 Sort 仍显式拒绝。
fn physical(
    plan: &LogicalPlan,
    format: &dyn TableFormat,
    subqueries: &[SubqueryLogicalPlan],
) -> Result<Pipeline, PlanError> {
    if subtree_has_join(plan) {
        return physical_join(plan, format, subqueries);
    }
    let mut limit = None;
    let mut aggregate = None;
    let mut pre_aggregate = None;
    let mut pre_aggregate_filter = None;
    let mut pre_aggregate_projection = None;
    let mut sort = None;
    let mut project: Option<(Vec<Expr>, SchemaRef)> = None;
    let mut pre_aggregate_filters: Vec<Expr> = Vec::new();
    let mut above_aggregate_filters: Vec<Expr> = Vec::new();
    let mut post_aggregate_filter = None;
    let mut node = plan;

    loop {
        match node {
            LogicalPlan::Limit { n, input } => {
                limit = Some(*n);
                node = input;
            }
            LogicalPlan::Project {
                exprs,
                schema,
                input,
            } => {
                if aggregate.is_some() {
                    if pre_aggregate_projection.is_none() {
                        let plain: Vec<Expr> = exprs.iter().map(|e| e.expr.clone()).collect();
                        pre_aggregate_projection = Some((plain, schema.clone()));
                    }
                    node = input;
                } else {
                    let plain: Vec<Expr> = exprs.iter().map(|e| e.expr.clone()).collect();
                    project = Some((plain, schema.clone()));
                    node = input;
                }
            }
            LogicalPlan::Filter { predicate, input } => {
                if aggregate.is_some() {
                    pre_aggregate_filters.push(predicate.clone());
                } else {
                    above_aggregate_filters.push(predicate.clone());
                }
                node = input;
            }
            LogicalPlan::Aggregate {
                keys,
                aggs,
                schema,
                input,
                ..
            } => {
                let spec = AggregateSpec {
                    keys: keys.iter().map(|key| key.expr.clone()).collect(),
                    aggs: aggs.clone(),
                    schema: schema.clone(),
                };
                if aggregate.is_some() {
                    pre_aggregate = Some(spec);
                    pre_aggregate_filter = pre_aggregate_filters.drain(..).reduce(|left, right| {
                        Expr::binary(pylon_expr::BinaryOp::And, left, right)
                            .unwrap_or_else(|_| unreachable!("AND of predicates is valid"))
                    });
                } else {
                    aggregate = Some(spec);
                    post_aggregate_filter =
                        above_aggregate_filters.drain(..).reduce(|left, right| {
                            Expr::binary(pylon_expr::BinaryOp::And, left, right)
                                .unwrap_or_else(|_| unreachable!("AND of predicates is valid"))
                        });
                }
                node = input;
            }
            LogicalPlan::Sort { keys, input, .. } => {
                sort = Some(SortSpec {
                    keys: keys
                        .iter()
                        .map(|key| SortKey {
                            expr: key.expr.clone(),
                            direction: key.direction,
                        })
                        .collect(),
                });
                node = input;
            }
            LogicalPlan::Scan { .. } => break,
            LogicalPlan::Join { .. } => {
                return Err(PlanError::Internal(
                    "JOIN entered single-scan lowering".into(),
                ));
            }
        }
    }

    let LogicalPlan::Scan { .. } = node else {
        return Err(PlanError::Internal("physical lowering 丢失 Scan".into()));
    };
    let pipeline_filters = if aggregate.is_some() {
        pre_aggregate_filters.clone()
    } else {
        above_aggregate_filters
    };
    physical_scan(
        node,
        limit,
        aggregate,
        pre_aggregate,
        pre_aggregate_filter,
        pre_aggregate_projection,
        sort,
        project,
        pipeline_filters,
        post_aggregate_filter,
        subqueries,
        format,
    )
}

fn physical_join(
    plan: &LogicalPlan,
    format: &dyn TableFormat,
    subqueries: &[SubqueryLogicalPlan],
) -> Result<Pipeline, PlanError> {
    let mut limit = None;
    let mut aggregate = None;
    let mut sort = None;
    let mut project: Option<(Vec<Expr>, SchemaRef)> = None;
    let mut pre_aggregate_filters = Vec::new();
    let mut above_aggregate_filters = Vec::new();
    let mut post_aggregate_filter = None;
    let mut pre_aggregate = None;
    let mut pre_aggregate_filter = None;
    let mut pre_aggregate_projection = None;
    let mut post_aggregate_projection = None;
    let mut node = plan;
    while let Some(next) = unwrap_join_output(
        node,
        &mut limit,
        &mut aggregate,
        &mut sort,
        &mut project,
        &mut pre_aggregate_filters,
        &mut above_aggregate_filters,
        &mut post_aggregate_filter,
        &mut pre_aggregate,
        &mut pre_aggregate_filter,
        &mut pre_aggregate_projection,
        &mut post_aggregate_projection,
    ) {
        node = next;
    }
    let LogicalPlan::Join { left, .. } = node else {
        return Err(PlanError::Internal("physical lowering 丢失 Join".into()));
    };
    let LogicalPlan::Join {
        kind,
        probe_keys,
        build_keys,
        residual,
        schema,
        right,
        ..
    } = node
    else {
        return Err(PlanError::Internal("JOIN chain lost its root".into()));
    };
    let mut stages = Vec::new();
    collect_join_stages(left, format, &mut stages, &[])?;
    stages.push(join_stage(
        *kind,
        probe_keys,
        build_keys,
        residual.as_ref(),
        schema,
        right,
        format,
        subqueries,
    )?);
    let source_pipeline = if matches!(**left, LogicalPlan::Scan { .. } | LogicalPlan::Join { .. }) {
        None
    } else {
        Some(Box::new(physical(left, format, &[])?))
    };
    let (probe_scan, probe_schema) = if source_pipeline.is_some() {
        let schema = left.schema();
        (empty_scan_plan(&schema), schema)
    } else {
        scan_for_scan(scan_leaf(left), format)?
    };
    let mut ops = if aggregate.is_some() {
        pre_aggregate_filters
    } else {
        above_aggregate_filters
    }
    .into_iter()
    .map(|predicate| Operator::Filter { predicate })
    .collect::<Vec<_>>();
    if aggregate.is_some()
        && pre_aggregate.is_none()
        && let Some((exprs, projection_schema)) = &pre_aggregate_projection
    {
        ops.push(Operator::Project {
            exprs: exprs.clone(),
            schema: projection_schema.clone(),
        });
    }
    if aggregate.is_none()
        && let Some((exprs, project_schema)) = &project
        && !is_identity_project(exprs, schema.fields().len())
    {
        ops.push(Operator::Project {
            exprs: exprs.clone(),
            schema: project_schema.clone(),
        });
    }
    let output_schema = match aggregate.as_ref() {
        Some(_) => post_aggregate_projection.as_ref().map_or_else(
            || {
                aggregate
                    .as_ref()
                    .map_or_else(|| schema.clone(), |a| a.schema.clone())
            },
            |(_, schema)| schema.clone(),
        ),
        None => project
            .as_ref()
            .map_or(schema.clone(), |(_, schema)| schema.clone()),
    };
    Ok(Pipeline {
        table: source_pipeline.as_ref().map_or_else(
            || scan_leaf(left).table_name().unwrap_or_default().to_string(),
            |_| "*cte*".to_string(),
        ),
        scan: probe_scan,
        scan_schema: probe_schema.clone(),
        ops,
        output_schema,
        limit,
        aggregate,
        pre_aggregate,
        pre_aggregate_filter,
        pre_aggregate_projection,
        post_aggregate_projection,
        sort,
        join_stages: stages,
        post_aggregate_filter,
        source_pipeline,
        subqueries: subquery_pipelines(subqueries, format)?,
    })
}

fn collect_join_stages<'a>(
    plan: &'a LogicalPlan,
    format: &dyn TableFormat,
    stages: &mut Vec<JoinStage>,
    subqueries: &[SubqueryLogicalPlan],
) -> Result<&'a LogicalPlan, PlanError> {
    let LogicalPlan::Join {
        kind,
        probe_keys,
        build_keys,
        residual,
        schema,
        left,
        right,
        ..
    } = plan
    else {
        return Ok(plan);
    };
    let leaf = collect_join_stages(left, format, stages, &[])?;
    stages.push(join_stage(
        *kind,
        probe_keys,
        build_keys,
        residual.as_ref(),
        schema,
        right,
        format,
        subqueries,
    )?);
    Ok(leaf)
}

fn scan_leaf(plan: &LogicalPlan) -> &LogicalPlan {
    let mut current = plan;
    while let LogicalPlan::Join { left, .. } = current {
        current = left;
    }
    current
}

fn subquery_pipelines(
    subqueries: &[SubqueryLogicalPlan],
    format: &dyn TableFormat,
) -> Result<Vec<SubqueryPipeline>, PlanError> {
    subqueries
        .iter()
        .map(|subquery| {
            Ok(SubqueryPipeline {
                value: match &subquery.value {
                    lower::SubqueryValue::Bool(value) => SubqueryValue::Bool(value.clone()),
                    lower::SubqueryValue::Scalar(value) => SubqueryValue::Scalar(value.clone()),
                    lower::SubqueryValue::List(value) => SubqueryValue::List(value.clone()),
                },
                pipeline: physical(&subquery.logical, format, &subquery.children)?,
            })
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn unwrap_join_output<'a>(
    node: &'a LogicalPlan,
    limit: &mut Option<u64>,
    aggregate: &mut Option<AggregateSpec>,
    sort: &mut Option<SortSpec>,
    project: &mut Option<(Vec<Expr>, SchemaRef)>,
    pre_aggregate_filters: &mut Vec<Expr>,
    above_aggregate_filters: &mut Vec<Expr>,
    post_aggregate_filter: &mut Option<Expr>,
    pre_aggregate: &mut Option<AggregateSpec>,
    pre_aggregate_filter: &mut Option<Expr>,
    pre_aggregate_projection: &mut Option<(Vec<Expr>, SchemaRef)>,
    post_aggregate_projection: &mut Option<(Vec<Expr>, SchemaRef)>,
) -> Option<&'a LogicalPlan> {
    match node {
        LogicalPlan::Limit { n, input } => {
            *limit = Some(*n);
            Some(input)
        }
        LogicalPlan::Sort { keys, input, .. } => {
            *sort = Some(SortSpec {
                keys: keys
                    .iter()
                    .map(|key| SortKey {
                        expr: key.expr.clone(),
                        direction: key.direction,
                    })
                    .collect(),
            });
            Some(input)
        }
        LogicalPlan::Aggregate {
            keys,
            aggs,
            schema,
            input,
            ..
        } => {
            let spec = AggregateSpec {
                keys: keys.iter().map(|key| key.expr.clone()).collect(),
                aggs: aggs.clone(),
                schema: schema.clone(),
            };
            if aggregate.is_some() {
                *pre_aggregate = Some(spec);
                *pre_aggregate_filter = pre_aggregate_filters.drain(..).reduce(|left, right| {
                    Expr::binary(pylon_expr::BinaryOp::And, left, right)
                        .unwrap_or_else(|_| unreachable!("AND of predicates is valid"))
                });
            } else {
                *aggregate = Some(spec);
                *post_aggregate_filter = above_aggregate_filters.drain(..).reduce(|left, right| {
                    Expr::binary(pylon_expr::BinaryOp::And, left, right)
                        .unwrap_or_else(|_| unreachable!("AND of predicates is valid"))
                });
            }
            Some(input)
        }
        LogicalPlan::Project {
            exprs,
            schema,
            input,
        } => {
            if aggregate.is_some() {
                if pre_aggregate_projection.is_none() {
                    *pre_aggregate_projection = Some((
                        exprs.iter().map(|named| named.expr.clone()).collect(),
                        schema.clone(),
                    ));
                }
            } else {
                if post_aggregate_projection.is_none() {
                    *post_aggregate_projection = Some((
                        exprs.iter().map(|named| named.expr.clone()).collect(),
                        schema.clone(),
                    ));
                }
                *project = Some((
                    exprs.iter().map(|named| named.expr.clone()).collect(),
                    schema.clone(),
                ));
            }
            Some(input)
        }
        LogicalPlan::Filter { predicate, input } => {
            if aggregate.is_some() {
                pre_aggregate_filters.push(predicate.clone());
            } else {
                above_aggregate_filters.push(predicate.clone());
            }
            Some(input)
        }
        LogicalPlan::Join { .. } => None,
        LogicalPlan::Scan { .. } => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn join_stage(
    kind: JoinKind,
    probe_keys: &[Expr],
    build_keys: &[Expr],
    residual: Option<&Expr>,
    schema: &SchemaRef,
    right: &LogicalPlan,
    format: &dyn TableFormat,
    subqueries: &[SubqueryLogicalPlan],
) -> Result<JoinStage, PlanError> {
    let (build_scan, build_schema, build_pipeline) = match right {
        LogicalPlan::Scan { .. } => {
            let (scan, schema) = scan_for_scan(right, format)?;
            (Some(scan), Some(schema), None)
        }
        _ => (
            None,
            Some(right.schema().clone()),
            Some(Box::new(physical(right, format, subqueries)?)),
        ),
    };
    Ok(JoinStage {
        spec: JoinSpec {
            kind,
            probe_keys: probe_keys.to_vec(),
            build_keys: build_keys.to_vec(),
            residual: residual.cloned(),
            schema: schema.clone(),
        },
        build_table: right.table_name().unwrap_or_default().to_string(),
        build_scan,
        build_schema,
        build_pipeline,
    })
}

fn empty_scan_plan(schema: &SchemaRef) -> ScanPlan {
    ScanPlan {
        projection: (0..schema.fields().len()).collect(),
        splits: Vec::new(),
    }
}

fn scan_for_scan(
    plan: &LogicalPlan,
    format: &dyn TableFormat,
) -> Result<(ScanPlan, SchemaRef), PlanError> {
    let LogicalPlan::Scan {
        table,
        columns,
        table_schema,
        filters,
        ..
    } = plan
    else {
        return Err(PlanError::Internal("JOIN input must be a Scan".into()));
    };
    let projection = normalize_projection(table, Some(columns), table_schema.fields().len())
        .map_err(PlanError::Table)?;
    let scan = format.scan(table, Some(&projection), filters)?;
    let schema = Arc::new(
        table_schema
            .project(&scan.projection)
            .map_err(|error| PlanError::Internal(error.to_string()))?,
    );
    Ok((scan, schema))
}

fn is_identity_project(exprs: &[Expr], width: usize) -> bool {
    exprs.len() == width
        && exprs.iter().enumerate().all(
            |(index, expr)| matches!(expr, Expr::Column { index: column, .. } if *column == index),
        )
}

#[allow(clippy::too_many_arguments)]
fn physical_scan(
    plan: &LogicalPlan,
    limit: Option<u64>,
    aggregate: Option<AggregateSpec>,
    pre_aggregate: Option<AggregateSpec>,
    pre_aggregate_filter: Option<Expr>,
    pre_aggregate_projection: Option<(Vec<Expr>, SchemaRef)>,
    sort: Option<SortSpec>,
    project: Option<(Vec<Expr>, SchemaRef)>,
    filters: Vec<Expr>,
    post_aggregate_filter: Option<Expr>,
    subqueries: &[SubqueryLogicalPlan],
    format: &dyn TableFormat,
) -> Result<Pipeline, PlanError> {
    let LogicalPlan::Scan {
        table,
        columns,
        table_schema,
        filters: pushed,
        ..
    } = plan
    else {
        return Err(PlanError::Internal("physical lowering 丢失 Scan".into()));
    };
    let projection = normalize_projection(table, Some(columns), table_schema.fields().len())
        .map_err(PlanError::Table)?;
    let scan = format.scan(table, Some(&projection), pushed)?;
    let expected_projection = projection.as_slice();
    if scan.projection != expected_projection {
        return Err(PlanError::Internal(format!(
            "TableFormat '{}' returned projection {:?}, expected {:?}",
            format.name(),
            scan.projection,
            expected_projection
        )));
    }
    let scan_schema = Arc::new(
        table_schema
            .project(&scan.projection)
            .map_err(|e| PlanError::Internal(e.to_string()))?,
    );

    let mut ops: Vec<Operator> = filters
        .into_iter()
        .map(|predicate| Operator::Filter { predicate })
        .collect();
    if aggregate.is_some()
        && pre_aggregate.is_none()
        && let Some((exprs, projection_schema)) = &pre_aggregate_projection
    {
        ops.push(Operator::Project {
            exprs: exprs.clone(),
            schema: projection_schema.clone(),
        });
    }
    let mut post_aggregate_projection = None;

    let output_schema = match &project {
        Some((exprs, schema)) => {
            let identity = exprs.len() == scan_schema.fields().len()
                && exprs
                    .iter()
                    .enumerate()
                    .all(|(i, e)| matches!(e, Expr::Column { index, .. } if *index == i));
            if !identity {
                if aggregate.is_some() {
                    post_aggregate_projection = Some((exprs.clone(), schema.clone()));
                } else {
                    ops.push(Operator::Project {
                        exprs: exprs.clone(),
                        schema: schema.clone(),
                    });
                }
                schema.clone()
            } else {
                scan_schema.clone()
            }
        }
        None => scan_schema.clone(),
    };
    Ok(Pipeline {
        table: table.clone(),
        scan,
        scan_schema,
        ops,
        output_schema: aggregate.as_ref().map_or(output_schema, |aggregate| {
            project
                .as_ref()
                .map_or_else(|| aggregate.schema.clone(), |(_, schema)| schema.clone())
        }),
        limit,
        aggregate,
        pre_aggregate,
        pre_aggregate_filter,
        pre_aggregate_projection,
        post_aggregate_projection,
        sort,
        join_stages: Vec::new(),
        post_aggregate_filter,
        source_pipeline: None,
        subqueries: subquery_pipelines(subqueries, format)?,
    })
}

/// 列名绑定：精确匹配优先；否则按 ASCII 不区分大小写唯一匹配；多个候选报歧义。
pub fn resolve_column(schema: &Schema, ident: &Ident) -> Result<usize, PlanError> {
    let fields = schema.fields();
    let mut exact = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name() == &ident.name)
        .map(|(i, _)| i);
    if let (Some(index), None) = (exact.next(), exact.next()) {
        return Ok(index);
    }
    if exact.next().is_some() {
        return Err(PlanError::AmbiguousColumn {
            ident: ident.clone(),
        });
    }
    let mut candidates = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| field.name().eq_ignore_ascii_case(&ident.name))
        .map(|(i, _)| i);
    match (candidates.next(), candidates.next()) {
        (Some(i), None) => Ok(i),
        (Some(_), Some(_)) => Err(PlanError::AmbiguousColumn {
            ident: ident.clone(),
        }),
        (None, _) => Err(PlanError::ColumnNotFound {
            ident: ident.clone(),
        }),
    }
}
