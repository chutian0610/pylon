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
pub mod render;
mod rules;

use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use pylon_expr::Expr;
use pylon_sql::AggFunc;
use pylon_sql::{Ident, Span, Statement, SyntaxError, render_at};
use pylon_table::{ScanPlan, TableError, TableFormat, normalize_projection};

use logical::{AggExpr, LogicalPlan};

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
}

/// 物理聚合描述：先按可求值键分组，再执行聚合函数；输出 schema 为 keys + aggs。
#[derive(Debug, Clone)]
pub struct AggregateSpec {
    pub keys: Vec<Expr>,
    pub aggs: Vec<AggExpr>,
    pub schema: SchemaRef,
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
        } => Ok(physical(
            &lower_and_optimize_query(query, format)?.1,
            format,
        )?),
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
            let (before, after) = lower_and_optimize_query(query, format)?;
            let pipeline = physical(&after, format);
            Ok(ExplainPlan {
                logical_before: before,
                logical_after: after,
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

/// 绑定并优化已解析查询，返回优化前后两级逻辑计划。
fn lower_and_optimize_query(
    query: Box<pylon_sql::Query>,
    format: &dyn TableFormat,
) -> Result<(LogicalPlan, LogicalPlan), PlanError> {
    let table = &query.from;
    let table_schema = format.table_schema(&table.name).map_err(|e| match e {
        TableError::TableNotFound(_) => PlanError::TableNotFound {
            ident: table.clone(),
        },
        other => PlanError::Table(other),
    })?;

    let before = lower::lower(&query, table_schema)?;
    let after = rules::optimize(before.clone());
    Ok((before, after))
}

/// 物理 lowering：线性树 → Pipeline。全局 `COUNT(*)` 已接入；GROUP BY、聚合表达式
/// 与 Sort 仍显式拒绝。
fn physical(plan: &LogicalPlan, format: &dyn TableFormat) -> Result<Pipeline, PlanError> {
    let mut limit = None;
    let mut aggregate = None;
    let mut project: Option<(Vec<Expr>, SchemaRef)> = None;
    let mut filters: Vec<Expr> = Vec::new();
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
                let plain: Vec<Expr> = exprs.iter().map(|e| e.expr.clone()).collect();
                project = Some((plain, schema.clone()));
                node = input;
            }
            LogicalPlan::Filter { predicate, input } => {
                filters.push(predicate.clone());
                node = input;
            }
            LogicalPlan::Aggregate {
                keys,
                aggs,
                schema,
                span,
                distinct,
                input,
                ..
            } => {
                if *distinct {
                    return Err(PlanError::Unsupported {
                        span: *span,
                        what: "DISTINCT",
                    });
                }
                aggregate = Some(AggregateSpec {
                    keys: keys.iter().map(|key| key.expr.clone()).collect(),
                    aggs: aggs.clone(),
                    schema: schema.clone(),
                });
                node = input;
            }
            LogicalPlan::Sort { span, .. } => {
                return Err(PlanError::Unsupported {
                    span: *span,
                    what: "ORDER BY",
                });
            }
            LogicalPlan::Scan { .. } => break,
        }
    }

    let LogicalPlan::Scan { .. } = node else {
        return Err(PlanError::Internal("physical lowering 丢失 Scan".into()));
    };
    physical_scan(node, limit, aggregate, project, filters, format)
}

fn physical_scan(
    plan: &LogicalPlan,
    limit: Option<u64>,
    aggregate: Option<AggregateSpec>,
    project: Option<(Vec<Expr>, SchemaRef)>,
    filters: Vec<Expr>,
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
    let aggregate_span = plan
        .input()
        .and_then(|input| match input.as_ref() {
            LogicalPlan::Aggregate { span, .. } => Some(span),
            _ => None,
        })
        .copied()
        .unwrap_or_else(|| Span::new(0, 0));

    let projection = aggregate
        .is_none()
        .then(|| normalize_projection(table, Some(columns), table_schema.fields().len()))
        .transpose()
        .map_err(PlanError::Table)?;
    let scan = match &projection {
        Some(pruned) => format.scan(table, Some(pruned), pushed)?,
        None => format.scan(table, None, pushed)?,
    };
    let expected_projection = projection.as_deref().unwrap_or(&scan.projection);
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

    let output_schema = match &project {
        Some((exprs, schema)) => {
            let identity = exprs.len() == scan_schema.fields().len()
                && exprs
                    .iter()
                    .enumerate()
                    .all(|(i, e)| matches!(e, Expr::Column { index, .. } if *index == i));
            if !identity {
                ops.push(Operator::Project {
                    exprs: exprs.clone(),
                    schema: schema.clone(),
                });
                schema.clone()
            } else {
                scan_schema.clone()
            }
        }
        None => scan_schema.clone(),
    };

    if let Some(aggregate) = &aggregate {
        let projection_matches = project.as_ref().is_none_or(|(exprs, _)| {
            exprs.len() == aggregate.schema.fields().len()
                && exprs.iter().enumerate().all(|(index, expr)| {
                    matches!(expr, Expr::Column { index: column_index, .. } if *column_index == index)
                })
        });
        if !aggregate.keys.is_empty() {
            return Err(PlanError::Unsupported {
                span: aggregate_span,
                what: "GROUP BY",
            });
        }
        if !projection_matches {
            return Err(PlanError::Unsupported {
                span: aggregate_span,
                what: "aggregate expressions",
            });
        }
        if !aggregate
            .aggs
            .iter()
            .all(|agg| agg.func == AggFunc::Count && agg.arg.is_none())
        {
            return Err(PlanError::Unsupported {
                span: aggregate_span,
                what: "non-COUNT aggregate functions",
            });
        }
    }

    Ok(Pipeline {
        table: table.clone(),
        scan,
        scan_schema,
        ops,
        output_schema: aggregate
            .as_ref()
            .map_or(output_schema, |aggregate| aggregate.schema.clone()),
        limit,
        aggregate,
    })
}

/// 列名绑定：精确匹配优先；否则按 ASCII 不区分大小写唯一匹配；多个候选报歧义。
pub fn resolve_column(schema: &Schema, ident: &Ident) -> Result<usize, PlanError> {
    let fields = schema.fields();
    if let Some(i) = fields.iter().position(|f| f.name() == &ident.name) {
        return Ok(i);
    }
    let mut candidates = fields
        .iter()
        .enumerate()
        .filter(|(_, f)| f.name().eq_ignore_ascii_case(&ident.name))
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
