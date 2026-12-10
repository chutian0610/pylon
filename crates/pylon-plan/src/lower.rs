//! AST → LogicalPlan 绑定（analysis）：列名解析、类型推断（含隐式转换物化为
//! Cast）、聚合提取与 GROUP BY 合法性、BETWEEN 脱糖。所有用户可见错误带 Span。

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef};
use pylon_expr::{
    Expr, IntervalUnit, Scalar, SharedBool, parse_interval, parse_number, ymd_to_date32,
};
use pylon_sql::{AggFunc, Expr as Ast, Ident, JoinKind, Query, SelectItem, Span, UnaryOp};
use pylon_table::{TableError, TableFormat};

use crate::logical::{AggExpr, LogicalPlan, NamedExpr, schema_of, schema_of_aggregate};
use crate::{PlanError, resolve_column};

/// 绑定后的查询及其顶层非相关子查询计划。
pub(crate) struct BoundLogicalPlan {
    pub(crate) logical: LogicalPlan,
    pub(crate) subqueries: Vec<SubqueryLogicalPlan>,
}

pub(crate) struct SubqueryLogicalPlan {
    pub(crate) value: SharedBool,
    pub(crate) logical: LogicalPlan,
    pub(crate) children: Vec<SubqueryLogicalPlan>,
}

thread_local! {
    static SUBQUERY_PLANS: RefCell<Vec<SubqueryLogicalPlan>> = const { RefCell::new(Vec::new()) };
}

/// 查询 lowering 入口（语句分派在 [`crate::plan_inner`]，SHOW/DESCRIBE 不走到这）。
pub(crate) fn lower(
    query: &Query,
    format: &dyn TableFormat,
) -> Result<BoundLogicalPlan, PlanError> {
    clear_subquery_plans();
    let logical = lower_query(query, format, BTreeMap::new())?;
    Ok(BoundLogicalPlan {
        logical,
        subqueries: take_subquery_plans(),
    })
}

fn clear_subquery_plans() {
    SUBQUERY_PLANS.with_borrow_mut(|plans| plans.clear());
}

fn take_subquery_plans() -> Vec<SubqueryLogicalPlan> {
    SUBQUERY_PLANS.with_borrow_mut(std::mem::take)
}

fn lower_subquery(query: &Query, format: &dyn TableFormat) -> Result<SharedBool, PlanError> {
    let value = SharedBool::new(false);
    let logical = lower_query(query, format, BTreeMap::new())?;
    let children = take_subquery_plans();
    let returned_value = value.clone();
    let plan = SubqueryLogicalPlan {
        value,
        logical,
        children,
    };
    SUBQUERY_PLANS.with_borrow_mut(|plans| plans.push(plan));
    Ok(returned_value)
}

fn bound_table(
    table: &Ident,
    format: &dyn TableFormat,
) -> Result<arrow::datatypes::SchemaRef, PlanError> {
    format
        .table_schema(&table.name)
        .map_err(|error| match error {
            TableError::TableNotFound(_) => PlanError::TableNotFound {
                ident: table.clone(),
            },
            other => PlanError::Table(other),
        })
}

fn lower_query(
    q: &Query,
    format: &dyn TableFormat,
    parent_ctes: BTreeMap<String, LogicalPlan>,
) -> Result<LogicalPlan, PlanError> {
    let mut ctes = parent_ctes;
    for cte in &q.with {
        let name = cte.name.name.to_ascii_lowercase();
        if ctes.contains_key(&name) {
            return Err(PlanError::Bind {
                span: cte.name.span,
                message: format!("duplicate CTE '{}'", cte.name.name),
            });
        }
        let plan = lower_query(&cte.query, format, ctes.clone())?;
        ctes.insert(name, retag_source(plan, &cte.name.name));
    }
    let (source, left_schema) = bound_source(&q.from, format, &ctes)?;
    let mut current_schema = Arc::new(arrow::datatypes::Schema::new(tagged_fields(
        &left_schema,
        &source_label(&q.from),
    )));
    let mut current = source;
    for join_ast in &q.joins {
        let (right_plan, right_schema) = bound_source(&join_ast.right, format, &ctes)?;
        let mut fields = current_schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        fields.extend(tagged_fields(&right_schema, &source_label(&join_ast.right)));
        let schema = Arc::new(arrow::datatypes::Schema::new(fields));
        let on = bind_expr(&join_ast.on, &schema, format)?;
        let span = join_ast.span();
        let (probe_keys, build_keys, residual) =
            extract_hash_join(on, current_schema.fields().len(), span, join_ast.kind)?;
        current = LogicalPlan::Join {
            kind: join_ast.kind,
            probe_keys,
            build_keys,
            residual,
            schema: schema.clone(),
            span,
            left: Arc::new(current),
            right: Arc::new(right_plan),
        };
        current_schema = schema;
    }
    let base = apply_where(&current, q, format)?;

    // 聚合模式：SELECT 里出现聚合，或有 GROUP BY
    let agg_mode = !q.group_by.is_empty() || q.items.iter().any(item_has_aggregate);
    let (agg_keys, agg_calls, agg_asts) = if agg_mode {
        collect_aggregation(q, &base.schema(), format)?
    } else {
        (Vec::new(), Vec::new(), Vec::new())
    };

    let input = if agg_mode {
        let schema = schema_of_aggregate(&agg_keys, &agg_calls);
        let span = q
            .group_by
            .first()
            .map(|k| k.span())
            .or_else(|| first_aggregate_span_of_items(&q.items))
            .unwrap_or_else(|| q.span());
        LogicalPlan::Aggregate {
            keys: agg_keys.clone(),
            aggs: agg_calls.clone(),
            schema,
            span,
            distinct: false,
            input: Arc::new(base),
        }
    } else {
        base
    };
    let input = if let Some(having) = &q.having {
        if !agg_mode {
            return Err(PlanError::Bind {
                span: having.span(),
                message: "HAVING requires GROUP BY or aggregate functions".into(),
            });
        }
        let predicate = bind_in_agg_context(
            having,
            &agg_keys,
            &agg_calls,
            &agg_asts,
            &q.group_by,
            format,
        )?
        .expr;
        LogicalPlan::Filter {
            predicate,
            input: Arc::new(input),
        }
    } else {
        input
    };

    // 投影
    let mut exprs: Vec<NamedExpr> = Vec::new();
    for item in &q.items {
        match item {
            SelectItem::Wildcard(_) => {
                if agg_mode {
                    return Err(PlanError::Bind {
                        span: item.span(),
                        message: "SELECT * cannot be combined with GROUP BY or aggregates".into(),
                    });
                }
                for (i, field) in input.schema().fields().iter().enumerate() {
                    exprs.push(NamedExpr {
                        expr: Expr::column(i, field.name(), field.data_type().clone()),
                        name: field.name().clone(),
                    });
                }
            }
            SelectItem::Expr(ast) => {
                if agg_mode {
                    exprs.push(bind_in_agg_context(
                        ast,
                        &agg_keys,
                        &agg_calls,
                        &agg_asts,
                        &q.group_by,
                        format,
                    )?);
                } else {
                    let bound = bind_expr(ast, &input.schema(), format)?;
                    let name = output_name(ast, &bound);
                    exprs.push(NamedExpr { expr: bound, name });
                }
            }
        }
    }
    let project = LogicalPlan::Project {
        schema: schema_of(&exprs),
        exprs,
        input: Arc::new(input),
    };

    let distinct = match q.distinct {
        Some(span) => {
            let outputs: Vec<NamedExpr> = project
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(i, f)| NamedExpr {
                    expr: Expr::column(i, f.name(), f.data_type().clone()),
                    name: f.name().clone(),
                })
                .collect();
            LogicalPlan::Aggregate {
                schema: schema_of(&outputs),
                keys: outputs,
                aggs: Vec::new(),
                span,
                distinct: true,
                input: Arc::new(project),
            }
        }
        None => project,
    };

    // ORDER BY：按投影输出解析（M1 限制：排序键须可由输出列表达）
    let sorted = if q.order_by.is_empty() {
        distinct
    } else {
        let out_schema = distinct.schema();
        let mut keys = Vec::new();
        for key in &q.order_by {
            let bound = bind_post_projection(&key.expr, &out_schema, format)?;
            keys.push(crate::logical::SortKey {
                expr: bound,
                direction: key.direction,
            });
        }
        let span = q
            .order_by
            .first()
            .map(|k| k.expr.span())
            .unwrap_or_else(|| q.span());
        LogicalPlan::Sort {
            keys,
            span,
            input: Arc::new(distinct),
        }
    };

    Ok(match &q.limit {
        Some(l) => LogicalPlan::Limit {
            n: l.n,
            input: Arc::new(sorted),
        },
        None => sorted,
    })
}

type Ctes = BTreeMap<String, LogicalPlan>;

fn bound_source(
    table: &pylon_sql::TableRef,
    format: &dyn TableFormat,
    ctes: &Ctes,
) -> Result<(LogicalPlan, SchemaRef), PlanError> {
    if let Some(query) = &table.subquery {
        let plan = lower_query(query, format, BTreeMap::new())?;
        let plan = retag_source(plan, &source_label(table));
        let schema = plan.schema();
        return Ok((plan, schema));
    }
    if let Some(plan) = ctes.get(&table.name.name.to_ascii_lowercase()) {
        let plan = retag_source(plan.clone(), &table.name.name);
        let schema = plan.schema();
        return Ok((plan, schema));
    }
    let schema = bound_table(&table.name, format)?;
    Ok((
        scan_plan(&table.name, schema.clone(), &table.name.name),
        schema,
    ))
}

fn retag_source(plan: LogicalPlan, source: &str) -> LogicalPlan {
    let input_schema = plan.schema();
    let exprs = input_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| NamedExpr {
            expr: Expr::column(index, field.name(), field.data_type().clone()),
            name: field.name().clone(),
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(arrow::datatypes::Schema::new(tagged_fields(
        &input_schema,
        source,
    )));
    LogicalPlan::Project {
        exprs,
        schema,
        input: Arc::new(plan),
    }
}

fn scan_plan(table: &Ident, table_schema: SchemaRef, source: &str) -> LogicalPlan {
    let fields = tagged_fields(&table_schema, source);
    LogicalPlan::Scan {
        table: table.name.clone(),
        columns: (0..table_schema.fields().len()).collect(),
        schema: Arc::new(arrow::datatypes::Schema::new(fields)),
        table_schema,
        filters: Vec::new(),
    }
}

fn tagged_fields(schema: &SchemaRef, source: &str) -> Vec<arrow::datatypes::Field> {
    schema
        .fields()
        .iter()
        .map(|field| {
            field.as_ref().clone().with_metadata(HashMap::from([(
                SOURCE_METADATA_KEY.to_string(),
                source.to_string(),
            )]))
        })
        .collect()
}

fn apply_where(
    input: &LogicalPlan,
    q: &Query,
    format: &dyn TableFormat,
) -> Result<LogicalPlan, PlanError> {
    let Some(ast) = &q.selection else {
        return Ok(input.clone());
    };
    if let Some(span) = first_aggregate_span(ast) {
        return Err(PlanError::Bind {
            span,
            message: "aggregate functions are not allowed in WHERE".into(),
        });
    }
    let predicate = bind_expr(ast, &input.schema(), format)?;
    Ok(LogicalPlan::Filter {
        predicate,
        input: Arc::new(input.clone()),
    })
}

const SOURCE_METADATA_KEY: &str = "pylon_source";

fn source_label(table: &pylon_sql::TableRef) -> String {
    if table.subquery.is_some() {
        return table
            .alias
            .as_ref()
            .map_or("__derived__".to_string(), |alias| alias.name.clone());
    }
    table
        .alias
        .as_ref()
        .map_or_else(|| table.name.name.clone(), |alias| alias.name.clone())
}

fn resolve_qualified(
    schema: &SchemaRef,
    qualifier: &Ident,
    name: &Ident,
) -> Result<usize, PlanError> {
    let source_candidates = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            field
                .metadata()
                .get(SOURCE_METADATA_KEY)
                .is_some_and(|source| source.eq_ignore_ascii_case(&qualifier.name))
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    if source_candidates.is_empty() {
        return Err(PlanError::ColumnNotFound {
            ident: qualifier.clone(),
        });
    }
    let exact_candidates = source_candidates
        .iter()
        .copied()
        .filter(|index| schema.field(*index).name() == &name.name)
        .collect::<Vec<_>>();
    let candidates = if exact_candidates.len() == 1 {
        exact_candidates
    } else {
        source_candidates
            .iter()
            .copied()
            .filter(|index| schema.field(*index).name().eq_ignore_ascii_case(&name.name))
            .collect::<Vec<_>>()
    };
    if candidates.len() > 1 {
        return Err(PlanError::AmbiguousColumn {
            ident: name.clone(),
        });
    }
    if let Some(index) = candidates.first() {
        return Ok(*index);
    }
    Err(PlanError::ColumnNotFound {
        ident: name.clone(),
    })
}

type HashJoinKeyExtraction = (Vec<Expr>, Vec<Expr>, Option<Expr>);

fn extract_hash_join(
    on: Expr,
    left_width: usize,
    span: Span,
    kind: JoinKind,
) -> Result<HashJoinKeyExtraction, PlanError> {
    let mut conjuncts = Vec::new();
    split_conjuncts(on, &mut conjuncts);
    let mut probe_keys = Vec::new();
    let mut build_keys = Vec::new();
    let mut residual = Vec::new();
    for conjunct in conjuncts {
        let Expr::Binary {
            op: pylon_expr::BinaryOp::Eq,
            left,
            right,
            ..
        } = conjunct
        else {
            residual.push(conjunct);
            continue;
        };
        let left_refs = left.column_refs();
        let right_refs = right.column_refs();
        let left_side =
            |refs: &[usize]| !refs.is_empty() && refs.iter().all(|index| *index < left_width);
        let right_side =
            |refs: &[usize]| !refs.is_empty() && refs.iter().all(|index| *index >= left_width);
        let remap_right = |expr: Expr| remap_right_columns(expr, left_width);
        if left_side(&left_refs) && right_side(&right_refs) {
            probe_keys.push(*left);
            build_keys.push(remap_right(*right));
        } else if left_side(&right_refs) && right_side(&left_refs) {
            probe_keys.push(*right);
            build_keys.push(remap_right(*left));
        } else {
            residual.push(Expr::Binary {
                op: pylon_expr::BinaryOp::Eq,
                left,
                right,
                data_type: arrow::datatypes::DataType::Boolean,
            });
        }
    }
    if probe_keys.is_empty() {
        return Err(PlanError::Bind {
            span,
            message: format!(
                "{} JOIN requires at least one equality predicate between the two inputs",
                match kind {
                    JoinKind::Inner => "INNER",
                    JoinKind::Left => "LEFT",
                    JoinKind::Right => "RIGHT",
                }
            ),
        });
    }
    Ok((
        probe_keys,
        build_keys,
        residual.into_iter().reduce(|left, right| {
            Expr::binary(pylon_expr::BinaryOp::And, left, right)
                .unwrap_or_else(|_| unreachable!("AND of two predicates is valid"))
        }),
    ))
}

fn split_conjuncts(expr: Expr, output: &mut Vec<Expr>) {
    if let Expr::Binary {
        op: pylon_expr::BinaryOp::And,
        left,
        right,
        ..
    } = expr
    {
        split_conjuncts(*left, output);
        split_conjuncts(*right, output);
    } else {
        output.push(expr);
    }
}

fn remap_right_columns(expr: Expr, left_width: usize) -> Expr {
    match expr {
        Expr::Column {
            index,
            name,
            data_type,
        } if index >= left_width => Expr::Column {
            index: index - left_width,
            name,
            data_type,
        },
        Expr::Literal { value, data_type } => Expr::Literal { value, data_type },
        Expr::Cast { expr, to } => Expr::Cast {
            expr: Box::new(remap_right_columns(*expr, left_width)),
            to,
        },
        Expr::Not { expr } => Expr::Not {
            expr: Box::new(remap_right_columns(*expr, left_width)),
        },
        Expr::Neg { expr, data_type } => Expr::Neg {
            expr: Box::new(remap_right_columns(*expr, left_width)),
            data_type,
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(remap_right_columns(*expr, left_width)),
            negated,
        },
        Expr::Binary {
            op,
            left,
            right,
            data_type,
        } => Expr::Binary {
            op,
            left: Box::new(remap_right_columns(*left, left_width)),
            right: Box::new(remap_right_columns(*right, left_width)),
            data_type,
        },
        Expr::Column { .. } => expr,
        Expr::Like {
            expr,
            pattern,
            negated,
        } => Expr::Like {
            expr: Box::new(remap_right_columns(*expr, left_width)),
            pattern: Box::new(remap_right_columns(*pattern, left_width)),
            negated,
        },
        Expr::Case {
            when_thens,
            else_expr,
        } => Expr::Case {
            when_thens: when_thens
                .into_iter()
                .map(|(c, r)| {
                    (
                        remap_right_columns(c, left_width),
                        remap_right_columns(r, left_width),
                    )
                })
                .collect(),
            else_expr: else_expr.map(|e| Box::new(remap_right_columns(*e, left_width))),
        },
        Expr::Subquery { value } => Expr::Subquery { value },
    }
}

// ---- AST 表达式绑定 ----

/// 把 AST 表达式绑定到 `schema`：列名解析、字面量定型、类型裁决（错误带 Span）。
/// 聚合调用仅在投影后上下文有意义，这里按输出列名解析（见 [`bind_post_projection`]）。
fn bind_expr(ast: &Ast, schema: &SchemaRef, format: &dyn TableFormat) -> Result<Expr, PlanError> {
    bind_expr_with(ast, schema, false, format)
}

/// 投影后绑定：ORDER BY 等场景，聚合调用按其输出列名（如 `sum(b)`）解析。
fn bind_post_projection(
    ast: &Ast,
    schema: &SchemaRef,
    format: &dyn TableFormat,
) -> Result<Expr, PlanError> {
    bind_expr_with(ast, schema, true, format)
}

fn bind_expr_with(
    ast: &Ast,
    schema: &SchemaRef,
    post_projection: bool,
    format: &dyn TableFormat,
) -> Result<Expr, PlanError> {
    use pylon_expr::BinaryOp as BO;
    match ast {
        Ast::Column(ident) => {
            let idx = resolve_column(schema, ident)?;
            let field = &schema.fields()[idx];
            Ok(Expr::column(idx, field.name(), field.data_type().clone()))
        }
        Ast::QualifiedColumn {
            qualifier, name, ..
        } => {
            let idx = resolve_qualified(schema, qualifier, name)?;
            let field = &schema.fields()[idx];
            Ok(Expr::column(idx, field.name(), field.data_type().clone()))
        }
        Ast::Number { value, span } => match parse_number(value) {
            Ok(v) => Ok(Expr::literal(v)),
            Err(message) => Err(PlanError::Bind {
                span: *span,
                message,
            }),
        },
        Ast::String { value, .. } => Ok(Expr::literal(Scalar::Utf8(value.clone()))),
        Ast::Bool { value, .. } => Ok(Expr::literal(Scalar::Boolean(*value))),
        Ast::Null(_) => Ok(Expr::literal(Scalar::Null(DataType::Null))),
        Ast::Date { value, span } => match ymd_to_date32(value) {
            Some(days) => Ok(Expr::literal(Scalar::Date32(days))),
            None => Err(PlanError::Bind {
                span: *span,
                message: format!("invalid DATE literal '{value}'"),
            }),
        },
        Ast::Interval { value, unit, span } => {
            let unit = match unit {
                pylon_sql::IntervalField::Year => IntervalUnit::Year,
                pylon_sql::IntervalField::Month => IntervalUnit::Month,
                pylon_sql::IntervalField::Day => IntervalUnit::Day,
                pylon_sql::IntervalField::Hour => IntervalUnit::Hour,
                pylon_sql::IntervalField::Minute => IntervalUnit::Minute,
                pylon_sql::IntervalField::Second => IntervalUnit::Second,
            };
            match parse_interval(value, unit) {
                Ok(v) => Ok(Expr::literal(v)),
                Err(message) => Err(PlanError::Bind {
                    span: *span,
                    message,
                }),
            }
        }
        Ast::Unary { op, expr, span } => {
            let inner = bind_expr_with(expr, schema, post_projection, format)?;
            match op {
                UnaryOp::Not => Expr::logical_not(inner).map_err(|m| PlanError::Bind {
                    span: *span,
                    message: m,
                }),
                UnaryOp::Neg => Expr::negate(inner).map_err(|m| PlanError::Bind {
                    span: *span,
                    message: m,
                }),
                UnaryOp::Pos => Ok(inner),
            }
        }
        Ast::Binary {
            left,
            op,
            right,
            span,
        } => {
            let l = bind_expr_with(left, schema, post_projection, format)?;
            let r = bind_expr_with(right, schema, post_projection, format)?;
            let op = match op {
                pylon_sql::BinaryOp::Add => BO::Add,
                pylon_sql::BinaryOp::Sub => BO::Sub,
                pylon_sql::BinaryOp::Mul => BO::Mul,
                pylon_sql::BinaryOp::Div => BO::Div,
                pylon_sql::BinaryOp::Eq => BO::Eq,
                pylon_sql::BinaryOp::NotEq => BO::NotEq,
                pylon_sql::BinaryOp::Lt => BO::Lt,
                pylon_sql::BinaryOp::LtEq => BO::LtEq,
                pylon_sql::BinaryOp::Gt => BO::Gt,
                pylon_sql::BinaryOp::GtEq => BO::GtEq,
                pylon_sql::BinaryOp::And => BO::And,
                pylon_sql::BinaryOp::Or => BO::Or,
            };
            Expr::binary(op, l, r).map_err(|m| PlanError::Bind {
                span: *span,
                message: m,
            })
        }
        Ast::IsNull { expr, negated, .. } => Ok(Expr::is_null(
            bind_expr_with(expr, schema, post_projection, format)?,
            *negated,
        )),
        // BETWEEN 脱糖：x BETWEEN lo AND hi ≡ x >= lo AND x <= hi（三值逻辑等价）
        Ast::Between {
            expr,
            low,
            high,
            negated,
            span,
        } => desugar_between(
            *negated,
            *span,
            || bind_expr_with(expr, schema, post_projection, format),
            || bind_expr_with(low, schema, post_projection, format),
            || bind_expr_with(high, schema, post_projection, format),
        ),
        Ast::InList {
            expr,
            values,
            negated,
            span,
        } => desugar_in_list(
            || bind_expr_with(expr, schema, post_projection, format),
            || {
                values
                    .iter()
                    .map(|v| bind_expr_with(v, schema, post_projection, format))
                    .collect()
            },
            *negated,
            *span,
        ),
        Ast::Like {
            expr,
            pattern,
            negated,
            span,
        } => {
            let inner = bind_expr_with(expr, schema, post_projection, format)?;
            let pat = bind_expr_with(pattern, schema, post_projection, format)?;
            bind_like(inner, pat, *negated, *span)
        }
        Ast::Case {
            operand,
            when_thens,
            else_expr,
            span,
        } => {
            let op = operand
                .as_ref()
                .map(|o| bind_expr_with(o, schema, post_projection, format))
                .transpose()?;
            let mut arms = Vec::with_capacity(when_thens.len());
            for (when, then) in when_thens {
                let c = bind_expr_with(when, schema, post_projection, format)?;
                let r = bind_expr_with(then, schema, post_projection, format)?;
                arms.push((c, r));
            }
            let else_b = else_expr
                .as_ref()
                .map(|e| bind_expr_with(e, schema, post_projection, format))
                .transpose()?;
            bind_case(op, arms, else_b, *span)
        }
        Ast::Aggregate { .. } | Ast::CountStar(_) => {
            if post_projection {
                let name = ast_display_for_projection(ast, schema, format)?;
                let ident = Ident {
                    name: name.clone(),
                    span: ast.span(),
                };
                let idx = resolve_column(schema, &ident).map_err(|_| PlanError::Bind {
                    span: ast.span(),
                    message: format!("'{name}' is not an output column of the SELECT list"),
                })?;
                let field = &schema.fields()[idx];
                Ok(Expr::column(idx, field.name(), field.data_type().clone()))
            } else {
                Err(PlanError::Bind {
                    span: ast.span(),
                    message: "aggregate functions are only allowed in the SELECT list".into(),
                })
            }
        }
        Ast::Exists {
            query,
            negated,
            span,
        } => {
            let value = lower_subquery(query, format)?;
            let exists = Expr::Subquery { value };
            if *negated {
                Expr::logical_not(exists).map_err(|message| PlanError::Bind {
                    span: *span,
                    message,
                })
            } else {
                Ok(exists)
            }
        }
    }
}

/// IN 脱糖为 OR 链：`x IN (a, b) ≡ x = a OR x = b`。
/// `NOT IN` 加 Not 包装；NULL 语义依赖三值逻辑 AND/OR。
fn desugar_in_list(
    bind_expr: impl FnOnce() -> Result<Expr, PlanError>,
    bind_values: impl FnOnce() -> Result<Vec<Expr>, PlanError>,
    negated: bool,
    span: Span,
) -> Result<Expr, PlanError> {
    let inner = bind_expr()?;
    let values = bind_values()?;
    if values.is_empty() {
        return Ok(Expr::literal(Scalar::Boolean(false)));
    }
    let mut chain: Option<Expr> = None;
    for value in values {
        let cmp = Expr::binary(pylon_expr::BinaryOp::Eq, inner.clone(), value)
            .map_err(|m| PlanError::Bind { span, message: m })?;
        chain = Some(match chain {
            None => cmp,
            Some(prev) => Expr::binary(pylon_expr::BinaryOp::Or, prev, cmp)
                .map_err(|m| PlanError::Bind { span, message: m })?,
        });
    }
    let chain = chain.unwrap_or_else(|| Expr::literal(Scalar::Boolean(false)));
    if negated {
        Expr::logical_not(chain).map_err(|m| PlanError::Bind { span, message: m })
    } else {
        Ok(chain)
    }
}

fn bind_like(inner: Expr, pattern: Expr, negated: bool, span: Span) -> Result<Expr, PlanError> {
    if pattern.data_type() != DataType::Utf8 {
        return Err(PlanError::Bind {
            span,
            message: format!("LIKE pattern must be VARCHAR, got {}", pattern.data_type()),
        });
    }
    if inner.data_type() != DataType::Utf8 {
        return Err(PlanError::Bind {
            span,
            message: format!("LIKE expects VARCHAR operand, got {}", inner.data_type()),
        });
    }
    Ok(Expr::Like {
        expr: Box::new(inner),
        pattern: Box::new(pattern),
        negated,
    })
}

fn bind_case(
    operand: Option<Expr>,
    when_thens: Vec<(Expr, Expr)>,
    else_expr: Option<Expr>,
    span: Span,
) -> Result<Expr, PlanError> {
    // Simple CASE: CASE op WHEN v THEN r ≡ CASE WHEN op = v THEN r
    let mut arms = when_thens;
    if let Some(op) = operand {
        arms = arms
            .into_iter()
            .map(|(when, then)| {
                let cond = Expr::binary(pylon_expr::BinaryOp::Eq, op.clone(), when)
                    .unwrap_or_else(|_| unreachable!("EQ of two exprs is valid"));
                (cond, then)
            })
            .collect();
    }
    let mut unified_type: Option<DataType> = None;
    for (_, result) in &arms {
        let result_type = result.data_type();
        unified_type = Some(match unified_type {
            None => result_type,
            Some(previous) => {
                pylon_expr::comparison_common_type(&previous, &result_type)
                    .map_err(|message| PlanError::Bind { span, message })?
                    .result
            }
        });
    }
    let result_type = unified_type.unwrap_or(DataType::Null);
    let else_b = match else_expr {
        Some(expr) => {
            let expr_type = expr.data_type();
            let common = if result_type == DataType::Null {
                expr_type
            } else {
                pylon_expr::comparison_common_type(&result_type, &expr_type)
                    .map_err(|message| PlanError::Bind { span, message })?
                    .result
            };
            Some(cast_if_needed(expr, &common))
        }
        None => None,
    };
    let result_type = else_b
        .as_ref()
        .map(|expr| expr.data_type())
        .unwrap_or(result_type);
    let arms = arms
        .into_iter()
        .map(|(condition, result)| (condition, cast_if_needed(result, &result_type)))
        .collect();
    Ok(Expr::Case {
        when_thens: arms,
        else_expr: else_b.map(Box::new),
    })
}

fn cast_if_needed(expr: Expr, target: &DataType) -> Expr {
    if expr.data_type() == *target {
        expr
    } else {
        Expr::Cast {
            expr: Box::new(expr),
            to: target.clone(),
        }
    }
}

/// 聚合调用的输出列名（与 [`collect_aggregation`] 的命名一致）。
fn ast_display_for_projection(
    ast: &Ast,
    schema: &SchemaRef,
    format: &dyn TableFormat,
) -> Result<String, PlanError> {
    match ast {
        Ast::CountStar(_) => Ok("count(*)".into()),
        Ast::Aggregate { func, arg, .. } => {
            let bound = bind_expr_with(arg, schema, true, format)?;
            Ok(format!("{}({bound})", func_name(*func)))
        }
        other => Err(PlanError::Internal(format!(
            "not an aggregate call: {other:?}"
        ))),
    }
}

fn func_name(func: AggFunc) -> &'static str {
    match func {
        AggFunc::Count => "count",
        AggFunc::Sum => "sum",
        AggFunc::Min => "min",
        AggFunc::Max => "max",
        AggFunc::Avg => "avg",
    }
}

// ---- 聚合提取 ----

/// 聚合模式下的分组键与聚合调用（顺序 = SELECT 里首次出现的先序序）。
/// 聚合提取结果：分组键、聚合调用、对应的 AST 节点。`ast` 与 `aggs` 按序平行，
/// 供 SELECT 项绑定阶段做结构匹配。
type Aggregation = (Vec<NamedExpr>, Vec<AggExpr>, Vec<Ast>);

/// 返回 (分组键, 聚合调用, 对应的 AST 节点)。
fn collect_aggregation(
    q: &Query,
    input_schema: &SchemaRef,
    format: &dyn TableFormat,
) -> Result<Aggregation, PlanError> {
    let mut keys = Vec::new();
    for ast in &q.group_by {
        if let Some(span) = first_aggregate_span(ast) {
            return Err(PlanError::Bind {
                span,
                message: "aggregate functions are not allowed in GROUP BY".into(),
            });
        }
        let bound = bind_expr(ast, input_schema, format)?;
        let name = output_name(ast, &bound);
        keys.push(NamedExpr { expr: bound, name });
    }

    let mut aggs = Vec::new();
    let mut asts: Vec<Ast> = Vec::new();
    for item in &q.items {
        let ast = match item {
            SelectItem::Expr(ast) => ast,
            SelectItem::Wildcard(_) => continue, // agg+wildcard 的错误在投影阶段报
        };
        collect_agg_calls(ast, input_schema, &mut aggs, &mut asts, format)?;
    }
    Ok((keys, aggs, asts))
}

fn collect_agg_calls(
    ast: &Ast,
    schema: &SchemaRef,
    aggs: &mut Vec<AggExpr>,
    asts: &mut Vec<Ast>,
    format: &dyn TableFormat,
) -> Result<(), PlanError> {
    match ast {
        Ast::CountStar(_) => {
            if !aggs
                .iter()
                .any(|a| a.func == AggFunc::Count && a.arg.is_none())
            {
                aggs.push(AggExpr {
                    func: AggFunc::Count,
                    arg: None,
                    name: "count(*)".into(),
                    data_type: DataType::Int64,
                });
                asts.push(ast.clone());
            }
        }
        Ast::Aggregate { func, arg, span } => {
            let bound = bind_expr(arg, schema, format)?;
            let name = format!("{}({bound})", func_name(*func));
            if !aggs.iter().any(|a| a.name == name) {
                let data_type =
                    aggregate_type(*func, Some(&bound)).map_err(|m| PlanError::Bind {
                        span: *span,
                        message: m,
                    })?;
                aggs.push(AggExpr {
                    func: *func,
                    arg: Some(bound),
                    name,
                    data_type,
                });
                asts.push(ast.clone());
            }
        }
        Ast::Unary { expr, .. } => collect_agg_calls(expr, schema, aggs, asts, format)?,
        Ast::Binary { left, right, .. } => {
            collect_agg_calls(left, schema, aggs, asts, format)?;
            collect_agg_calls(right, schema, aggs, asts, format)?;
        }
        Ast::IsNull { expr, .. } => collect_agg_calls(expr, schema, aggs, asts, format)?,
        Ast::Between {
            expr, low, high, ..
        } => {
            collect_agg_calls(expr, schema, aggs, asts, format)?;
            collect_agg_calls(low, schema, aggs, asts, format)?;
            collect_agg_calls(high, schema, aggs, asts, format)?;
        }
        Ast::InList { expr, values, .. } => {
            collect_agg_calls(expr, schema, aggs, asts, format)?;
            for value in values {
                collect_agg_calls(value, schema, aggs, asts, format)?;
            }
        }
        Ast::Like { expr, pattern, .. } => {
            collect_agg_calls(expr, schema, aggs, asts, format)?;
            collect_agg_calls(pattern, schema, aggs, asts, format)?;
        }
        Ast::Case {
            operand,
            when_thens,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                collect_agg_calls(operand, schema, aggs, asts, format)?;
            }
            for (when, then) in when_thens {
                collect_agg_calls(when, schema, aggs, asts, format)?;
                collect_agg_calls(then, schema, aggs, asts, format)?;
            }
            if let Some(else_expr) = else_expr {
                collect_agg_calls(else_expr, schema, aggs, asts, format)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// 聚合模式里绑定 SELECT 项：与分组键结构相同的子树解析为键列，聚合调用解析为
/// 聚合输出列，其余列引用报"须出现在 GROUP BY"。
fn bind_in_agg_context(
    ast: &Ast,
    keys: &[NamedExpr],
    aggs: &[AggExpr],
    agg_asts: &[Ast],
    key_asts: &[Ast],
    format: &dyn TableFormat,
) -> Result<NamedExpr, PlanError> {
    let bound = bind_agg_subtree(ast, keys, aggs, agg_asts, key_asts, format)?;
    let name = output_name(ast, &bound);
    Ok(NamedExpr { expr: bound, name })
}

fn bind_agg_subtree(
    ast: &Ast,
    keys: &[NamedExpr],
    aggs: &[AggExpr],
    agg_asts: &[Ast],
    key_asts: &[Ast],
    format: &dyn TableFormat,
) -> Result<Expr, PlanError> {
    // 结构上等于某个分组键 → 键输出列
    if let Some(i) = key_asts.iter().position(|k| ast_same(k, ast)) {
        let key = &keys[i];
        return Ok(Expr::column(i, &key.name, key.expr.data_type()));
    }
    match ast {
        // 聚合调用 → 对应聚合输出列（收集阶段记录的 AST 按结构匹配）
        Ast::CountStar(_) | Ast::Aggregate { .. } => {
            let j = agg_asts
                .iter()
                .position(|a| ast_same(a, ast))
                .ok_or_else(|| PlanError::Internal("aggregate call not collected".into()))?;
            let idx = keys.len() + j;
            let agg = &aggs[j];
            Ok(Expr::column(idx, &agg.name, agg.data_type.clone()))
        }
        Ast::Column(ident) => Err(PlanError::Bind {
            span: ident.span,
            message: format!(
                "column '{}' must appear in the GROUP BY clause or be used in an aggregate function",
                ident.name
            ),
        }),
        Ast::QualifiedColumn {
            qualifier, name, ..
        } => Err(PlanError::Bind {
            span: qualifier.span.merge(name.span),
            message: format!(
                "column '{}.{}' must appear in the GROUP BY clause or be used in an aggregate function",
                qualifier.name, name.name
            ),
        }),
        other => bind_aggregates_only(other, keys, aggs, agg_asts, key_asts, format),
    }
}

fn bind_aggregates_only(
    ast: &Ast,
    keys: &[NamedExpr],
    aggs: &[AggExpr],
    agg_asts: &[Ast],
    key_asts: &[Ast],
    format: &dyn TableFormat,
) -> Result<Expr, PlanError> {
    match ast {
        Ast::Unary { op, expr, span } => {
            let inner = bind_agg_subtree(expr, keys, aggs, agg_asts, key_asts, format)?;
            match op {
                UnaryOp::Not => Expr::logical_not(inner).map_err(|m| PlanError::Bind {
                    span: *span,
                    message: m,
                }),
                UnaryOp::Neg => Expr::negate(inner).map_err(|m| PlanError::Bind {
                    span: *span,
                    message: m,
                }),
                UnaryOp::Pos => Ok(inner),
            }
        }
        Ast::Binary {
            left,
            op,
            right,
            span,
        } => {
            let l = bind_agg_subtree(left, keys, aggs, agg_asts, key_asts, format)?;
            let r = bind_agg_subtree(right, keys, aggs, agg_asts, key_asts, format)?;
            let op = map_op(*op);
            Expr::binary(op, l, r).map_err(|m| PlanError::Bind {
                span: *span,
                message: m,
            })
        }
        Ast::IsNull { expr, negated, .. } => Ok(Expr::is_null(
            bind_agg_subtree(expr, keys, aggs, agg_asts, key_asts, format)?,
            *negated,
        )),
        Ast::Between {
            expr,
            low,
            high,
            negated,
            span,
        } => desugar_between(
            *negated,
            *span,
            || bind_agg_subtree(expr, keys, aggs, agg_asts, key_asts, format),
            || bind_agg_subtree(low, keys, aggs, agg_asts, key_asts, format),
            || bind_agg_subtree(high, keys, aggs, agg_asts, key_asts, format),
        ),
        Ast::InList {
            expr,
            values,
            negated,
            span,
        } => desugar_in_list(
            || bind_agg_subtree(expr, keys, aggs, agg_asts, key_asts, format),
            || {
                values
                    .iter()
                    .map(|value| bind_agg_subtree(value, keys, aggs, agg_asts, key_asts, format))
                    .collect()
            },
            *negated,
            *span,
        ),
        Ast::Like {
            expr,
            pattern,
            negated,
            span,
        } => bind_like(
            bind_agg_subtree(expr, keys, aggs, agg_asts, key_asts, format)?,
            bind_agg_subtree(pattern, keys, aggs, agg_asts, key_asts, format)?,
            *negated,
            *span,
        ),
        Ast::Case {
            operand,
            when_thens,
            else_expr,
            span,
        } => {
            let operand = operand
                .as_ref()
                .map(|operand| bind_agg_subtree(operand, keys, aggs, agg_asts, key_asts, format))
                .transpose()?;
            let mut arms = Vec::with_capacity(when_thens.len());
            for (when, then) in when_thens {
                arms.push((
                    bind_agg_subtree(when, keys, aggs, agg_asts, key_asts, format)?,
                    bind_agg_subtree(then, keys, aggs, agg_asts, key_asts, format)?,
                ));
            }
            let else_expr = else_expr
                .as_ref()
                .map(|expr| bind_agg_subtree(expr, keys, aggs, agg_asts, key_asts, format))
                .transpose()?;
            bind_case(operand, arms, else_expr, *span)
        }
        Ast::Column { .. } => unreachable!("由上层 bind_agg_subtree 处理"),
        other => bind_expr(other, &Arc::new(Schema::empty()), format),
    }
}

fn map_op(op: pylon_sql::BinaryOp) -> pylon_expr::BinaryOp {
    use pylon_expr::BinaryOp as BO;
    match op {
        pylon_sql::BinaryOp::Add => BO::Add,
        pylon_sql::BinaryOp::Sub => BO::Sub,
        pylon_sql::BinaryOp::Mul => BO::Mul,
        pylon_sql::BinaryOp::Div => BO::Div,
        pylon_sql::BinaryOp::Eq => BO::Eq,
        pylon_sql::BinaryOp::NotEq => BO::NotEq,
        pylon_sql::BinaryOp::Lt => BO::Lt,
        pylon_sql::BinaryOp::LtEq => BO::LtEq,
        pylon_sql::BinaryOp::Gt => BO::Gt,
        pylon_sql::BinaryOp::GtEq => BO::GtEq,
        pylon_sql::BinaryOp::And => BO::And,
        pylon_sql::BinaryOp::Or => BO::Or,
    }
}

/// 聚合函数的输出类型（Trino 族规则，T6 硬化）。
fn aggregate_type(func: AggFunc, arg: Option<&Expr>) -> Result<DataType, String> {
    let arg_type = arg.map(|a| a.data_type());
    match func {
        AggFunc::Count => Ok(DataType::Int64),
        AggFunc::Sum => match arg_type {
            Some(DataType::Int64) => Ok(DataType::Int64),
            Some(DataType::Float64) => Ok(DataType::Float64),
            Some(DataType::Decimal128(_, s)) => Ok(DataType::Decimal128(38, s)),
            Some(t) => Err(format!("SUM expects a numeric argument, got {t}")),
            None => Err("SUM requires an argument".into()),
        },
        AggFunc::Min | AggFunc::Max => match arg_type {
            Some(t) => Ok(t),
            None => Err("MIN/MAX require an argument".into()),
        },
        AggFunc::Avg => match arg_type {
            Some(DataType::Int64) | Some(DataType::Float64) => Ok(DataType::Float64),
            Some(DataType::Decimal128(_, s)) => Ok(DataType::Decimal128(38, (s + 4).min(38))),
            Some(t) => Err(format!("AVG expects a numeric argument, got {t}")),
            None => Err("AVG requires an argument".into()),
        },
    }
}

/// 输出列名：列引用用列名，其余用绑定后表达式的 SQL 形态（Trino 同款）。
fn output_name(ast: &Ast, bound: &Expr) -> String {
    match ast {
        Ast::Column(ident) => ident.name.clone(),
        Ast::QualifiedColumn { name, .. } => name.name.clone(),
        _ => bound.to_string(),
    }
}

/// BETWEEN 脱糖的共用实现：三个绑定闭包产出左/下/上界，类型错误统一指向整段。
fn desugar_between(
    negated: bool,
    span: Span,
    x: impl FnOnce() -> Result<Expr, PlanError>,
    lo: impl FnOnce() -> Result<Expr, PlanError>,
    hi: impl FnOnce() -> Result<Expr, PlanError>,
) -> Result<Expr, PlanError> {
    use pylon_expr::BinaryOp as BO;
    let x = x()?;
    let ge = Expr::binary(BO::GtEq, x.clone(), lo()?)
        .map_err(|m| PlanError::Bind { span, message: m })?;
    let le = Expr::binary(BO::LtEq, x, hi()?).map_err(|m| PlanError::Bind { span, message: m })?;
    let both = Expr::binary(BO::And, ge, le).map_err(|m| PlanError::Bind { span, message: m })?;
    if negated {
        Expr::logical_not(both).map_err(|m| PlanError::Bind { span, message: m })
    } else {
        Ok(both)
    }
}

/// span 无关的 AST 结构相等（GROUP BY 键/聚合调用与 SELECT 项对齐用）：
/// pylon_sql::Expr 的 PartialEq 含 span，同名列在不同位置并不相等。
fn ast_same(a: &Ast, b: &Ast) -> bool {
    use Ast::*;
    match (a, b) {
        (Column(x), Column(y)) => x.name == y.name,
        (
            QualifiedColumn {
                qualifier: xq,
                name: xn,
                ..
            },
            QualifiedColumn {
                qualifier: yq,
                name: yn,
                ..
            },
        ) => xq.name == yq.name && xn.name == yn.name,
        (Number { value: x, .. }, Number { value: y, .. }) => x == y,
        (String { value: x, .. }, String { value: y, .. }) => x == y,
        (Bool { value: x, .. }, Bool { value: y, .. }) => x == y,
        (Null(_), Null(_)) => true,
        (Date { value: x, .. }, Date { value: y, .. }) => x == y,
        (
            Interval {
                value: vx,
                unit: ux,
                ..
            },
            Interval {
                value: vy,
                unit: uy,
                ..
            },
        ) => vx == vy && ux == uy,
        (
            Unary {
                op: x, expr: xe, ..
            },
            Unary {
                op: y, expr: ye, ..
            },
        ) => x == y && ast_same(xe, ye),
        (
            Binary {
                op: x,
                left: xl,
                right: xr,
                ..
            },
            Binary {
                op: y,
                left: yl,
                right: yr,
                ..
            },
        ) => x == y && ast_same(xl, yl) && ast_same(xr, yr),
        (
            IsNull {
                expr: xe,
                negated: xn,
                ..
            },
            IsNull {
                expr: ye,
                negated: yn,
                ..
            },
        ) => xn == yn && ast_same(xe, ye),
        (
            Between {
                expr: xe,
                low: xl,
                high: xh,
                negated: xn,
                ..
            },
            Between {
                expr: ye,
                low: yl,
                high: yh,
                negated: yn,
                ..
            },
        ) => xn == yn && ast_same(xe, ye) && ast_same(xl, yl) && ast_same(xh, yh),
        (
            Aggregate {
                func: x, arg: xa, ..
            },
            Aggregate {
                func: y, arg: ya, ..
            },
        ) => x == y && ast_same(xa, ya),
        (CountStar(_), CountStar(_)) => true,
        _ => false,
    }
}

// ---- 聚合探测 ----

fn item_has_aggregate(item: &SelectItem) -> bool {
    match item {
        SelectItem::Expr(ast) => first_aggregate_span(ast).is_some(),
        SelectItem::Wildcard(_) => false,
    }
}

fn first_aggregate_span_of_items(items: &[SelectItem]) -> Option<Span> {
    items.iter().filter_map(item_has_aggregate_span).next()
}

fn item_has_aggregate_span(item: &SelectItem) -> Option<Span> {
    match item {
        SelectItem::Expr(ast) => first_aggregate_span(ast),
        SelectItem::Wildcard(_) => None,
    }
}

/// 先序遍历找第一个聚合调用的位置。
fn first_aggregate_span(ast: &Ast) -> Option<Span> {
    match ast {
        Ast::Aggregate { span, .. } | Ast::CountStar(span) => Some(*span),
        Ast::Unary { expr, .. } | Ast::IsNull { expr, .. } => first_aggregate_span(expr),
        Ast::Binary { left, right, .. } => {
            first_aggregate_span(left).or_else(|| first_aggregate_span(right))
        }
        Ast::Between {
            expr, low, high, ..
        } => first_aggregate_span(expr)
            .or_else(|| first_aggregate_span(low))
            .or_else(|| first_aggregate_span(high)),
        _ => None,
    }
}
