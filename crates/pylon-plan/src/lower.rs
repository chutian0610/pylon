//! AST → LogicalPlan 绑定（analysis）：列名解析、类型推断（含隐式转换物化为
//! Cast）、聚合提取与 GROUP BY 合法性、BETWEEN 脱糖。所有用户可见错误带 Span。

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef};
use pylon_expr::{
    Expr, IntervalUnit, Scalar, SharedBool, SharedList, SharedScalar, parse_interval, parse_number,
    ymd_to_date32,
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
    pub(crate) value: SubqueryValue,
    pub(crate) logical: LogicalPlan,
    pub(crate) children: Vec<SubqueryLogicalPlan>,
}

pub(crate) enum SubqueryValue {
    Bool(SharedBool),
    Scalar(SharedScalar),
    List(SharedList),
}

thread_local! {
    static SUBQUERY_PLANS: RefCell<Vec<SubqueryLogicalPlan>> = const { RefCell::new(Vec::new()) };
    static CURRENT_CTES: RefCell<BTreeMap<String, LogicalPlan>> = const { RefCell::new(BTreeMap::new()) };
}

struct CteScopeGuard(Option<BTreeMap<String, LogicalPlan>>);

impl Drop for CteScopeGuard {
    fn drop(&mut self) {
        if let Some(saved) = self.0.take() {
            CURRENT_CTES.with_borrow_mut(|current| *current = saved);
        }
    }
}

/// 查询 lowering 入口（语句分派在 [`crate::plan_inner`]，SHOW/DESCRIBE 不走到这）。
pub(crate) fn lower(
    query: &Query,
    format: &dyn TableFormat,
) -> Result<BoundLogicalPlan, PlanError> {
    clear_subquery_plans();
    let logical = lower_query(query, format, CURRENT_CTES.with_borrow(|c| c.clone()))?;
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

fn lower_exists_subquery(query: &Query, format: &dyn TableFormat) -> Result<SharedBool, PlanError> {
    let value = SharedBool::new(false);
    let logical = lower_query(query, format, CURRENT_CTES.with_borrow(|c| c.clone()))?;
    let children = take_subquery_plans();
    let plan = SubqueryLogicalPlan {
        value: SubqueryValue::Bool(value.clone()),
        logical,
        children,
    };
    SUBQUERY_PLANS.with_borrow_mut(|plans| plans.push(plan));
    Ok(value)
}

fn lower_scalar_subquery(
    query: &Query,
    format: &dyn TableFormat,
) -> Result<(SharedScalar, DataType), PlanError> {
    let logical = lower_query(query, format, CURRENT_CTES.with_borrow(|c| c.clone()))?;
    let schema = logical.schema();
    if schema.fields().len() != 1 {
        return Err(PlanError::Bind {
            span: query.span(),
            message: "scalar subquery must return exactly one column".into(),
        });
    }
    let value = SharedScalar::new(None);
    let children = take_subquery_plans();
    SUBQUERY_PLANS.with_borrow_mut(|plans| {
        plans.push(SubqueryLogicalPlan {
            value: SubqueryValue::Scalar(value.clone()),
            logical,
            children,
        })
    });
    Ok((value, schema.field(0).data_type().clone()))
}

fn lower_in_subquery(query: &Query, format: &dyn TableFormat) -> Result<SharedList, PlanError> {
    let logical = lower_query(query, format, CURRENT_CTES.with_borrow(|c| c.clone()))?;
    let schema = logical.schema();
    if schema.fields().len() != 1 {
        return Err(PlanError::Bind {
            span: query.span(),
            message: "IN subquery must return exactly one column".into(),
        });
    }
    let value = SharedList::new(None);
    let children = take_subquery_plans();
    SUBQUERY_PLANS.with_borrow_mut(|plans| {
        plans.push(SubqueryLogicalPlan {
            value: SubqueryValue::List(value.clone()),
            logical,
            children,
        })
    });
    Ok(value)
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
    let saved_ctes = CURRENT_CTES.with_borrow(|current| current.clone());
    let _cte_guard = CteScopeGuard(Some(saved_ctes));
    CURRENT_CTES.with_borrow_mut(|current| *current = ctes.clone());
    let (source, left_schema) = bound_source(&q.from, format, &ctes)?;
    let mut current_schema = Arc::new(arrow::datatypes::Schema::new(tagged_fields(
        &left_schema,
        &source_label(&q.from),
    )));
    let mut current = source;
    for join_ast in &q.joins {
        let (right_plan, right_schema) = bound_source(&join_ast.right, format, &ctes)?;
        let left_width = current_schema.fields().len();
        let mut fields = current_schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        fields.extend(tagged_fields(&right_schema, &source_label(&join_ast.right)));
        match join_ast.kind {
            JoinKind::Left => {
                for field in &mut fields[left_width..] {
                    *field = field.clone().with_nullable(true);
                }
            }
            JoinKind::Right => {
                for field in &mut fields[..left_width] {
                    *field = field.clone().with_nullable(true);
                }
            }
            JoinKind::Inner => {}
        }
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
    if !q.comma_joins.is_empty() {
        let mut comma_sources = Vec::with_capacity(q.comma_joins.len());
        for table in &q.comma_joins {
            let (plan, schema) = bound_source(table, format, &ctes)?;
            comma_sources.push((plan, schema));
        }
        let base_width = current_schema.fields().len();
        let offsets: Vec<usize> = {
            let mut offsets = Vec::with_capacity(comma_sources.len());
            let mut cum = base_width;
            for (_, schema) in &comma_sources {
                offsets.push(cum);
                cum += schema.fields().len();
            }
            offsets
        };
        let widths: Vec<usize> = comma_sources
            .iter()
            .map(|(_, schema)| schema.fields().len())
            .collect();
        let mut all_fields = current_schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        for (i, (_, schema)) in comma_sources.iter().enumerate() {
            all_fields.extend(tagged_fields(schema, &source_label(&q.comma_joins[i])));
        }
        let all_schema = Arc::new(Schema::new(all_fields));
        let connectivity_predicates = q
            .selection
            .as_ref()
            .map(|selection| {
                bind_expr(selection, &all_schema, format).map(|predicate| {
                    let mut conjuncts = Vec::new();
                    split_conjuncts(predicate, &mut conjuncts);
                    conjuncts
                })
            })
            .transpose()?
            .unwrap_or_default();
        let mut order: Vec<usize> = Vec::with_capacity(q.comma_joins.len());
        {
            let mut remaining: Vec<usize> = (0..q.comma_joins.len()).collect();
            while !remaining.is_empty() {
                let position = remaining
                    .iter()
                    .position(|&i| {
                        let start = offsets[i];
                        let end = start + widths[i];
                        connectivity_predicates.iter().any(|predicate| {
                            let refs = predicate.column_refs();
                            let has_self = refs.iter().any(|index| *index >= start && *index < end);
                            let has_connected = refs.iter().any(|index| *index < base_width)
                                || order.iter().any(|&j| {
                                    let js = offsets[j];
                                    let je = js + widths[j];
                                    refs.iter().any(|index| *index >= js && *index < je)
                                });
                            has_self && has_connected
                        })
                    })
                    .ok_or_else(|| PlanError::Bind {
                        span: q.comma_joins.iter().map(|t| t.span()).fold(Span::new(0, 0), Span::merge),
                        message: "comma JOIN requires a WHERE predicate that connects it to the prior tables".to_string(),
                    })?;
                let table_index = remaining.remove(position);
                order.push(table_index);
            }
        }
        let ordered_sources: Vec<(LogicalPlan, SchemaRef)> =
            order.iter().map(|&i| comma_sources[i].clone()).collect();
        let ordered_tables: Vec<&pylon_sql::ast::TableRef> =
            order.iter().map(|&i| &q.comma_joins[i]).collect();
        let mut all_fields = current_schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        for (table, (_, schema)) in ordered_tables.iter().zip(&ordered_sources) {
            all_fields.extend(tagged_fields(schema, &source_label(table)));
        }
        let all_schema = Arc::new(Schema::new(all_fields));
        let predicates = q
            .selection
            .as_ref()
            .map(|selection| {
                bind_expr(selection, &all_schema, format).map(|predicate| {
                    let mut conjuncts = Vec::new();
                    split_conjuncts(predicate, &mut conjuncts);
                    conjuncts
                })
            })
            .transpose()?
            .unwrap_or_default();
        let mut sources: Vec<String> = Vec::new();
        for field in current_schema.fields() {
            let source = field_source(field).to_string();
            if !sources
                .iter()
                .any(|seen| seen.eq_ignore_ascii_case(&source))
            {
                sources.push(source);
            }
        }
        let mut order: Vec<usize> = Vec::with_capacity(q.comma_joins.len());
        let mut remaining: Vec<usize> = (0..q.comma_joins.len()).collect();
        while !remaining.is_empty() {
            let position = remaining
                .iter()
                .position(|&i| {
                    let start = offsets[i];
                    let end = start + widths[i];
                    predicates.iter().any(|predicate| {
                        let refs = predicate.column_refs();
                        let has_joined = refs.iter().any(|index| *index < start);
                        let has_self = refs.iter().any(|index| *index >= start && *index < end);
                        has_joined && has_self
                    })
                })
                .ok_or_else(|| PlanError::Bind {
                    span: q
                        .comma_joins
                        .iter()
                        .map(|t| t.span())
                        .fold(Span::new(0, 0), Span::merge),
                    message:
                        "comma JOIN requires a WHERE predicate that connects it to the prior tables"
                            .to_string(),
                })?;
            let table_index = remaining.remove(position);
            order.push(table_index);
        }
        for (table, (right_plan, right_schema)) in ordered_tables.into_iter().zip(ordered_sources) {
            let right_source = source_label(table);
            let mut fields = current_schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>();
            fields.extend(tagged_fields(&right_schema, &right_source));
            let schema = Arc::new(Schema::new(fields));
            let right_width = right_schema.fields().len();
            let left_width = schema.fields().len() - right_width;
            sources.push(right_source.clone());
            let available = sources.iter().map(String::as_str).collect::<Vec<_>>();
            let on = predicates
                .iter()
                .filter(|predicate| {
                    let refs = predicate.column_refs();
                    if refs.is_empty() {
                        return false;
                    }
                    let mut has_left = false;
                    let mut has_right = false;
                    for index in refs {
                        if index >= schema.fields().len() {
                            return false;
                        }
                        let source = field_source(schema.field(index));
                        if !available
                            .iter()
                            .any(|left| left.eq_ignore_ascii_case(source))
                        {
                            return false;
                        }
                        has_left |= index < left_width;
                        has_right |= index >= left_width;
                    }
                    has_left && has_right
                })
                .cloned()
                .reduce(|left, right| {
                    Expr::binary(pylon_expr::BinaryOp::And, left, right)
                        .unwrap_or_else(|_| unreachable!("AND of two predicates is valid"))
                })
                .ok_or_else(|| PlanError::Bind {
                    span: table.span(),
                    message:
                        "comma JOIN requires a WHERE predicate that connects it to the prior tables"
                            .to_string(),
                })?;
            let span = table.span();
            let (probe_keys, build_keys, residual) =
                extract_hash_join(on, left_width, span, JoinKind::Inner)?;
            current = LogicalPlan::Join {
                kind: JoinKind::Inner,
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
            SelectItem::Aliased {
                expr: ast, alias, ..
            } => {
                if agg_mode {
                    let mut named = bind_in_agg_context(
                        ast,
                        &agg_keys,
                        &agg_calls,
                        &agg_asts,
                        &q.group_by,
                        format,
                    )?;
                    named.name = alias.name.clone();
                    exprs.push(named);
                } else {
                    let bound = bind_expr(ast, &input.schema(), format)?;
                    exprs.push(NamedExpr {
                        expr: bound,
                        name: alias.name.clone(),
                    });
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

fn field_source(field: &arrow::datatypes::Field) -> &str {
    field
        .metadata()
        .get(SOURCE_METADATA_KEY)
        .map(String::as_str)
        .unwrap_or_default()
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
    split_conjuncts(on.clone(), &mut conjuncts);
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
        let Some(join_key) = find_connecting_equality(&on, left_width) else {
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
        };
        let (probe_key, build_key) = join_key;
        probe_keys.push(probe_key);
        build_keys.push(remap_right_columns(build_key, left_width));
        residual.clear();
        residual.push(on);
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
        Expr::Extract {
            unit,
            expr,
            data_type,
        } => Expr::Extract {
            unit,
            expr: Box::new(remap_right_columns(*expr, left_width)),
            data_type,
        },
        Expr::Substr {
            expr,
            start,
            length,
            data_type,
        } => Expr::Substr {
            expr: Box::new(remap_right_columns(*expr, left_width)),
            start: Box::new(remap_right_columns(*start, left_width)),
            length: length.map(|length| Box::new(remap_right_columns(*length, left_width))),
            data_type,
        },
        Expr::Subquery { value } => Expr::Subquery { value },
        Expr::ScalarSubquery { value, data_type } => Expr::ScalarSubquery { value, data_type },
        Expr::InSubquery {
            expr,
            value,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(remap_right_columns(*expr, left_width)),
            value,
            negated,
        },
    }
}

fn find_connecting_equality(
    expr: &Expr,
    left_width: usize,
) -> Option<(pylon_expr::Expr, pylon_expr::Expr)> {
    match expr {
        Expr::Binary {
            op: pylon_expr::BinaryOp::Eq,
            left,
            right,
            ..
        } => {
            let left_side =
                |refs: &[usize]| !refs.is_empty() && refs.iter().all(|index| *index < left_width);
            let right_side =
                |refs: &[usize]| !refs.is_empty() && refs.iter().all(|index| *index >= left_width);
            let lr = left.column_refs();
            let rr = right.column_refs();
            if left_side(&lr) && right_side(&rr) {
                Some(((**left).clone(), (**right).clone()))
            } else if left_side(&rr) && right_side(&lr) {
                Some(((**right).clone(), (**left).clone()))
            } else {
                None
            }
        }
        Expr::Binary {
            op: pylon_expr::BinaryOp::Or,
            left,
            right,
            ..
        } => find_connecting_equality(left, left_width)
            .or_else(|| find_connecting_equality(right, left_width)),
        Expr::Binary {
            op: pylon_expr::BinaryOp::And,
            left,
            right,
            ..
        } => find_connecting_equality(left, left_width)
            .or_else(|| find_connecting_equality(right, left_width)),
        _ => None,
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
        Ast::Extract { unit, expr, span } => {
            let inner = bind_expr_with(expr, schema, post_projection, format)?;
            let unit = match unit {
                pylon_sql::IntervalField::Year => pylon_expr::ExtractUnit::Year,
                pylon_sql::IntervalField::Month => pylon_expr::ExtractUnit::Month,
                pylon_sql::IntervalField::Day => pylon_expr::ExtractUnit::Day,
                pylon_sql::IntervalField::Hour => pylon_expr::ExtractUnit::Hour,
                pylon_sql::IntervalField::Minute => pylon_expr::ExtractUnit::Minute,
                pylon_sql::IntervalField::Second => pylon_expr::ExtractUnit::Second,
            };
            if inner.data_type() != DataType::Date32 {
                return Err(PlanError::Bind {
                    span: *span,
                    message: format!("EXTRACT expects DATE, got {}", inner.data_type()),
                });
            }
            Ok(Expr::Extract {
                unit,
                expr: Box::new(inner),
                data_type: DataType::Int64,
            })
        }
        Ast::Substr {
            expr,
            start,
            length,
            span,
        } => {
            let inner = bind_expr_with(expr, schema, post_projection, format)?;
            let start = bind_expr_with(start, schema, post_projection, format)?;
            let length = length
                .as_ref()
                .map(|length| bind_expr_with(length, schema, post_projection, format))
                .transpose()?;
            if inner.data_type() != DataType::Utf8 {
                return Err(PlanError::Bind {
                    span: *span,
                    message: format!("SUBSTR expects VARCHAR, got {}", inner.data_type()),
                });
            }
            if start.data_type() != DataType::Int64 {
                return Err(PlanError::Bind {
                    span: *span,
                    message: format!("SUBSTR start must be Int64, got {}", start.data_type()),
                });
            }
            if let Some(length) = &length
                && length.data_type() != DataType::Int64
            {
                return Err(PlanError::Bind {
                    span: *span,
                    message: format!("SUBSTR length must be Int64, got {}", length.data_type()),
                });
            }
            Ok(Expr::Substr {
                expr: Box::new(inner),
                start: Box::new(start),
                length: length.map(Box::new),
                data_type: DataType::Utf8,
            })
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
            let value = lower_exists_subquery(query, format)?;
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
        Ast::ScalarSubquery { query, span: _ } => {
            let (value, data_type) = lower_scalar_subquery(query, format)?;
            Ok(Expr::ScalarSubquery { value, data_type })
        }
        Ast::InSubquery {
            expr,
            query,
            negated,
            span,
        } => {
            let inner = bind_expr_with(expr, schema, post_projection, format)?;
            let value = lower_in_subquery(query, format)?;
            let bound = Expr::InSubquery {
                expr: Box::new(inner),
                value,
                negated: false,
            };
            if *negated {
                Expr::logical_not(bound).map_err(|message| PlanError::Bind {
                    span: *span,
                    message,
                })
            } else {
                Ok(bound)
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
            SelectItem::Aliased { expr: ast, .. } => ast,
        };
        collect_agg_calls(ast, input_schema, &mut aggs, &mut asts, format)?;
    }
    if let Some(having) = &q.having {
        collect_agg_calls(having, input_schema, &mut aggs, &mut asts, format)?;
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
                    distinct: false,
                    name: "count(*)".into(),
                    data_type: DataType::Int64,
                    partial_role: None,
                });
                asts.push(ast.clone());
            }
        }
        Ast::Aggregate {
            func,
            arg,
            distinct,
            span,
            ..
        } => {
            if *distinct && *func != AggFunc::Count {
                return Err(PlanError::Bind {
                    span: *span,
                    message: "only COUNT(DISTINCT ...) is supported".into(),
                });
            }
            let bound = bind_expr(arg, schema, format)?;
            let name = if *distinct {
                format!("{}(DISTINCT {bound})", func_name(*func))
            } else {
                format!("{}({bound})", func_name(*func))
            };
            if !aggs.iter().any(|a| a.name == name) {
                let data_type =
                    aggregate_type(*func, Some(&bound)).map_err(|m| PlanError::Bind {
                        span: *span,
                        message: m,
                    })?;
                aggs.push(AggExpr {
                    func: *func,
                    arg: Some(bound),
                    distinct: *distinct,
                    name,
                    data_type,
                    partial_role: None,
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
        Ast::Extract { expr, .. } => {
            collect_agg_calls(expr, schema, aggs, asts, format)?;
        }
        Ast::Substr {
            expr,
            start,
            length,
            ..
        } => {
            collect_agg_calls(expr, schema, aggs, asts, format)?;
            collect_agg_calls(start, schema, aggs, asts, format)?;
            if let Some(length) = length {
                collect_agg_calls(length, schema, aggs, asts, format)?;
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
        Ast::Extract { expr, span, unit } => {
            let inner = bind_agg_subtree(expr, keys, aggs, agg_asts, key_asts, format)?;
            let unit = match *unit {
                pylon_sql::IntervalField::Year => pylon_expr::ExtractUnit::Year,
                pylon_sql::IntervalField::Month => pylon_expr::ExtractUnit::Month,
                pylon_sql::IntervalField::Day => pylon_expr::ExtractUnit::Day,
                pylon_sql::IntervalField::Hour => pylon_expr::ExtractUnit::Hour,
                pylon_sql::IntervalField::Minute => pylon_expr::ExtractUnit::Minute,
                pylon_sql::IntervalField::Second => pylon_expr::ExtractUnit::Second,
            };
            if inner.data_type() != DataType::Date32 {
                return Err(PlanError::Bind {
                    span: *span,
                    message: format!("EXTRACT expects DATE, got {}", inner.data_type()),
                });
            }
            Ok(Expr::Extract {
                unit,
                expr: Box::new(inner),
                data_type: DataType::Int64,
            })
        }
        Ast::Substr {
            expr,
            start,
            length,
            span,
        } => {
            let inner = bind_agg_subtree(expr, keys, aggs, agg_asts, key_asts, format)?;
            let start = bind_agg_subtree(start, keys, aggs, agg_asts, key_asts, format)?;
            let length = length
                .as_ref()
                .map(|length| bind_agg_subtree(length, keys, aggs, agg_asts, key_asts, format))
                .transpose()?;
            if inner.data_type() != DataType::Utf8 {
                return Err(PlanError::Bind {
                    span: *span,
                    message: format!("SUBSTR expects VARCHAR, got {}", inner.data_type()),
                });
            }
            if start.data_type() != DataType::Int64 {
                return Err(PlanError::Bind {
                    span: *span,
                    message: format!("SUBSTR start must be Int64, got {}", start.data_type()),
                });
            }
            if let Some(length) = &length
                && length.data_type() != DataType::Int64
            {
                return Err(PlanError::Bind {
                    span: *span,
                    message: format!("SUBSTR length must be Int64, got {}", length.data_type()),
                });
            }
            Ok(Expr::Substr {
                expr: Box::new(inner),
                start: Box::new(start),
                length: length.map(Box::new),
                data_type: DataType::Utf8,
            })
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
        (
            Case {
                operand: xo,
                when_thens: xa,
                else_expr: xe,
                ..
            },
            Case {
                operand: yo,
                when_thens: ya,
                else_expr: ye,
                ..
            },
        ) => {
            let operand_same = match (xo, yo) {
                (Some(a), Some(b)) => ast_same(a, b),
                (None, None) => true,
                _ => false,
            };
            let arms_same = xa.len() == ya.len()
                && xa
                    .iter()
                    .zip(ya)
                    .all(|((aw, at), (bw, bt))| ast_same(aw, bw) && ast_same(at, bt));
            let else_same = match (xe, ye) {
                (Some(a), Some(b)) => ast_same(a, b),
                (None, None) => true,
                _ => false,
            };
            operand_same && arms_same && else_same
        }
        (
            Like {
                expr: xe,
                pattern: xp,
                negated: xn,
                ..
            },
            Like {
                expr: ye,
                pattern: yp,
                negated: yn,
                ..
            },
        ) => xn == yn && ast_same(xe, ye) && ast_same(xp, yp),
        (
            InList {
                expr: xe,
                values: xvs,
                negated: xn,
                ..
            },
            InList {
                expr: ye,
                values: yvs,
                negated: yn,
                ..
            },
        ) => {
            xn == yn
                && ast_same(xe, ye)
                && xvs.len() == yvs.len()
                && xvs.iter().zip(yvs).all(|(xv, yv)| ast_same(xv, yv))
        }
        (
            Extract {
                unit: xu, expr: xe, ..
            },
            Extract {
                unit: yu, expr: ye, ..
            },
        ) => xu == yu && ast_same(xe, ye),
        (
            Substr {
                expr: xe,
                start: xs,
                length: xl,
                ..
            },
            Substr {
                expr: ye,
                start: ys,
                length: yl,
                ..
            },
        ) => {
            let length_same = match (xl, yl) {
                (Some(a), Some(b)) => ast_same(a, b),
                (None, None) => true,
                _ => false,
            };
            ast_same(xe, ye) && ast_same(xs, ys) && length_same
        }
        _ => false,
    }
}

// ---- 聚合探测 ----

fn item_has_aggregate(item: &SelectItem) -> bool {
    match item {
        SelectItem::Expr(ast) => first_aggregate_span(ast).is_some(),
        SelectItem::Wildcard(_) => false,
        SelectItem::Aliased { expr: ast, .. } => first_aggregate_span(ast).is_some(),
    }
}

fn first_aggregate_span_of_items(items: &[SelectItem]) -> Option<Span> {
    items.iter().filter_map(item_has_aggregate_span).next()
}

fn item_has_aggregate_span(item: &SelectItem) -> Option<Span> {
    match item {
        SelectItem::Expr(ast) => first_aggregate_span(ast),
        SelectItem::Wildcard(_) => None,
        SelectItem::Aliased { expr: ast, .. } => first_aggregate_span(ast),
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
