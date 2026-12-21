//! Planner 测试（M1/T3）：绑定、三条优化规则的计划快照、物理 lowering、
//! 带位置错误。快照断言走 [`pylon_plan::render`]，与 `--explain` 同一渲染。

use std::sync::Arc;

use arrow::array::AsArray;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use futures_util::StreamExt;
use pylon_expr::serde::WireDataType;
use pylon_plan::{
    Operator, PartialAggKind, PartialAggregateEnvelope, PartialAggregateField, PlanError,
    execute_metadata, plan, plan_explain, plan_metadata, render,
};
use pylon_sql::{AggFunc, JoinKind, Span};
use pylon_table::testing::{FixtureSpec, write_fixture_table};
use pylon_table::{ParquetDirFormat, ScanPlan, TableError, TableFormat};

fn fixture() -> (tempfile::TempDir, ParquetDirFormat) {
    let dir = tempfile::tempdir().unwrap();
    write_fixture_table(
        dir.path(),
        "t",
        FixtureSpec {
            files: 2,
            rows_per_file: 10,
        },
    )
    .unwrap();
    let format = ParquetDirFormat::new(dir.path());
    (dir, format)
}

fn names(schema: &Schema) -> Vec<&str> {
    schema.fields().iter().map(|f| f.name().as_str()).collect()
}

/// 优化后的逻辑计划文本（做规则断言用）。
fn after(sql: &str, format: &ParquetDirFormat) -> String {
    render::logical(&plan_explain(sql, format).unwrap().logical_after)
}

fn physical_text(sql: &str, format: &ParquetDirFormat) -> String {
    render::physical(&plan_explain(sql, format).unwrap().pipeline.unwrap())
}

// ---- 既有行为：投影 + LIMIT（T1 基线不回归）----

#[test]
fn subset_in_table_order_needs_no_project_op() {
    let (_dir, format) = fixture();
    let p = plan("SELECT a, b FROM t LIMIT 10", &format).unwrap();
    assert_eq!(p.table, "t");
    assert_eq!(p.scan.projection, vec![0, 1]);
    assert_eq!(p.scan.splits.len(), 2);
    assert_eq!(names(&p.scan_schema), ["a", "b"]);
    assert_eq!(names(&p.output_schema), ["a", "b"]);
    assert!(p.ops.is_empty(), "{:?}", p.ops);
    assert_eq!(p.limit, Some(10));
}

#[test]
fn reordered_and_duplicated_columns_get_project_op() {
    let (_dir, format) = fixture();
    let p = plan("SELECT c, a, c FROM t", &format).unwrap();
    assert_eq!(p.scan.projection, vec![0, 2]);
    assert_eq!(names(&p.scan_schema), ["a", "c"]);
    assert_eq!(names(&p.output_schema), ["c", "a", "c"]);
    assert_eq!(
        physical_text("SELECT c, a, c FROM t", &format),
        "Pipeline scan=t [a, c] splits=2\n  Project [c, a, c]\n"
    );
    assert_eq!(p.limit, None);
}

#[test]
fn select_alias_names_projection_and_supports_order_alias() {
    let (_dir, format) = fixture();
    let p = plan(
        "SELECT a + 1 AS doubled FROM t ORDER BY doubled LIMIT 1",
        &format,
    )
    .unwrap();
    assert_eq!(names(&p.output_schema), ["doubled"]);
    assert_eq!(
        physical_text(
            "SELECT a + 1 AS doubled FROM t ORDER BY doubled LIMIT 1",
            &format
        ),
        "Pipeline scan=t [a] splits=2\n  Project [a + 1]\n  Sort [doubled ASC]\n  Limit 1\n"
    );
}

#[test]
fn plans_extract_substr_and_count_distinct() {
    let (_dir, format) = fixture();
    let p = plan(
        "SELECT SUBSTR(b, 2, 2) AS prefix, COUNT(DISTINCT a) FROM t GROUP BY b",
        &format,
    )
    .unwrap();
    let physical = physical_text(
        "SELECT SUBSTR(b, 2, 2) AS prefix, COUNT(DISTINCT a) FROM t GROUP BY b",
        &format,
    );
    assert_eq!(names(&p.output_schema), ["prefix", "count(DISTINCT a)"]);
    assert!(physical.contains("Aggregate"), "{physical}");
}

#[test]
fn partial_aggregate_envelope_round_trips_arrow_schema() {
    let (_dir, format) = fixture();
    let pipeline = plan(
        "SELECT b, COUNT(DISTINCT a), COUNT(*), SUM(c), MIN(c), MAX(c), AVG(c) FROM t GROUP BY b",
        &format,
    )
    .unwrap();
    let spec = pipeline.aggregate.clone().unwrap();
    let envelope = PartialAggregateEnvelope::try_from(&spec).unwrap();

    assert_eq!(envelope.keys.len(), 1);
    assert_eq!(
        envelope
            .values
            .iter()
            .map(|value| value.kind)
            .collect::<Vec<_>>(),
        [
            PartialAggKind::CountDistinct,
            PartialAggKind::Count,
            PartialAggKind::Sum,
            PartialAggKind::Min,
            PartialAggKind::Max,
            PartialAggKind::AvgSum,
            PartialAggKind::AvgCount,
        ]
    );

    let schema = pylon_plan::partial_aggregate_schema(&spec).unwrap();
    let round_trip = PartialAggregateEnvelope::from_schema(&schema)
        .unwrap()
        .expect("partial schema metadata");
    assert_eq!(round_trip, envelope);
    assert_eq!(round_trip.schema().unwrap().as_ref(), schema.as_ref());
}

#[test]
fn partial_aggregate_envelope_round_trips_key_type_matrix() {
    let key_types = [
        DataType::Boolean,
        DataType::Date32,
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Decimal128(10, 2),
    ];
    let envelope = PartialAggregateEnvelope {
        keys: key_types
            .iter()
            .enumerate()
            .map(|(index, data_type)| PartialAggregateField {
                name: format!("pylon_key_{index}"),
                data_type: WireDataType::try_from(data_type).unwrap(),
            })
            .collect(),
        values: Vec::new(),
    };

    let schema = envelope.schema().unwrap();
    let round_trip = PartialAggregateEnvelope::from_schema(&schema)
        .unwrap()
        .expect("partial schema metadata");
    assert_eq!(round_trip, envelope);
    assert_eq!(round_trip.schema().unwrap(), schema);
}

#[test]
fn partial_aggregate_spec_outputs_every_kind_in_order() {
    let (_dir, format) = fixture();
    let pipeline = plan(
        "SELECT b, COUNT(DISTINCT a), COUNT(*), SUM(c), MIN(c), MAX(c), AVG(c) FROM t GROUP BY b",
        &format,
    )
    .unwrap();
    let final_spec = pipeline.aggregate.clone().unwrap();
    let partial = pylon_plan::partial_aggregate_spec(&final_spec).unwrap();

    assert_eq!(
        partial
            .aggs
            .iter()
            .map(|agg| agg.partial_role)
            .collect::<Vec<_>>(),
        [
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::CountDistinct
            )),
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::Count
            )),
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::Sum
            )),
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::Min
            )),
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::Max
            )),
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::AvgSum
            )),
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::AvgCount
            )),
        ]
    );
    assert_eq!(
        pylon_plan::partial_aggregate_schema(&partial)
            .unwrap()
            .as_ref(),
        partial.schema.as_ref()
    );
}

#[test]
fn partial_aggregate_merge_functions_cover_every_kind() {
    let expectations = [
        (PartialAggKind::CountDistinct, AggFunc::Count),
        (PartialAggKind::Count, AggFunc::Sum),
        (PartialAggKind::Sum, AggFunc::Sum),
        (PartialAggKind::Min, AggFunc::Min),
        (PartialAggKind::Max, AggFunc::Max),
        (PartialAggKind::AvgSum, AggFunc::Sum),
        (PartialAggKind::AvgCount, AggFunc::Sum),
    ];

    assert!(
        expectations
            .iter()
            .all(|(kind, expected)| kind.merge_func() == *expected)
    );
}

#[test]
fn partial_aggregate_spec_uses_typed_output_roles() {
    let (_dir, format) = fixture();
    let pipeline = plan(
        "SELECT b, COUNT(DISTINCT a), COUNT(*) FROM t GROUP BY b",
        &format,
    )
    .unwrap();
    let spec = pipeline.aggregate.clone().unwrap();
    let partial = pylon_plan::partial_aggregate_spec(&spec).unwrap();

    assert_eq!(
        partial
            .aggs
            .iter()
            .map(|agg| agg.partial_role)
            .collect::<Vec<_>>(),
        [
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::CountDistinct
            )),
            Some(pylon_plan::PartialAggregateRole::Output(
                PartialAggKind::Count
            )),
        ]
    );
    assert_eq!(
        pylon_plan::partial_aggregate_schema(&partial)
            .unwrap()
            .as_ref(),
        partial.schema.as_ref()
    );
}

#[test]
fn rejects_non_count_distinct_aggregates() {
    let (_dir, format) = fixture();
    let error = plan("SELECT SUM(DISTINCT a) FROM t", &format).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("only COUNT(DISTINCT ...) is supported"),
        "{error}"
    );
}

#[test]
fn wildcard_selects_all_columns_without_project_op() {
    let (_dir, format) = fixture();
    let p = plan("SELECT * FROM t", &format).unwrap();
    assert_eq!(p.scan.projection, vec![0, 1, 2]);
    assert_eq!(names(&p.output_schema), ["a", "b", "c"]);
    assert!(p.ops.is_empty());
}

#[test]
fn inner_join_plans_probe_and_build_scans() {
    let dir = tempfile::tempdir().unwrap();
    write_fixture_table(
        dir.path(),
        "join_left",
        FixtureSpec {
            files: 2,
            rows_per_file: 10,
        },
    )
    .unwrap();
    write_fixture_table(
        dir.path(),
        "join_right",
        FixtureSpec {
            files: 1,
            rows_per_file: 5,
        },
    )
    .unwrap();
    let format = ParquetDirFormat::new(dir.path());
    let pipeline = plan(
        "SELECT l.a FROM join_left l JOIN join_right r ON l.a = r.a",
        &format,
    )
    .unwrap();
    assert_eq!(pipeline.table, "join_left");
    let join = &pipeline.join_stages[0].spec;
    assert_eq!(join.probe_keys.len(), 1);
    assert_eq!(join.build_keys.len(), 1);
    assert!(pipeline.join_stages[0].build_scan.is_some());
    let text = physical_text(
        "SELECT l.a FROM join_left l JOIN join_right r ON l.a = r.a",
        &format,
    );
    assert!(text.contains("InnerHashJoin"), "{text}");
}

#[test]
fn chained_join_plans_one_stage_per_join_edge() {
    let dir = tempfile::tempdir().unwrap();
    for table in ["join_left", "join_middle", "join_right"] {
        write_fixture_table(
            dir.path(),
            table,
            FixtureSpec {
                files: 1,
                rows_per_file: 1,
            },
        )
        .unwrap();
    }
    let format = ParquetDirFormat::new(dir.path());
    let pipeline = plan(
        "SELECT l.a FROM join_left l JOIN join_middle m ON l.a = m.a \
         LEFT JOIN join_right r ON m.a = r.a",
        &format,
    )
    .unwrap();
    assert_eq!(pipeline.join_stages.len(), 2);
    assert_eq!(pipeline.join_stages[0].spec.kind, JoinKind::Inner);
    assert_eq!(pipeline.join_stages[1].spec.kind, JoinKind::Left);
    assert_eq!(pipeline.join_stages[0].build_table, "join_middle");
    assert_eq!(pipeline.join_stages[1].build_table, "join_right");
}

#[test]
fn comma_joins_bind_connecting_where_predicates_per_edge() {
    let dir = tempfile::tempdir().unwrap();
    for table in ["join_left", "join_middle", "join_right"] {
        write_fixture_table(
            dir.path(),
            table,
            FixtureSpec {
                files: 1,
                rows_per_file: 1,
            },
        )
        .unwrap();
    }
    let format = ParquetDirFormat::new(dir.path());
    let pipeline = plan(
        "SELECT l.a FROM join_left l, join_middle m, join_right r \
         WHERE l.a = m.a AND m.a = r.a",
        &format,
    )
    .unwrap();
    assert_eq!(pipeline.join_stages.len(), 2);
    assert_eq!(pipeline.join_stages[0].build_table, "join_middle");
    assert_eq!(pipeline.join_stages[1].build_table, "join_right");
}

#[test]
fn duplicate_unqualified_join_columns_are_ambiguous() {
    let dir = tempfile::tempdir().unwrap();
    write_fixture_table(
        dir.path(),
        "join_left",
        FixtureSpec {
            files: 1,
            rows_per_file: 1,
        },
    )
    .unwrap();
    write_fixture_table(
        dir.path(),
        "join_right",
        FixtureSpec {
            files: 1,
            rows_per_file: 1,
        },
    )
    .unwrap();
    let format = ParquetDirFormat::new(dir.path());
    let error = plan(
        "SELECT a FROM join_left l JOIN join_right r ON l.a = r.a",
        &format,
    )
    .unwrap_err();
    assert!(matches!(error, PlanError::AmbiguousColumn { .. }));
}

#[test]
fn column_names_resolve_case_insensitively_to_schema_name() {
    let (_dir, format) = fixture();
    let p = plan("SELECT A FROM t", &format).unwrap();
    assert_eq!(p.scan.projection, vec![0]);
    assert_eq!(names(&p.output_schema), ["a"]);
}

// ---- 规则 1：常量折叠 ----

#[test]
fn constant_folds_in_predicate_and_projection() {
    let (_dir, format) = fixture();
    let text = after("SELECT a FROM t WHERE a > 1 + 2", &format);
    assert!(
        text.contains("Filter (a > 3)"),
        "1 + 2 应折叠为 3：\n{text}"
    );
    assert!(!text.contains("1 + 2"), "折叠后不应残留原式：\n{text}");

    let text = after("SELECT 1 + 2 FROM t", &format);
    assert!(
        text.contains("Project [3 AS 1 + 2]"),
        "常量折叠生效、输出名保留原文：\n{text}"
    );
}

#[test]
fn fold_eliminates_true_conjunct() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM t WHERE a > 0 AND 1 = 1";
    let text = after(sql, &format);
    assert!(
        text.contains("Filter (a > 0)"),
        "恒真合取项应被折叠掉：\n{text}"
    );
}

// ---- 规则 2：投影裁剪 ----

#[test]
fn pruning_keeps_only_referenced_columns() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM t WHERE c > 1.5";
    let text = after(sql, &format);
    assert!(
        text.contains("Scan t [a, c]"),
        "未被引用的 b 不应出现在 scan：\n{text}"
    );
    let p = plan(sql, &format).unwrap();
    assert_eq!(p.scan.projection, vec![0, 2]);
}

#[test]
fn pruning_remaps_expression_indices() {
    let (_dir, format) = fixture();
    // scan 投影裁剪后表达式索引须随之重映射
    let p = plan("SELECT c * 2 FROM t WHERE c > 0.5", &format).unwrap();
    assert_eq!(p.scan.projection, vec![2]);
    assert_eq!(
        physical_text("SELECT c * 2 FROM t WHERE c > 0.5", &format),
        "Pipeline scan=t [c] splits=2\n  Filter (c > 0.5)\n  Project [c * 2]\n"
    );
}

// ---- 规则 3：谓词下推 ----

#[test]
fn simple_comparisons_are_pushed_into_scan_hints() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM t WHERE a > 5 AND b = 'x'";
    let text = after(sql, &format);
    assert!(
        text.contains("pushed=[a > 5 AND b = 'x']"),
        "简单比较应进入 scan 下推提示：\n{text}"
    );
    // 残差 Filter 保留（提示非精确，正确性由它保证）
    assert!(text.contains("Filter (a > 5 AND b = 'x')"), "{text}");
}

#[test]
fn folded_comparison_pushes_like_q1_shape() {
    let (_dir, format) = fixture();
    // 比较右侧折叠成标量后即可下推（TPC-H Q1 的 date-interval 同构形态）
    let sql = "SELECT a FROM t WHERE a >= 10 - 3";
    let text = after(sql, &format);
    assert!(text.contains("pushed=[a >= 7]"), "{text}");
}

#[test]
fn non_pushable_conjuncts_stay_residual_only() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM t WHERE a + 1 > 5 AND a IS NULL";
    let text = after(sql, &format);
    assert!(
        !text.contains("pushed="),
        "无 `列 op 标量` 形态的谓词不应下推：\n{text}"
    );
    assert!(text.contains("Filter"), "{text}");
}

// ---- BETWEEN 脱糖 ----

#[test]
fn between_desugars_to_two_comparisons() {
    let (_dir, format) = fixture();
    let text = after("SELECT a FROM t WHERE a BETWEEN 1 AND 3", &format);
    assert!(
        text.contains("a >= 1 AND a <= 3"),
        "BETWEEN 应脱糖为 >= AND <=：\n{text}"
    );
    assert!(text.contains("pushed=[a >= 1 AND a <= 3]"), "{text}");
}

// ---- 物理计划：WHERE / 表达式投影实际可执行形态 ----

#[test]
fn where_becomes_filter_operator() {
    let (_dir, format) = fixture();
    let p = plan("SELECT a FROM t WHERE a > 5", &format).unwrap();
    assert_eq!(p.scan.projection, vec![0]);
    assert_eq!(p.ops.len(), 1);
    assert!(matches!(&p.ops[0], Operator::Filter { .. }));
    assert_eq!(p.limit, None);
}

#[test]
fn arithmetic_projection_becomes_project_operator() {
    let (_dir, format) = fixture();
    let p = plan("SELECT a + a FROM t LIMIT 4", &format).unwrap();
    assert_eq!(p.scan.projection, vec![0]);
    assert!(matches!(&p.ops[0], Operator::Project { .. }), "{:?}", p.ops);
    assert_eq!(names(&p.output_schema), ["a + a"]);
    assert_eq!(p.limit, Some(4));
}

// ---- 优化前后两级计划（--explain 的数据源）----

#[test]
fn explain_keeps_both_logical_levels() {
    let (_dir, format) = fixture();
    let e = plan_explain("SELECT a FROM t WHERE a > 1 + 2", &format).unwrap();
    let before = render::logical(&e.logical_before);
    let after_text = render::logical(&e.logical_after);
    assert!(before.contains("1 + 2"), "优化前保留原式：\n{before}");
    assert!(after_text.contains("a > 3"), "优化后已折叠：\n{after_text}");
    assert_eq!(
        render::physical(&e.pipeline.unwrap()),
        "Pipeline scan=t [a] splits=2\n  Filter (a > 3)\n"
    );
}

// ---- 绑定/校验错误：带位置 ----

#[test]
fn unknown_column_carries_span() {
    let (_dir, format) = fixture();
    let sql = "SELECT a, zz FROM t";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::ColumnNotFound { ident } if ident.name == "zz" && ident.span == Span::new(10, 12)),
        "{err:?}"
    );
    assert!(err.render(sql).contains("line 1, column 11"));
}

#[test]
fn unknown_table_carries_span() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM nope";
    let err = plan(sql, &format).unwrap_err();
    assert!(matches!(&err, PlanError::TableNotFound { ident } if ident.name == "nope"));
    assert!(err.render(sql).contains("line 1, column 15"));
}

#[test]
fn type_mismatch_is_a_positional_bind_error() {
    let (_dir, format) = fixture();
    let sql = "SELECT a + b FROM t";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { span, message } if *span == Span::new(7, 12) && message.contains("cannot apply + to Int64 and Utf8")),
        "{err:?}"
    );
    let rendered = err.render(sql);
    assert!(rendered.contains("line 1, column 8"), "{rendered}");
    assert!(
        rendered.ends_with("   | SELECT a + b FROM t\n   |        ^^^^^"),
        "{rendered}"
    );
}

#[test]
fn join_key_type_mismatch_is_a_positional_bind_error() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM t x JOIN t y ON x.a = y.b";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { message, .. }
            if message.contains("cannot compare Int64 with Utf8")),
        "{err:?}"
    );
    let rendered = err.render(sql);
    assert!(rendered.contains("line 1, column 31"), "{rendered}");
}

#[test]
fn outer_join_without_equality_has_positional_error() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM t x LEFT JOIN t y ON x.a < y.a";
    let error = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&error, PlanError::Bind { message, .. }
            if message.contains("LEFT JOIN requires")),
        "{error:?}"
    );
    let rendered = error.render(sql);
    assert!(rendered.contains("line 1, column 24"), "{rendered}");
}

#[test]
fn invalid_date_literal_is_positional() {
    let (_dir, format) = fixture();
    let sql = "SELECT DATE '2023-02-29' FROM t";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { message, .. } if message.contains("invalid DATE literal '2023-02-29'")),
        "{err:?}"
    );
}

#[test]
fn case_types_unify_across_numeric_string_date_and_null() {
    let (_dir, format) = fixture();
    let schema = |sql: &str| plan(sql, &format).unwrap().output_schema;
    assert_eq!(
        schema("SELECT CASE WHEN a = 1 THEN 1 ELSE 2.0 END FROM t")
            .field(0)
            .data_type(),
        &DataType::Decimal128(20, 1)
    );
    assert_eq!(
        schema("SELECT CASE WHEN a = 1 THEN 'x' ELSE NULL END FROM t")
            .field(0)
            .data_type(),
        &DataType::Utf8
    );
    assert_eq!(
        schema("SELECT CASE WHEN a = 1 THEN DATE '2024-01-01' ELSE DATE '2024-12-31' END FROM t")
            .field(0)
            .data_type(),
        &DataType::Date32
    );
}

#[test]
fn incompatible_case_like_and_in_types_have_user_visible_positions() {
    let (_dir, format) = fixture();
    let sql = "SELECT CASE WHEN a = 1 THEN 1 ELSE 'x' END FROM t";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { message, .. } if message.contains("cannot compare Int64 with Utf8")),
        "{err:?}"
    );
    assert!(
        err.render(sql).contains("line 1, column 8"),
        "{:?}",
        err.render(sql)
    );

    let sql = "SELECT a FROM t WHERE b LIKE 1";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { message, .. } if message.contains("LIKE pattern must be VARCHAR")),
        "{err:?}"
    );
    assert!(
        err.render(sql).contains("line 1, column 23"),
        "{:?}",
        err.render(sql)
    );

    let sql = "SELECT a FROM t WHERE a IN (DATE '2024-01-01')";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { message, .. } if message.contains("cannot compare Int64 with Date32")),
        "{err:?}"
    );
    assert!(
        err.render(sql).contains("line 1, column 23"),
        "{:?}",
        err.render(sql)
    );
}

#[test]
fn aggregates_are_rejected_in_where_and_group_by() {
    let (_dir, format) = fixture();
    let err = plan("SELECT a FROM t WHERE SUM(a) > 1", &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { message, .. } if message.contains("not allowed in WHERE")),
        "{err:?}"
    );
    let err = plan("SELECT a FROM t GROUP BY SUM(a)", &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { message, .. } if message.contains("not allowed in GROUP BY")),
        "{err:?}"
    );
}

#[test]
fn bare_column_outside_group_keys_is_rejected() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM t GROUP BY b";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { span, message } if *span == Span::new(7, 8) && message.contains("must appear in the GROUP BY")),
        "{err:?}"
    );
}

#[test]
fn order_by_must_reference_output_columns() {
    let (_dir, format) = fixture();
    let sql = "SELECT a FROM t ORDER BY b";
    let err = plan(sql, &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::ColumnNotFound { ident, .. } if ident.name == "b"),
        "{err:?}"
    );
}

#[test]
fn wildcard_with_group_by_is_rejected() {
    let (_dir, format) = fixture();
    let err = plan("SELECT * FROM t GROUP BY a", &format).unwrap_err();
    assert!(
        matches!(&err, PlanError::Bind { message, .. } if message.contains("SELECT *")),
        "{err:?}"
    );
}

#[test]
fn syntax_errors_pass_through() {
    let (_dir, format) = fixture();
    let err = plan("SELECT FROM t", &format).unwrap_err();
    assert!(matches!(err, PlanError::Syntax(_)));
    assert!(err.render("SELECT FROM t").starts_with("syntax error: "));
}

#[test]
fn empty_table_error_passes_through_without_position() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("e")).unwrap();
    let format = ParquetDirFormat::new(dir.path());
    let err = plan("SELECT a FROM e", &format).unwrap_err();
    assert!(matches!(err, PlanError::Table(TableError::EmptyTable(_))));
    assert_eq!(err.span(), None);
    assert_eq!(
        err.render("SELECT a FROM e"),
        "error: table 'e' has no Parquet files"
    );
}

#[test]
fn aggregate_projection_is_planned() {
    let (_dir, format) = fixture();
    let pipeline = plan("SELECT COUNT(*) FROM t", &format).unwrap();
    assert!(
        matches!(
            &pipeline.aggregate,
            Some(spec) if spec.keys.is_empty()
                && spec.aggs.len() == 1
                && spec.aggs[0].func == AggFunc::Count
                && spec.aggs[0].arg.is_none()
        ),
        "{pipeline:?}"
    );
}

#[test]
fn group_order_distinct_are_physically_planned() {
    let (_dir, format) = fixture();
    assert!(plan("SELECT a FROM t GROUP BY a", &format).is_ok());
    assert!(plan("SELECT a FROM t ORDER BY a", &format).is_ok());
    assert!(plan("SELECT DISTINCT a FROM t", &format).is_ok());
}

#[test]
fn show_tables_and_describe_execute_metadata() {
    let (_dir, format) = fixture();
    let result = execute_metadata(plan_metadata("SHOW TABLES", &format).unwrap(), &format).unwrap();
    assert_eq!(names(&result.schema), ["table"]);
    let batch = &result.batches[0];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_string::<i32>().value(0), "t");

    let result = execute_metadata(plan_metadata("DESCRIBE t", &format).unwrap(), &format).unwrap();
    assert_eq!(
        names(&result.schema),
        ["column_name", "data_type", "nullable"]
    );
    let batch = &result.batches[0];
    let names_column = batch.column(0).as_string::<i32>();
    let types = batch.column(1).as_string::<i32>();
    assert_eq!(names_column.value(0), "a");
    assert_eq!(types.value(0), "Int64");
}

/// 聚合查询的逻辑计划完整可解释。
#[test]
fn aggregate_logical_plan_is_explainable() {
    let (_dir, format) = fixture();
    let sql = "SELECT b, COUNT(*), SUM(a * 2) FROM t WHERE a > 0 GROUP BY b";
    let e = plan_explain(sql, &format).unwrap();
    let text = render::logical(&e.logical_after);
    assert!(
        text.contains("Aggregate keys=[b] aggs=[count(*), sum(a * 2)]"),
        "{text}"
    );
    assert!(text.contains("Filter (a > 0)"), "{text}");
    assert!(text.contains("Scan t [a, b] pushed=[a > 0]"), "{text}");
    assert!(e.pipeline.is_ok());
    assert!(plan(sql, &format).is_ok());
}

#[test]
fn aggregate_scans_apply_hint_predicates_with_residual_filter() {
    let (_dir, format) = fixture();
    let pipeline = plan("SELECT COUNT(*) FROM t WHERE a > 8", &format).unwrap();
    assert_eq!(pipeline.ops.len(), 1, "{:?}", pipeline.ops);
    let Some(Operator::Filter { predicate }) = pipeline.ops.first() else {
        unreachable!("aggregate residual filter must remain in pipeline ops");
    };
    assert_eq!(predicate.to_string(), "a > 8");
    assert_eq!(pipeline.scan.splits.len(), 2);
    let mut rows = 0;
    for split in &pipeline.scan.splits {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let stream = runtime.block_on(split.open(2)).unwrap();
        rows += tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                stream
                    .map(Result::unwrap)
                    .map(|batch| batch.num_rows())
                    .fold(0, |left, right| async move { left + right })
                    .await
            });
    }
    assert_eq!(rows, 20, "scan hints must not remove rows");
}

/// TableFormat 若违反 scan 投影契约（未按表序去重返回），planner 必须拒绝而非静默错位。
struct BadFormat;

impl TableFormat for BadFormat {
    fn name(&self) -> &'static str {
        "bad"
    }
    fn table_schema(&self, _table: &str) -> Result<SchemaRef, TableError> {
        Ok(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ])))
    }
    fn scan(
        &self,
        _table: &str,
        _projection: Option<&[usize]>,
        _filters: &[pylon_table::ScanPredicate],
    ) -> Result<ScanPlan, TableError> {
        Ok(ScanPlan {
            projection: vec![1, 0],
            splits: vec![],
        })
    }
}

#[test]
fn contract_violation_by_table_format_is_internal_error() {
    let err = plan("SELECT a, b FROM t", &BadFormat).unwrap_err();
    assert!(
        matches!(&err, PlanError::Internal(msg) if msg.contains("projection")),
        "{err:?}"
    );
}

// ---- 评审修复的回归：裁剪重映射不得越界到投影输出（结构断言，渲染按名会掩盖）----

/// 取树中第一个 distinct 聚合的键列索引。
fn distinct_key_indices(plan: &pylon_plan::logical::LogicalPlan) -> Vec<usize> {
    use pylon_plan::logical::LogicalPlan;
    let mut node = Some(plan);
    while let Some(n) = node {
        if let LogicalPlan::Aggregate {
            distinct: true,
            keys,
            ..
        } = n
        {
            return keys
                .iter()
                .map(|k| match &k.expr {
                    pylon_expr::Expr::Column { index, .. } => *index,
                    other => panic!("DISTINCT 键应为列引用：{other:?}"),
                })
                .collect();
        }
        node = n.input().map(|i| i.as_ref());
    }
    panic!("没有 DISTINCT 聚合节点");
}

#[test]
fn pruning_does_not_remap_distinct_keys() {
    // b/c 的 scan 相对索引是 0/1（a 被裁掉），DISTINCT 键引用 Project 输出 0/1——
    // 若误用 scan 映射重写，c 会指向 b（分组退化为按 b）
    let (_dir, format) = fixture();
    let e = plan_explain("SELECT DISTINCT b, c FROM t", &format).unwrap();
    assert_eq!(distinct_key_indices(&e.logical_after), vec![0, 1]);
    let text = render::logical(&e.logical_after);
    assert!(text.contains("Scan t [b, c]"), "{text}");
}

#[test]
fn pruning_does_not_remap_sort_keys() {
    let (_dir, format) = fixture();
    let e = plan_explain("SELECT b, c FROM t ORDER BY c", &format).unwrap();
    use pylon_plan::logical::LogicalPlan;
    let mut node = Some(&e.logical_after);
    while let Some(n) = node {
        if let LogicalPlan::Sort { keys, .. } = n {
            assert_eq!(keys.len(), 1);
            match &keys[0].expr {
                pylon_expr::Expr::Column { index, name, .. } => {
                    assert_eq!((name.as_ref(), *index), ("c", 1));
                }
                other => panic!("Sort 键应为列引用：{other:?}"),
            }
            return;
        }
        node = n.input().map(|i| i.as_ref());
    }
    panic!("没有 Sort 节点");
}

#[test]
fn pushed_predicates_use_table_schema_indices() {
    // TableFormat 契约：ScanPredicate.column 是表 schema 索引。裁剪后 scan 相对
    // 索引 ≠ 表索引（c 的表索引是 2），T5 adapter 按契约实现会据此读列
    let (_dir, format) = fixture();
    let e = plan_explain("SELECT a FROM t WHERE c > 1.5", &format).unwrap();
    use pylon_plan::logical::LogicalPlan;
    let mut node = Some(&e.logical_after);
    while let Some(n) = node {
        if let LogicalPlan::Scan {
            filters, columns, ..
        } = n
        {
            assert_eq!(columns, &vec![0, 2], "scan 读取 a(0) 与 c(2)");
            assert_eq!(filters.len(), 1);
            assert_eq!(filters[0].column, 2, "下推提示用表索引定位 c");
            return;
        }
        node = n.input().map(|i| i.as_ref());
    }
    panic!("没有 Scan 节点");
}
