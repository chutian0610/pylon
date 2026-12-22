//! 执行器测试：并行下结果完整且不重复、LIMIT 精确、投影正确、错误不 panic。

use std::collections::HashSet;
use std::fs::File;

use arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
use parquet::arrow::ArrowWriter;
use pylon_exec::{ExecError, PipelineDriver};
use pylon_expr::Expr;
use pylon_plan::{Operator, Pipeline, plan};
use pylon_table::ParquetDirFormat;
use pylon_table::testing::{FixtureSpec, expected_rows, fixture_row, write_fixture_table};
use std::collections::HashMap;
use std::sync::Arc;

// 3 个文件 × 2500 行：跨文件、跨 row group（每 1024 行一个）、跨 morsel 边界
const SPEC: FixtureSpec = FixtureSpec {
    files: 3,
    rows_per_file: 2500,
};

fn fixture() -> (tempfile::TempDir, ParquetDirFormat) {
    let dir = tempfile::tempdir().unwrap();
    write_fixture_table(dir.path(), "t", SPEC).unwrap();
    let format = ParquetDirFormat::new(dir.path());
    (dir, format)
}

fn write_join_table(
    root: &std::path::Path,
    table: &str,
    value_column: &str,
    keys: &[Option<i64>],
    values: &[Option<i64>],
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new(value_column, DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(keys.to_vec())),
            Arc::new(Int64Array::from(values.to_vec())),
        ],
    )?;
    std::fs::create_dir_all(root.join(table))?;
    let file = std::fs::File::create(root.join(table).join("part-00.parquet"))?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn join_fixture() -> (tempfile::TempDir, ParquetDirFormat) {
    let dir = tempfile::tempdir().unwrap();
    write_join_table(
        dir.path(),
        "join_left",
        "value",
        &[Some(1), Some(1), Some(2), Some(3), None],
        &[Some(10), Some(11), Some(20), Some(30), Some(40)],
    )
    .unwrap();
    write_join_table(
        dir.path(),
        "join_right",
        "right_value",
        &[Some(1), Some(1), Some(2), None, Some(4)],
        &[Some(100), Some(101), Some(200), Some(900), Some(400)],
    )
    .unwrap();
    let format = ParquetDirFormat::new(dir.path());
    (dir, format)
}

fn write_language_table(root: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("amount", DataType::Int64, false),
    ]));
    let ids = [Some(1), Some(2), Some(3), Some(4)];
    let names = [Some("alpha"), None, Some("beta"), Some("gamma")];
    let amounts = [1, 2, 3, 2];
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
            Arc::new(Int64Array::from(amounts.to_vec())),
        ],
    )?;
    std::fs::create_dir_all(root.join("language_values"))?;
    let file = File::create(root.join("language_values").join("part-00.parquet"))?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn language_fixture() -> (tempfile::TempDir, ParquetDirFormat) {
    let dir = tempfile::tempdir().unwrap();
    write_language_table(dir.path()).unwrap();
    let format = ParquetDirFormat::new(dir.path());
    (dir, format)
}

fn decimal_fixture() -> (tempfile::TempDir, ParquetDirFormat) {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("account", DataType::Int64, false),
        Field::new("amount", DataType::Decimal128(12, 2), false),
    ]));
    let accounts = [1, 1, 2];
    let amounts = [100, 250, 400];
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(accounts.to_vec())),
            Arc::new(
                Decimal128Array::from(amounts.to_vec())
                    .with_precision_and_scale(12, 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("payments")).unwrap();
    let file = File::create(dir.path().join("payments").join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let format = ParquetDirFormat::new(dir.path());
    (dir, format)
}

fn float_fixture() -> (tempfile::TempDir, ParquetDirFormat) {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let rows_per_group = 64;
    let ids = Int64Array::from(
        (0..rows_per_group * 2)
            .map(|row| ((row % 2) + 1) as i64)
            .collect::<Vec<_>>(),
    );
    let amounts = Float64Array::from(
        (0..rows_per_group * 2)
            .map(|row| row as f64 / 10.0)
            .collect::<Vec<_>>(),
    );
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(amounts)]).unwrap();
    std::fs::create_dir_all(dir.path().join("float_values")).unwrap();
    let file = File::create(dir.path().join("float_values").join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let format = ParquetDirFormat::new(dir.path());
    (dir, format)
}

fn write_composite_join_fixture() -> (tempfile::TempDir, ParquetDirFormat) {
    let dir = tempfile::tempdir().unwrap();
    let write_table =
        |table: &str, columns: [&[Option<i64>]; 3]| -> Result<(), Box<dyn std::error::Error>> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("k1", DataType::Int64, true),
                Field::new("k2", DataType::Int64, true),
                Field::new(
                    if table == "join_left" {
                        "left_value"
                    } else {
                        "right_value"
                    },
                    DataType::Int64,
                    true,
                ),
            ]));
            let columns = columns
                .map(|values| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef)
                .to_vec();
            let batch = RecordBatch::try_new(schema.clone(), columns)?;
            std::fs::create_dir_all(dir.path().join(table))?;
            let file = File::create(dir.path().join(table).join("part-00.parquet"))?;
            let mut writer = ArrowWriter::try_new(file, schema, None)?;
            writer.write(&batch)?;
            writer.close()?;
            Ok(())
        };
    write_table(
        "join_left",
        [
            &[Some(1), Some(1), Some(2), None],
            &[Some(10), Some(10), Some(20), Some(30)],
            &[Some(100), Some(101), Some(200), Some(300)],
        ],
    )
    .unwrap();
    write_table(
        "join_right",
        [
            &[Some(1), Some(1), Some(2), Some(4)],
            &[Some(10), Some(10), Some(20), None],
            &[Some(1000), Some(1001), Some(2000), Some(4000)],
        ],
    )
    .unwrap();
    let format = ParquetDirFormat::new(dir.path());
    (dir, format)
}

fn write_third_join_table(root: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("third_key", DataType::Int64, true),
        Field::new("third_value", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![
                Some(10),
                Some(20),
                Some(30),
                Some(50),
            ])),
            Arc::new(Int64Array::from(vec![
                Some(1000),
                Some(2000),
                Some(3000),
                Some(5000),
            ])),
        ],
    )?;
    std::fs::create_dir_all(root.join("join_third"))?;
    let file = std::fs::File::create(root.join("join_third").join("part-00.parquet"))?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn sorted_join_rows(batch: &RecordBatch) -> Vec<(i64, i64)> {
    let mut rows: Vec<_> = batch
        .columns()
        .iter()
        .map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(|value| value.unwrap())
                .collect::<Vec<_>>()
        })
        .collect();
    let (values, outputs) = (std::mem::take(&mut rows[0]), std::mem::take(&mut rows[1]));
    values.into_iter().zip(outputs).collect()
}

fn sorted_optional_join_rows(
    batch: &RecordBatch,
    left: usize,
    right: usize,
) -> Vec<(Option<i64>, Option<i64>)> {
    let left = batch
        .column(left)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let right = batch
        .column(right)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let mut rows = (0..batch.num_rows())
        .map(|row| {
            (
                (!left.is_null(row)).then(|| left.value(row)),
                (!right.is_null(row)).then(|| right.value(row)),
            )
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

fn run(sql: &str, format: &ParquetDirFormat, driver: &PipelineDriver) -> RecordBatch {
    let pipeline = plan(sql, format).unwrap();
    let batches = driver.run(&pipeline).unwrap();
    concat_batches(&pipeline.output_schema, &batches).unwrap()
}

fn names(batch: &RecordBatch) -> Vec<&str> {
    batch
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect()
}

fn i64s(batch: &RecordBatch, col: usize) -> Vec<i64> {
    batch
        .column(col)
        .as_primitive::<Int64Type>()
        .values()
        .to_vec()
}

#[test]
fn full_scan_returns_every_row_exactly_once() {
    let (_dir, format) = fixture();
    let result = run("SELECT * FROM t", &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["a", "b", "c"]);
    assert_eq!(result.num_rows(), SPEC.total_rows());

    let mut got = i64s(&result, 0);
    got.sort_unstable();
    let mut want: Vec<i64> = expected_rows(SPEC).into_iter().map(|r| r.a).collect();
    want.sort_unstable();
    assert_eq!(got, want);
}

#[test]
fn limit_yields_exactly_min_limit_total_distinct_rows() {
    let (_dir, format) = fixture();
    let driver = PipelineDriver::default();
    let universe: HashSet<i64> = expected_rows(SPEC).into_iter().map(|r| r.a).collect();

    for limit in [1usize, 10, 8191, 8192, 8193, 7499, 7500, 100_000] {
        let result = run(&format!("SELECT a FROM t LIMIT {limit}"), &format, &driver);
        let got = i64s(&result, 0);
        assert_eq!(got.len(), limit.min(SPEC.total_rows()), "LIMIT {limit}");
        let distinct: HashSet<i64> = got.iter().copied().collect();
        assert_eq!(distinct.len(), got.len(), "LIMIT {limit}: duplicated rows");
        assert!(
            distinct.is_subset(&universe),
            "LIMIT {limit}: unknown values"
        );
    }
}

#[test]
fn limit_zero_yields_no_batches() {
    let (_dir, format) = fixture();
    let pipeline = plan("SELECT a FROM t LIMIT 0", &format).unwrap();
    assert!(PipelineDriver::default().run(&pipeline).unwrap().is_empty());
}

#[test]
fn project_reorders_and_duplicates_columns_row_consistently() {
    let (_dir, format) = fixture();
    let result = run(
        "SELECT c, a, c FROM t LIMIT 50",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["c", "a", "c"]);
    assert_eq!(result.num_rows(), 50);

    let c1 = result.column(0).as_primitive::<Float64Type>();
    let a = result.column(1).as_primitive::<Int64Type>();
    let c2 = result.column(2).as_primitive::<Float64Type>();
    for row in 0..result.num_rows() {
        let g = ((a.value(row) + 7) / 3) as usize;
        let want = fixture_row(g);
        assert_eq!(a.value(row), want.a);
        assert_eq!(c1.value(row), want.c, "row {row}");
        assert_eq!(c2.value(row), want.c, "row {row}");
    }
}

#[test]
fn nulls_survive_scan_and_projection() {
    let (_dir, format) = fixture();
    let result = run("SELECT b, a FROM t", &format, &PipelineDriver::default());
    let b = result.column(0).as_string::<i32>();
    let a = result.column(1).as_primitive::<Int64Type>();
    let mut nulls = 0;
    for row in 0..result.num_rows() {
        let g = ((a.value(row) + 7) / 3) as usize;
        let want = fixture_row(g);
        match want.b {
            None => {
                assert!(b.is_null(row), "row {row} (g={g}) should be NULL");
                nulls += 1;
            }
            Some(s) => assert_eq!(b.value(row), s),
        }
    }
    assert_eq!(nulls, (0..SPEC.total_rows()).filter(|g| g % 7 == 6).count());
}

#[test]
fn morsels_respect_row_and_byte_targets() {
    let (_dir, format) = fixture();
    let by_rows = PipelineDriver {
        morsel_rows: 1000,
        ..PipelineDriver::default()
    };
    let pipeline = plan("SELECT * FROM t", &format).unwrap();
    let batches = by_rows.run(&pipeline).unwrap();
    assert!(batches.iter().all(|b| b.num_rows() <= 1000));
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        SPEC.total_rows()
    );

    // 字节目标：默认 morsel_bytes 下估算值是充分条件，这里只验证切片逻辑不丢行
    let tiny_bytes = PipelineDriver {
        morsel_rows: 8192,
        morsel_bytes: 4096,
        ..PipelineDriver::default()
    };
    let batches = tiny_bytes.run(&pipeline).unwrap();
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        SPEC.total_rows()
    );
}

#[test]
fn single_thread_tiny_queue_and_tiny_morsels_still_complete() {
    let (_dir, format) = fixture();
    let driver = PipelineDriver {
        compute_threads: 1,
        io_threads: 1,
        morsel_rows: 64,
        queue_depth: 1,
        morsel_bytes: 8192,
    };
    assert_eq!(
        run("SELECT * FROM t", &format, &driver).num_rows(),
        SPEC.total_rows()
    );
    assert_eq!(
        run("SELECT a FROM t LIMIT 10", &format, &driver).num_rows(),
        10
    );
}

#[test]
fn many_threads_with_small_limit_terminate_promptly() {
    let (_dir, format) = fixture();
    let driver = PipelineDriver {
        compute_threads: 16,
        morsel_rows: 16,
        queue_depth: 2,
        ..PipelineDriver::default()
    };
    assert_eq!(
        run("SELECT a FROM t LIMIT 1", &format, &driver).num_rows(),
        1
    );
}

#[test]
fn global_count_star_aggregates_across_morsels() {
    let (_dir, format) = fixture();
    let result = run(
        "SELECT COUNT(*) FROM t",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["count(*)"]);
    assert_eq!(i64s(&result, 0), [SPEC.total_rows() as i64]);
}

#[test]
fn global_count_star_without_group_by_yields_zero_for_empty_input() {
    let dir = tempfile::tempdir().unwrap();
    let schema = pylon_table::testing::fixture_schema();
    let batch = RecordBatch::new_empty(schema.clone());
    let table_dir = dir.path().join("empty");
    std::fs::create_dir(&table_dir).unwrap();
    let file = std::fs::File::create(table_dir.join("part-00.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let format = ParquetDirFormat::new(dir.path());
    let result = run(
        "SELECT COUNT(*) FROM empty",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["count(*)"]);
    assert_eq!(i64s(&result, 0), [0]);
}

#[test]
fn sum_decimal_on_empty_input_yields_typed_null() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "amount",
        DataType::Decimal128(12, 2),
        false,
    )]));
    let batch = RecordBatch::new_empty(schema.clone());
    let table_dir = dir.path().join("payments");
    std::fs::create_dir(&table_dir).unwrap();
    let file = std::fs::File::create(table_dir.join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let format = ParquetDirFormat::new(dir.path());

    let result = run(
        "SELECT SUM(amount) FROM payments",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["sum(amount)"]);
    assert_eq!(
        result.schema_ref().field(0).data_type(),
        &DataType::Decimal128(38, 2)
    );
    let column = result
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(column.len(), 1);
    assert!(column.is_null(0));
}

#[test]
fn group_by_aggregates_match_expected_counts_and_extrema() {
    let (_dir, format) = fixture();
    let result = run(
        "SELECT b, COUNT(*), MIN(c), MAX(c) FROM t GROUP BY b",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["b", "count(*)", "min(c)", "max(c)"]);
    assert_eq!(result.num_rows(), 6430);

    let key = result.column(0).as_string::<i32>();
    let counts = i64s(&result, 1);
    let min_c = result
        .column(2)
        .as_primitive::<Float64Type>()
        .values()
        .to_vec();
    let max_c = result
        .column(3)
        .as_primitive::<Float64Type>()
        .values()
        .to_vec();
    for row in 0..result.num_rows() {
        let value = if key.is_null(row) {
            None
        } else {
            Some(key.value(row).to_string())
        };
        let matching: Vec<_> = expected_rows(SPEC)
            .into_iter()
            .filter(|r| r.b == value)
            .collect();
        assert_eq!(counts[row], matching.len() as i64);
        assert_eq!(
            min_c[row],
            matching.iter().map(|r| r.c).fold(f64::INFINITY, f64::min)
        );
        assert_eq!(
            max_c[row],
            matching
                .iter()
                .map(|r| r.c)
                .fold(f64::NEG_INFINITY, f64::max)
        );
    }
}

#[test]
fn aggregate_expressions_sum_across_group() {
    let (_dir, format) = fixture();
    let result = run(
        "SELECT b, COUNT(*), SUM(a * 2) FROM t GROUP BY b",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["b", "count(*)", "sum(a * 2)"]);

    let mut expected: HashMap<Option<String>, (i64, i64)> = HashMap::new();
    for row in expected_rows(SPEC) {
        let entry = expected.entry(row.b).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += row.a * 2;
    }
    let key = result.column(0).as_string::<i32>();
    let counts = i64s(&result, 1);
    let sums = i64s(&result, 2);
    for row in 0..result.num_rows() {
        let value = if key.is_null(row) {
            None
        } else {
            Some(key.value(row).to_string())
        };
        let want = expected[&value];
        assert_eq!((counts[row], sums[row]), want);
    }
}

#[test]
fn distinct_reduces_all_output_columns() {
    let (_dir, format) = fixture();
    let result = run(
        "SELECT DISTINCT a FROM t",
        &format,
        &PipelineDriver::default(),
    );
    let mut got = i64s(&result, 0);
    got.sort_unstable();
    got.dedup();
    assert_eq!(got.len(), result.num_rows());
    let mut want: Vec<i64> = expected_rows(SPEC).into_iter().map(|r| r.a).collect();
    want.sort_unstable();
    want.dedup();
    assert_eq!(got, want);
}

#[test]
fn order_by_sorts_and_top_n_limits() {
    let (_dir, format) = fixture();
    let result = run(
        "SELECT a FROM t ORDER BY a DESC LIMIT 5",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [22490, 22487, 22484, 22481, 22478]);

    let result = run(
        "SELECT a FROM t ORDER BY a ASC",
        &format,
        &PipelineDriver::default(),
    );
    let mut want: Vec<i64> = expected_rows(SPEC).into_iter().map(|r| r.a).collect();
    want.sort_unstable();
    assert_eq!(i64s(&result, 0), want);
}

#[test]
fn sort_selects_top_n_across_all_input_rows() {
    let (_dir, format) = fixture();
    let driver = PipelineDriver {
        compute_threads: 1,
        io_threads: 1,
        morsel_rows: 1024,
        queue_depth: 1,
        ..PipelineDriver::default()
    };
    let result = run("SELECT a FROM t ORDER BY a DESC LIMIT 5", &format, &driver);
    assert_eq!(i64s(&result, 0), [22490, 22487, 22484, 22481, 22478]);
}

#[test]
fn inner_hash_join_matches_null_keys_on_neither_side() {
    let (_dir, format) = join_fixture();
    let sql = "SELECT l.value, r.right_value FROM join_left l JOIN join_right r ON l.k = r.k \
               AND value < right_value ORDER BY value, right_value LIMIT 10";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["value", "right_value"]);
    assert_eq!(
        sorted_join_rows(&result),
        vec![(10, 100), (10, 101), (11, 100), (11, 101), (20, 200)]
    );
}

#[test]
fn inner_hash_join_supports_composite_and_repeated_keys() {
    let (_dir, format) = write_composite_join_fixture();
    let result = run(
        "SELECT l.left_value, r.right_value FROM join_left l JOIN join_right r \
         ON l.k1 = r.k1 AND l.k2 = r.k2 ORDER BY left_value, right_value",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["left_value", "right_value"]);
    assert_eq!(
        sorted_join_rows(&result),
        vec![
            (100, 1000),
            (100, 1001),
            (101, 1000),
            (101, 1001),
            (200, 2000)
        ]
    );
}

#[test]
fn inner_hash_join_returns_empty_for_empty_probe_or_build_side() {
    let (dir, format) = join_fixture();
    write_join_table(dir.path(), "join_empty", "empty_value", &[], &[]).unwrap();
    let probe_sql = "SELECT l.empty_value FROM join_empty l JOIN join_right r ON l.k = r.k";
    assert_eq!(
        run(probe_sql, &format, &PipelineDriver::default()).num_rows(),
        0
    );
    let build_sql = "SELECT l.value FROM join_left l JOIN join_empty r ON l.k = r.k";
    assert_eq!(
        run(build_sql, &format, &PipelineDriver::default()).num_rows(),
        0
    );
}

#[test]
fn inner_hash_join_supports_self_join_predicates() {
    let (_dir, format) = join_fixture();
    let result = run(
        "SELECT COUNT(*) \
         FROM join_left l JOIN join_left r ON l.k = r.k \
         WHERE l.value < r.value",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["count(*)"]);
    assert_eq!(i64s(&result, 0), [1]);
}

#[test]
fn inner_hash_join_feeds_aggregation_barrier() {
    let (_dir, format) = join_fixture();
    let sql = "SELECT COUNT(*) FROM join_left l JOIN join_right r ON l.k = r.k";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(result.num_rows(), 1);
    assert_eq!(i64s(&result, 0), [5]);
}

#[test]
fn left_hash_join_preserves_rows_without_residual_match() {
    let (_dir, format) = join_fixture();
    let sql = "SELECT l.k, r.right_value FROM join_left l LEFT JOIN join_right r \
               ON l.k = r.k AND l.value < r.right_value \
               LIMIT 20";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["k", "right_value"]);
    assert_eq!(sorted_optional_join_rows(&result, 0, 1), {
        let mut rows = vec![
            (Some(1), Some(100)),
            (Some(1), Some(101)),
            (Some(1), Some(100)),
            (Some(1), Some(101)),
            (Some(2), Some(200)),
            (Some(3), None),
            (None, None),
        ];
        rows.sort();
        rows
    });
}

#[test]
fn outer_join_relaxes_nullability_of_unmatched_side() {
    let (dir, format) = join_fixture();
    write_language_table(dir.path()).unwrap();
    let sql = "SELECT COUNT(r.amount) FROM join_left l \
               LEFT JOIN language_values r ON l.k = r.id";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["count(amount)"]);
    assert_eq!(i64s(&result, 0), [4]);
}

#[test]
fn nested_aggregates_execute_after_outer_join() {
    let (dir, format) = join_fixture();
    write_language_table(dir.path()).unwrap();
    let sql = "SELECT c_count, COUNT(*) AS custdist FROM ( \
               SELECT l.k AS c_custkey, COUNT(r.amount) AS c_count \
               FROM join_left l LEFT JOIN language_values r ON l.k = r.id \
               GROUP BY l.k) c_orders \
               GROUP BY c_count ORDER BY custdist DESC, c_count DESC";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["c_count", "custdist"]);
    assert_eq!(i64s(&result, 0), [1, 2, 0]);
    assert_eq!(i64s(&result, 1), [2, 1, 1]);
}

#[test]
fn nested_aggregates_handle_empty_and_many_batches() {
    let (dir, format) = language_fixture();
    let result = run(
        "SELECT COUNT(*) FROM ( \
           SELECT id, SUM(amount) AS total FROM language_values WHERE id > 99 \
           GROUP BY id) totals",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["count(*)"]);
    assert_eq!(i64s(&result, 0), [0]);

    let driver = PipelineDriver {
        morsel_rows: 1,
        queue_depth: 1,
        ..PipelineDriver::default()
    };
    let result = run(
        "SELECT total, COUNT(*) AS accounts FROM ( \
           SELECT id, SUM(amount) AS total FROM language_values GROUP BY id) totals \
         GROUP BY total ORDER BY total",
        &format,
        &driver,
    );
    assert_eq!(names(&result), ["total", "accounts"]);
    assert_eq!(i64s(&result, 0), [1, 2, 3]);
    assert_eq!(i64s(&result, 1), [1, 2, 1]);
    drop(dir);
}

#[test]
fn nested_decimal_aggregates_preserve_types_and_values() {
    let (_dir, format) = decimal_fixture();
    let result = run(
        "SELECT SUM(total) AS all_total, COUNT(*) AS accounts FROM ( \
           SELECT account, SUM(amount) AS total FROM payments GROUP BY account) totals",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["all_total", "accounts"]);
    assert_eq!(
        result.schema_ref().field(0).data_type(),
        &DataType::Decimal128(38, 2)
    );
    let total = result
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(total.value(0), 750);
    assert_eq!(i64s(&result, 1), [2]);
}

#[test]
fn q15_like_nested_aggregate_applies_max_to_grouped_sum() {
    let (_dir, format) = decimal_fixture();
    let result = run(
        "SELECT MAX(total) AS top_total FROM ( \
           SELECT account, SUM(amount) AS total FROM payments GROUP BY account) totals",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["top_total"]);
    assert_eq!(
        result.schema_ref().field(0).data_type(),
        &DataType::Decimal128(38, 2)
    );
    let total = result
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(total.value(0), 400);
}

#[test]
fn parallel_nested_float_aggregates_match_expected_across_runs() {
    let (_dir, format) = float_fixture();
    let driver = PipelineDriver {
        morsel_rows: 1,
        queue_depth: 1,
        ..PipelineDriver::default()
    };
    let sql = "SELECT id, SUM(total) AS total FROM ( \
                 SELECT id, SUM(amount) AS total FROM float_values GROUP BY id) totals \
               GROUP BY id ORDER BY id";
    let first = run(sql, &format, &driver);
    let expected_total: f64 = (0..128).map(|row| row as f64 / 10.0).sum();
    for _ in 0..8 {
        let next = run(sql, &format, &driver);
        assert_eq!(first.schema_ref(), next.schema_ref());
        let next_values = next.column(1).as_primitive::<Float64Type>().values();
        for (left, right) in first
            .column(1)
            .as_primitive::<Float64Type>()
            .values()
            .iter()
            .zip(next_values)
        {
            assert!((left - right).abs() <= 1e-12);
        }
        let observed_total: f64 = next_values.iter().sum();
        assert!((observed_total - expected_total).abs() <= 1e-9);
    }
    assert_eq!(names(&first), ["id", "total"]);
    assert_eq!(i64s(&first, 0), [1, 2]);
}

#[test]
fn nested_aggregate_stage_error_propagates_without_hanging() {
    let (_dir, format) = language_fixture();
    let mut pipeline = plan(
        "SELECT COUNT(*) FROM (SELECT id, SUM(amount) FROM language_values GROUP BY id) totals",
        &format,
    )
    .unwrap();
    let pre_aggregate = pipeline.pre_aggregate.as_mut().unwrap();
    let Expr::Column { data_type, .. } = &mut pre_aggregate.keys[0] else {
        panic!("nested aggregate key should be a column");
    };
    *data_type = DataType::Utf8;
    let driver = PipelineDriver {
        morsel_rows: 1,
        queue_depth: 1,
        ..PipelineDriver::default()
    };
    let (completed_tx, completed_rx) = std::sync::mpsc::channel();
    let task = std::thread::spawn(move || {
        let error = driver.run(&pipeline).unwrap_err();
        completed_tx.send(()).unwrap();
        error
    });
    completed_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("aggregate cancellation must terminate");
    let error = task.join().unwrap();
    assert!(
        matches!(
            &error,
            ExecError::Operator(message)
                if message.contains("expected Utf8") && message.contains("got Int64")
        ),
        "{error:?}"
    );
}

#[test]
fn nested_aggregate_backpressures_single_slot_input_queue() {
    let (_dir, format) = language_fixture();
    let driver = PipelineDriver {
        morsel_rows: 1,
        queue_depth: 1,
        compute_threads: 4,
        ..PipelineDriver::default()
    };
    let sql = "SELECT id, COUNT(*) AS rows FROM ( \
                 SELECT id, SUM(amount) AS total FROM language_values GROUP BY id) totals \
                 GROUP BY id ORDER BY id";
    let result = run(sql, &format, &driver);
    assert_eq!(names(&result), ["id", "rows"]);
    assert_eq!(i64s(&result, 0), [1, 2, 3, 4]);
    assert_eq!(i64s(&result, 1), [1, 1, 1, 1]);
}

#[test]
#[ignore = "targeted perf evidence; run with cargo test -p pylon-exec --release -- --ignored --nocapture"]
fn nested_aggregate_parallel_materialization_timing_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    const ROWS: usize = 1_000_000;
    let ids = Int64Array::from(
        (0..ROWS)
            .map(|row| (row % 100_000) as i64)
            .collect::<Vec<_>>(),
    );
    let amounts = Int64Array::from((0..ROWS).map(|row| row as i64 % 97).collect::<Vec<_>>());
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(amounts)]).unwrap();
    std::fs::create_dir_all(dir.path().join("large_values")).unwrap();
    let file = File::create(dir.path().join("large_values").join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let format = ParquetDirFormat::new(dir.path());
    let sql = "SELECT SUM(total) AS all_total FROM ( \
                 SELECT id, SUM(amount) AS total FROM large_values GROUP BY id) totals";
    let expected_total: i64 = (0..ROWS).map(|row| (row % 97) as i64).sum();
    let mut timings = HashMap::new();
    for worker_count in [1, 4] {
        let driver = PipelineDriver {
            compute_threads: worker_count,
            ..PipelineDriver::default()
        };
        run(sql, &format, &driver);
        let samples = (0..5)
            .map(|_| {
                let started = std::time::Instant::now();
                let result = run(sql, &format, &driver);
                assert_eq!(result.num_rows(), 1);
                assert_eq!(i64s(&result, 0), [expected_total]);
                started.elapsed().as_secs_f64() * 1_000.0
            })
            .collect::<Vec<_>>();
        timings.insert(worker_count, samples);
    }
    for (worker_count, mut samples) in timings {
        samples.sort_by(|left, right| left.partial_cmp(right).unwrap());
        println!("worker_count={worker_count} median_ms={:.3}", samples[2]);
    }
}

#[test]
fn right_hash_join_matches_swapped_left_and_appends_unmatched_build_rows() {
    let (_dir, format) = join_fixture();
    let sql = "SELECT r.k, l.value FROM join_left l RIGHT JOIN join_right r \
               ON l.k = r.k";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["k", "value"]);
    assert_eq!(sorted_optional_join_rows(&result, 0, 1), {
        let mut rows = vec![
            (Some(1), Some(10)),
            (Some(1), Some(10)),
            (Some(1), Some(11)),
            (Some(1), Some(11)),
            (Some(2), Some(20)),
            (None, None),
            (Some(4), None),
        ];
        rows.sort();
        rows
    });
}

#[test]
fn chained_hash_joins_plan_and_execute_three_tables() {
    let (dir, format) = join_fixture();
    write_third_join_table(dir.path()).unwrap();
    let sql = "SELECT l.value, r.right_value, t.third_value \
               FROM join_left l JOIN join_right r ON l.k = r.k \
               JOIN join_third t ON l.value = t.third_key \
               ORDER BY value, right_value";
    let pipeline = plan(sql, &format).unwrap();
    assert_eq!(pipeline.join_stages.len(), 2);
    assert_eq!(pipeline.join_stages[0].build_table, "join_right");
    assert_eq!(pipeline.join_stages[1].build_table, "join_third");
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["value", "right_value", "third_value"]);
    assert_eq!(
        result
            .columns()
            .iter()
            .map(|column| column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(|value| value.unwrap())
                .collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![
            vec![10, 10, 20],
            vec![100, 101, 200],
            vec![1000, 1000, 2000],
        ]
    );
}

#[test]
fn extract_substr_and_count_distinct_execute() {
    let (_dir, format) = language_fixture();
    let sql = "SELECT EXTRACT(YEAR FROM DATE '2024-02-29') AS year, \
               SUBSTR(name, 1, 2) AS prefix FROM language_values \
               WHERE name IS NOT NULL ORDER BY prefix LIMIT 3";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["year", "prefix"]);
    let columns = result.columns();
    let years = columns[0].as_any().downcast_ref::<Int64Array>().unwrap();
    let prefixes = columns[1].as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(
        (0..result.num_rows())
            .map(|row| (years.value(row), prefixes.value(row).to_string(),))
            .collect::<Vec<_>>(),
        vec![
            (2024, "al".to_string()),
            (2024, "be".to_string()),
            (2024, "ga".to_string())
        ]
    );

    let sql = "SELECT COUNT(DISTINCT amount) FROM language_values";
    let result = run(sql, &format, &PipelineDriver::default());
    let counts = result
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(counts.value(0), 3);
}

#[test]
fn partial_count_distinct_merges_exact_sets() {
    let (_dir, format) = fixture();
    let mut first_shard = plan("SELECT COUNT(DISTINCT a) FROM t", &format).unwrap();
    let second_shard = plan("SELECT COUNT(DISTINCT a) FROM t", &format).unwrap();
    let spec = first_shard.aggregate.clone().unwrap();
    assert!(spec.aggs[0].distinct);
    assert_eq!(
        pylon_plan::partial_aggregate_schema(&spec)
            .unwrap()
            .field(0)
            .data_type(),
        &DataType::Binary
    );
    first_shard.scan.splits.truncate(1);
    let mut second_shard = second_shard;
    second_shard.scan.splits.truncate(1);

    let mut batches =
        pylon_exec::execute_partial_aggregate(first_shard, &spec, &PipelineDriver::default())
            .unwrap();
    batches.extend(
        pylon_exec::execute_partial_aggregate(second_shard, &spec, &PipelineDriver::default())
            .unwrap(),
    );
    let result = pylon_exec::merge_partial_aggregate(&spec, batches).unwrap();
    let batch = concat_batches(&result[0].schema(), &result).unwrap();
    let counts = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(counts.value(0), 2500);
}

#[test]
fn scalar_and_in_subqueries_execute() {
    let (_dir, format) = language_fixture();
    let sql = "SELECT id - (SELECT MIN(id) FROM language_values) AS offset \
               FROM language_values ORDER BY offset LIMIT 3";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["offset"]);
    assert_eq!(i64s(&result, 0), [0, 1, 2]);

    let sql = "SELECT id FROM language_values \
               WHERE id IN (SELECT amount FROM language_values) \
               ORDER BY id LIMIT 3";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(i64s(&result, 0), [1, 2, 3]);

    let sql = "SELECT COUNT(*) FROM language_values \
               WHERE id NOT IN (SELECT amount FROM language_values WHERE amount IS NOT NULL)";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(i64s(&result, 0), [1]);
}

#[test]
fn scalar_subquery_rejects_multiple_rows() {
    let (_dir, format) = language_fixture();
    let pipeline = plan(
        "SELECT (SELECT id FROM language_values) AS value FROM language_values",
        &format,
    )
    .unwrap();
    let error = PipelineDriver::default().run(&pipeline).unwrap_err();
    assert!(
        matches!(
            &error,
            ExecError::Operator(message) if message == "scalar subquery returned more than one row"
        ),
        "{error:?}"
    );
}

#[test]
fn in_subquery_supports_having_aggregate() {
    let (_dir, format) = language_fixture();
    let sql = "SELECT id FROM language_values WHERE id IN ( \
               SELECT id FROM language_values GROUP BY id HAVING SUM(amount) > 1) \
               ORDER BY id";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(i64s(&result, 0), [2, 3, 4]);
}

#[test]
fn in_join_subquery_applies_post_aggregate_projection() {
    let (dir, format) = join_fixture();
    write_language_table(dir.path()).unwrap();
    let sql = "SELECT id FROM language_values WHERE id + 9 IN ( \
               SELECT l.value FROM join_left l, join_right r \
               WHERE l.k = r.k GROUP BY l.value HAVING SUM(r.right_value) > 1) \
               ORDER BY id";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["id"]);
    assert_eq!(i64s(&result, 0), [1, 2]);
}

#[test]
fn comma_hash_joins_plan_and_execute_three_tables() {
    let (dir, format) = join_fixture();
    write_third_join_table(dir.path()).unwrap();
    let sql = "SELECT l.value, r.right_value, t.third_value \
               FROM join_left l, join_right r, join_third t \
               WHERE l.k = r.k AND l.value = t.third_key \
               ORDER BY value, right_value";
    let pipeline = plan(sql, &format).unwrap();
    assert_eq!(pipeline.join_stages.len(), 2);
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["value", "right_value", "third_value"]);
    assert_eq!(
        result
            .columns()
            .iter()
            .map(|column| column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(|value| value.unwrap())
                .collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![
            vec![10, 10, 20],
            vec![100, 101, 200],
            vec![1000, 1000, 2000],
        ]
    );
}

#[test]
fn nested_join_projections_preserve_outermost_shape() {
    let (_dir, format) = join_fixture();
    let sql = "SELECT value + right_value AS total FROM ( \
               SELECT l.value, r.right_value FROM join_left l, join_right r \
               WHERE l.k = r.k) x ORDER BY total";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["total"]);
    assert_eq!(i64s(&result, 0), [110, 111, 111, 112, 220]);
}

#[test]
fn scan_pipeline_applies_projection_before_nested_aggregate() {
    let (_dir, format) = join_fixture();
    let sql = "SELECT COUNT(*) FROM join_right r \
               JOIN (SELECT DISTINCT right_value FROM join_right) d \
                 ON r.right_value = d.right_value";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["count(*)"]);
    assert_eq!(i64s(&result, 0), [5]);

    let sql = "SELECT COUNT(*) FROM join_right r \
               LEFT JOIN (SELECT DISTINCT right_value FROM join_right) d \
                 ON r.right_value = d.right_value \
               WHERE d.right_value IS NULL";
    let result = run(sql, &format, &PipelineDriver::default());
    assert_eq!(names(&result), ["count(*)"]);
    assert_eq!(i64s(&result, 0), [0]);
}

#[test]
fn comma_hash_joins_plan_each_edge_from_the_available_prefix() {
    let (dir, format) = join_fixture();
    write_third_join_table(dir.path()).unwrap();
    let pipeline = plan(
        "SELECT l.value, r.right_value, t.third_value \
         FROM join_left l, join_right r, join_third t \
         WHERE l.k = r.k AND r.k = t.third_key",
        &format,
    )
    .unwrap();

    let build_tables = pipeline
        .join_stages
        .iter()
        .map(|stage| stage.build_table.as_str())
        .collect::<Vec<_>>();
    assert_eq!(build_tables, ["join_right", "join_third"]);
}

#[test]
fn comma_hash_joins_plan_nested_edges_before_their_parents() {
    let (dir, format) = join_fixture();
    write_third_join_table(dir.path()).unwrap();
    let pipeline = plan(
        "SELECT l.value, r.right_value, t.third_value, n.value \
         FROM join_left l, join_right r, join_third t, join_left n \
         WHERE l.k = r.k AND r.k = t.third_key AND l.value = n.value",
        &format,
    )
    .unwrap();

    let build_tables = pipeline
        .join_stages
        .iter()
        .map(|stage| stage.build_table.as_str())
        .collect::<Vec<_>>();
    assert_eq!(build_tables, ["join_right", "join_third", "join_left"]);
}

#[test]
fn join_probe_drains_output_while_supplying_input() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir().unwrap();
    write_join_table(
        dir.path(),
        "join_probe",
        "probe_value",
        &[Some(1), Some(1), Some(2), Some(3), None],
        &[Some(10), Some(11), Some(20), Some(30), Some(40)],
    )
    .unwrap();
    for index in 1..4 {
        std::fs::copy(
            dir.path().join("join_probe").join("part-00.parquet"),
            dir.path()
                .join("join_probe")
                .join(format!("part-{index:02}.parquet")),
        )?;
    }
    write_join_table(
        dir.path(),
        "join_right",
        "right_value",
        &[Some(1), Some(1), Some(2), None, Some(4)],
        &[Some(100), Some(101), Some(200), Some(900), Some(400)],
    )
    .unwrap();
    let format = ParquetDirFormat::new(dir.path());
    let driver = PipelineDriver {
        morsel_rows: 2,
        queue_depth: 1,
        ..PipelineDriver::default()
    };
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watchdog_stop = stop.clone();
    let watchdog = std::thread::spawn(move || {
        for _ in 0..20 {
            if watchdog_stop.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        panic!("join probe did not drain output while supplying input");
    });

    let count = run(
        "SELECT COUNT(*) FROM join_probe p JOIN join_right r ON p.k = r.k",
        &format,
        &driver,
    );
    stop.store(true, std::sync::atomic::Ordering::Release);
    watchdog.join().unwrap();
    assert_eq!(count.num_rows(), 1);
    assert!(i64s(&count, 0)[0] > 0);
    Ok(())
}

#[test]
fn right_join_semantics_equal_swapped_left_join() {
    let (_dir, format) = join_fixture();
    let right = run(
        "SELECT l.value, r.right_value FROM join_left l RIGHT JOIN join_right r ON l.k = r.k",
        &format,
        &PipelineDriver::default(),
    );
    let swapped_left = run(
        "SELECT l.value, r.right_value FROM join_right r LEFT JOIN join_left l ON r.k = l.k",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&right), names(&swapped_left));
    assert_eq!(
        sorted_optional_join_rows(&right, 0, 1),
        sorted_optional_join_rows(&swapped_left, 0, 1)
    );
}

#[test]
fn left_hash_join_feeds_aggregation_barrier() {
    let (_dir, format) = join_fixture();
    let result = run(
        "SELECT COUNT(*), COUNT(r.right_value) FROM join_left l LEFT JOIN join_right r \
         ON l.k = r.k",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["count(*)", "count(right_value)"]);
    assert_eq!(
        result
            .columns()
            .iter()
            .map(|column| column
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0))
            .collect::<Vec<_>>(),
        [7, 5]
    );
}

#[test]
fn left_hash_join_composes_filter_project_aggregate_sort_limit() {
    let (_dir, format) = join_fixture();
    let result = run(
        "SELECT l.k, COUNT(*), SUM(l.value + r.right_value) \
         FROM join_left l LEFT JOIN join_right r \
         ON l.k = r.k AND l.value < r.right_value \
         WHERE l.k IS NOT NULL \
         GROUP BY l.k \
         ORDER BY count(*) DESC, k ASC \
         LIMIT 2",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(
        names(&result),
        ["k", "count(*)", "sum(value + right_value)",]
    );
    assert_eq!(i64s(&result, 0), [1, 2]);
    assert_eq!(i64s(&result, 1), [4, 1]);
    assert_eq!(i64s(&result, 2), [444, 220]);
}

#[test]
fn right_join_with_residual_semantics_equal_swapped_left_join() {
    let (_dir, format) = join_fixture();
    let right = run(
        "SELECT l.value, r.right_value FROM join_left l RIGHT JOIN join_right r \
         ON l.k = r.k AND l.value < r.right_value",
        &format,
        &PipelineDriver::default(),
    );
    let swapped_left = run(
        "SELECT l.value, r.right_value FROM join_right r LEFT JOIN join_left l \
         ON r.k = l.k AND l.value < r.right_value",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&right), names(&swapped_left));
    assert_eq!(
        sorted_optional_join_rows(&right, 0, 1),
        sorted_optional_join_rows(&swapped_left, 0, 1)
    );
}

#[test]
fn full_scan_with_sort_has_every_input_row_before_limit() {
    let (_dir, format) = fixture();
    let driver = PipelineDriver {
        compute_threads: 1,
        io_threads: 1,
        morsel_rows: 1024,
        queue_depth: 1,
        ..PipelineDriver::default()
    };
    let pipeline = plan("SELECT a FROM t ORDER BY a ASC", &format).unwrap();
    let batches = driver.run(&pipeline).unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 7500);
}

fn pipeline_for(sql: &str, format: &ParquetDirFormat) -> Pipeline {
    plan(sql, format).unwrap()
}

#[test]
fn file_disappearing_after_planning_is_a_scan_error_not_a_panic() {
    let (dir, format) = fixture();
    let pipeline = pipeline_for("SELECT a FROM t", &format);
    std::fs::remove_file(dir.path().join("t").join("part-01.parquet")).unwrap();
    let err = PipelineDriver::default().run(&pipeline).unwrap_err();
    assert!(
        matches!(&err, ExecError::Scan { split, .. } if split.contains("part-01.parquet")),
        "{err:?}"
    );
}

#[test]
fn operator_failure_is_reported() {
    let (_dir, format) = fixture();
    let mut pipeline = pipeline_for("SELECT a FROM t", &format);
    pipeline.ops = vec![Operator::Project {
        exprs: vec![pylon_expr::Expr::column(
            42,
            "nope",
            arrow::datatypes::DataType::Int64,
        )],
        schema: pipeline.output_schema.clone(),
    }];
    let err = PipelineDriver::default().run(&pipeline).unwrap_err();
    assert!(matches!(err, ExecError::Operator(_)), "{err:?}");
}

#[test]
fn case_like_and_in_have_sql_null_and_empty_set_semantics() {
    let (_dir, format) = language_fixture();
    let result = run(
        "SELECT id, CASE WHEN name IS NULL THEN 'missing' \
         WHEN id = 1 THEN 'first' ELSE 'other' END \
         FROM language_values WHERE false ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(result.num_rows(), 0);

    let result = run(
        "SELECT id FROM language_values WHERE name LIKE 'a%' ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [1]);

    let result = run(
        "SELECT id FROM language_values WHERE name NOT LIKE 'a%' ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [3, 4]);

    let result = run(
        "SELECT id FROM language_values WHERE id IN (1, NULL) ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [1]);

    let result = run(
        "SELECT id FROM language_values WHERE id NOT IN (1, NULL) ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(result.num_rows(), 0);

    let result = run(
        "SELECT id FROM language_values WHERE id IN (99) ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(result.num_rows(), 0);
}

#[test]
fn having_filters_after_aggregation_with_empty_and_null_edges() {
    let (_dir, format) = language_fixture();
    let result = run(
        "SELECT amount, COUNT(*) FROM language_values \
         WHERE name IS NOT NULL GROUP BY amount HAVING COUNT(*) > 0 ORDER BY amount",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["amount", "count(*)"]);
    assert_eq!(i64s(&result, 0), [1, 2, 3]);
    assert_eq!(i64s(&result, 1), [1, 1, 1]);

    let result = run(
        "SELECT amount, COUNT(*) FROM language_values \
         GROUP BY amount HAVING COUNT(*) > 10 ORDER BY amount",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(result.num_rows(), 0);
}

#[test]
fn single_reference_ctes_execute_for_scan_and_join_sources() {
    let (_dir, format) = language_fixture();
    let result = run(
        "WITH filtered AS (SELECT id, name, amount FROM language_values WHERE amount > 1) \
         SELECT COUNT(*) FROM filtered",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(names(&result), ["count(*)"]);
    assert_eq!(i64s(&result, 0), [3]);

    let result = run(
        "WITH picked AS (SELECT id, amount FROM language_values WHERE amount = 2) \
         SELECT COUNT(*) FROM picked p JOIN language_values v ON p.id = v.id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [2]);

    let result = run(
        "WITH empty AS (SELECT id FROM language_values WHERE amount > 99) \
         SELECT COUNT(*) FROM empty",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [0]);
}

#[test]
fn non_correlated_exists_materializes_empty_and_nonempty_subqueries() {
    let (_dir, format) = language_fixture();
    let result = run(
        "SELECT id FROM language_values \
         WHERE EXISTS (SELECT id FROM language_values WHERE amount = 2) ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [1, 2, 3, 4]);

    let result = run(
        "SELECT id FROM language_values \
         WHERE EXISTS (SELECT id FROM language_values WHERE amount = 99) ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(result.num_rows(), 0);

    let result = run(
        "SELECT id FROM language_values \
         WHERE NOT EXISTS (SELECT id FROM language_values WHERE amount = 99) \
         AND EXISTS (SELECT id FROM language_values WHERE amount = 3) ORDER BY id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [1, 2, 3, 4]);
}

#[test]
fn from_subqueries_execute_and_preserve_null_and_empty_semantics() {
    let (_dir, format) = language_fixture();
    let result = run(
        "SELECT COUNT(*) FROM (SELECT id, amount FROM language_values WHERE amount > 1) d",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [3]);

    let result = run(
        "SELECT COUNT(*) FROM (SELECT id FROM language_values WHERE amount = 2) d \
         JOIN language_values v ON d.id = v.id",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [2]);

    let result = run(
        "SELECT COUNT(*) FROM (SELECT id FROM language_values WHERE name IS NULL) d",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [1]);

    let result = run(
        "SELECT COUNT(*) FROM (SELECT id FROM language_values WHERE amount > 99) d",
        &format,
        &PipelineDriver::default(),
    );
    assert_eq!(i64s(&result, 0), [0]);
}

#[test]
fn corrupt_file_is_a_scan_error() {
    let (dir, format) = fixture();
    std::fs::write(
        dir.path().join("t").join("part-zz.parquet"),
        b"not a parquet file",
    )
    .unwrap();
    let pipeline = pipeline_for("SELECT a FROM t", &format);
    let err = PipelineDriver::default().run(&pipeline).unwrap_err();
    assert!(
        matches!(&err, ExecError::Scan { split, .. } if split.contains("part-zz.parquet")),
        "{err:?}"
    );
}
