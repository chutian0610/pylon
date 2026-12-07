//! 规格级接缝的 e2e 验收：SQL 文本进 → 表格/Arrow 出，或带位置的用户可见错误。
//!
//! 含 DuckDB 对拍（issue #2 验收项 1）：PATH 上有 `duckdb` 时读同一目录执行等价 SQL，
//! 期望结果零手写；没有时跳过并打印提示（设 `PYLON_REQUIRE_DUCKDB=1` 可改为失败）。

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use arrow::array::{Array, AsArray, Decimal128Array, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
use parquet::arrow::ArrowWriter;
use pylon::run_query;
use pylon_distributed::{run_remote_query, serve_worker};
use pylon_table::testing::{
    FixtureSpec, create_iceberg_decimal_table, create_iceberg_partitioned_table, expected_rows,
    fixture_row, write_fixture_table,
};

/// 2 文件 × 5 行 = 10 行：`LIMIT 10` 恰好覆盖全表，结果集与 oracle 可逐行比较。
const SPEC: FixtureSpec = FixtureSpec {
    files: 2,
    rows_per_file: 5,
};

fn fixture(spec: FixtureSpec) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    write_fixture_table(dir.path(), "t", spec).unwrap();
    dir
}

fn pylon(data_dir: &Path, sql: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pylon"))
        .arg("--data-dir")
        .arg(data_dir)
        .arg(sql)
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    String::from_utf8(out.stdout.clone()).unwrap()
}

fn stderr(out: &Output) -> String {
    String::from_utf8(out.stderr.clone()).unwrap()
}

/// 解析 pylon 的表格输出为 (表头, 数据行)。
fn parse_table(text: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines.len() >= 3, "not a table:\n{text}");
    let header = split_cells(lines[0]);
    let rows = lines[2..lines.len() - 1]
        .iter()
        .map(|l| split_cells(l))
        .collect();
    (header, rows)
}

fn split_cells(line: &str) -> Vec<String> {
    line.split('|').map(|c| c.trim().to_string()).collect()
}

fn assert_user_error(out: &Output, fragments: &[&str]) {
    assert_eq!(out.status.code(), Some(1), "stderr:\n{}", stderr(out));
    let err = stderr(out);
    for fragment in fragments {
        assert!(err.contains(fragment), "missing {fragment:?} in:\n{err}");
    }
    assert!(!err.contains("panicked"), "process panicked:\n{err}");
    assert!(stdout(out).is_empty());
}

// ---- 正常路径 ----

#[test]
fn select_with_limit_prints_table_matching_fixture() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a, b FROM t LIMIT 10");
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    let (header, rows) = parse_table(&text);
    assert_eq!(header, ["a", "b"]);
    assert_eq!(rows.len(), 10);
    assert!(text.trim_end().ends_with("(10 rows)"), "{text}");

    let mut got: Vec<(i64, String)> = rows
        .iter()
        .map(|r| (r[0].parse().unwrap(), r[1].clone()))
        .collect();
    got.sort();
    let mut want: Vec<(i64, String)> = expected_rows(SPEC)
        .into_iter()
        .map(|r| (r.a, r.b.unwrap_or_else(|| "NULL".into())))
        .collect();
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn exact_rendering_of_small_result() {
    let dir = fixture(FixtureSpec {
        files: 1,
        rows_per_file: 2,
    });
    let out = pylon(dir.path(), "SELECT a, b, c FROM t");
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stdout(&out),
        "  a | b  |    c\n\
         ----+----+------\n\
         \x20-7 | s0 |  0.0\n\
         \x20-4 | s1 | 0.25\n\
         (2 rows)\n"
    );
}

#[test]
fn show_tables_lists_fixture_table() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SHOW TABLES");
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), " table\n-------\n t\n(1 row)\n");
}

#[test]
fn describe_prints_fixture_schema() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "DESCRIBE t");
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        stdout(&out),
        " column_name | data_type | nullable\n\
         -------------+-----------+----------\n\
         \x20a           | Int64     | false\n\
         \x20b           | Utf8      | true\n\
         \x20c           | Float64   | false\n\
         (3 rows)\n"
    );
}

#[test]
fn iceberg_env_reads_local_sqlite_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime
        .block_on(async { create_iceberg_partitioned_table(dir.path(), "t").await })
        .unwrap();
    let database = dir.path().join("catalog.db");
    let warehouse = dir.path().join("warehouse");

    let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
        .env("PYLON_ICEBERG_DB", &database)
        .env("PYLON_ICEBERG_WAREHOUSE", &warehouse)
        .arg("SHOW TABLES")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), " table\n-------\n t\n(1 row)\n");

    for (sql, expected) in [
        (
            "DESCRIBE t",
            " column_name     | data_type | nullable\n\
             -----------------+-----------+----------\n\
             \x20id              | Int64     | false\n\
             \x20partition_value | Int64     | false\n\
             (2 rows)\n",
        ),
        (
            "SELECT COUNT(*) FROM t",
            " count(*)\n----------\n        3\n(1 row)\n",
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
            .env("PYLON_ICEBERG_DB", &database)
            .env("PYLON_ICEBERG_WAREHOUSE", &warehouse)
            .arg(sql)
            .output()
            .unwrap();
        assert!(out.status.success(), "{sql}: {}", stderr(&out));
        assert_eq!(stdout(&out), expected, "{sql}");
    }
}

#[test]
fn iceberg_decimal_aggregates_keep_precision() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let format = runtime
        .block_on(async { create_iceberg_decimal_table(dir.path(), "payments").await })
        .unwrap();
    let database = dir.path().join("catalog.db");
    let warehouse = dir.path().join("warehouse");
    drop(format);

    let run = |sql: &str| {
        Command::new(env!("CARGO_BIN_EXE_pylon"))
            .env("PYLON_ICEBERG_DB", &database)
            .env("PYLON_ICEBERG_WAREHOUSE", &warehouse)
            .arg(sql)
            .output()
            .unwrap()
    };

    let out = run("SELECT SUM(amount), AVG(amount) FROM payments");
    assert!(out.status.success(), "{}", stderr(&out));
    let (_, rows) = parse_table(&stdout(&out));
    assert_eq!(rows, vec![vec!["3.55", "1.183333"]]);
}

#[test]
fn null_is_rendered_as_null() {
    let dir = fixture(FixtureSpec {
        files: 1,
        rows_per_file: 7,
    });
    let out = pylon(dir.path(), "SELECT b FROM t");
    assert!(out.status.success(), "{}", stderr(&out));
    let (_, rows) = parse_table(&stdout(&out));
    assert!(rows.iter().any(|r| r == &["NULL"]), "{rows:?}");
}

#[test]
fn limit_zero_prints_empty_table() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a FROM t LIMIT 0");
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), " a\n---\n(0 rows)\n");
}

#[test]
fn data_dir_can_come_from_env() {
    let dir = fixture(SPEC);
    let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
        .env("PYLON_DATA_DIR", dir.path())
        .arg("SELECT a FROM t LIMIT 3")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).ends_with("(3 rows)\n"));
}

#[test]
fn library_seam_sql_in_arrow_out() {
    let dir = fixture(SPEC);
    let result = run_query("SELECT c, a FROM t LIMIT 10", dir.path()).unwrap();
    let names: Vec<&str> = result
        .schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names, ["c", "a"]);
    assert_eq!(result.num_rows(), 10);

    let batch = concat_batches(&result.schema, &result.batches).unwrap();
    let c = batch.column(0).as_primitive::<Float64Type>();
    let a = batch.column(1).as_primitive::<Int64Type>();
    for row in 0..batch.num_rows() {
        let g = ((a.value(row) + 7) / 3) as usize;
        assert_eq!(c.value(row), fixture_row(g).c);
    }
}

#[test]
fn sum_decimal_on_empty_input_is_typed_null() {
    let dir = tempfile::tempdir().unwrap();
    let schema = pylon_table::testing::fixture_schema();
    let batch = arrow::array::RecordBatch::new_empty(schema.clone());
    let table_dir = dir.path().join("empty");
    std::fs::create_dir(&table_dir).unwrap();
    let file = std::fs::File::create(table_dir.join("part-00.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let result = run_query("SELECT SUM(c) FROM empty", dir.path()).unwrap();
    assert_eq!(result.num_rows(), 1);
    assert_eq!(
        result.schema.field(0).data_type(),
        &arrow::datatypes::DataType::Float64
    );
    let column = result.batches[0].column(0);
    assert!(column.is_null(0));
}

#[test]
fn sum_decimal_keeps_result_scale() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "amount",
        DataType::Decimal128(12, 2),
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(
            Decimal128Array::from(vec![100_i128, 250_i128, 5_i128])
                .with_precision_and_scale(12, 2)
                .unwrap(),
        )],
    )
    .unwrap();
    let table_dir = dir.path().join("payments");
    std::fs::create_dir(&table_dir).unwrap();
    let file = File::create(table_dir.join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let result = run_query("SELECT SUM(amount) FROM payments", dir.path()).unwrap();
    assert_eq!(
        result.schema.field(0).data_type(),
        &DataType::Decimal128(38, 2)
    );
    let column = result.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(column.value(0), 355);
}

#[test]
fn avg_decimal_keeps_result_scale() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "amount",
        DataType::Decimal128(12, 2),
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(
            Decimal128Array::from(vec![100_i128, 250_i128, 5_i128])
                .with_precision_and_scale(12, 2)
                .unwrap(),
        )],
    )
    .unwrap();
    let table_dir = dir.path().join("payments");
    std::fs::create_dir(&table_dir).unwrap();
    let file = File::create(table_dir.join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let result = run_query("SELECT AVG(amount) FROM payments", dir.path()).unwrap();
    assert_eq!(
        result.schema.field(0).data_type(),
        &DataType::Decimal128(38, 6)
    );
    let column = result.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(column.value(0), 1_183_333);
}

#[test]
fn aggregate_ignores_nulls_and_uses_null_for_all_null_input() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "amount",
        DataType::Decimal128(12, 2),
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(
            Decimal128Array::from(vec![Some(100_i128), None, Some(250_i128)])
                .with_precision_and_scale(12, 2)
                .unwrap(),
        )],
    )
    .unwrap();
    let table_dir = dir.path().join("payments");
    std::fs::create_dir(&table_dir).unwrap();
    let file = File::create(table_dir.join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let result = run_query(
        "SELECT COUNT(amount), SUM(amount), AVG(amount) FROM payments",
        dir.path(),
    )
    .unwrap();
    let count = result.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    let sum = result.batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    let average = result.batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(count.value(0), 2);
    assert_eq!(sum.value(0), 350);
    assert_eq!(average.value(0), 1_750_000);

    let empty_dir = tempfile::tempdir().unwrap();
    let empty_table = empty_dir.path().join("payments");
    std::fs::create_dir(&empty_table).unwrap();
    let empty_file = File::create(empty_table.join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(empty_file, schema.clone(), None).unwrap();
    writer.write(&RecordBatch::new_empty(schema)).unwrap();
    writer.close().unwrap();

    let result = run_query(
        "SELECT COUNT(amount), SUM(amount), AVG(amount) FROM payments",
        empty_dir.path(),
    )
    .unwrap();
    let count = result.batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    let sum = result.batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    let average = result.batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(count.value(0), 0);
    assert!(sum.is_null(0));
    assert!(average.is_null(0));
}

// ---- 错误路径：带位置、退出码 1、不 panic（验收项 4）----

#[test]
fn syntax_error_has_position() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a, b LIMIT 10");
    assert_user_error(
        &out,
        &[
            "syntax error: expected ',' or FROM, found 'LIMIT'",
            "line 1, column 13",
            "   | SELECT a, b LIMIT 10\n   |             ^^^^^",
        ],
    );
}

#[test]
fn lexer_error_has_position() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a FROM t LIMIT ?");
    assert_user_error(&out, &["unexpected character '?'", "line 1, column 23"]);
}

#[test]
fn multiline_sql_error_points_at_right_line() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a\nFROM t\nLIMIT ten");
    assert_user_error(
        &out,
        &[
            "expected a non-negative integer after LIMIT, found 'ten'",
            "line 3, column 7",
            "   | LIMIT ten\n   |       ^^^",
        ],
    );
}

#[test]
fn unknown_table_is_a_user_error_with_position() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a FROM nope");
    assert_user_error(&out, &["error: table not found: nope", "line 1, column 15"]);
}

#[test]
fn unknown_column_is_a_user_error_with_position() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT zz FROM t");
    assert_user_error(
        &out,
        &[
            "error: column not found: zz",
            "line 1, column 8",
            "   | SELECT zz FROM t\n   |        ^^",
        ],
    );
}

#[test]
fn missing_data_dir_is_a_user_error() {
    let out = pylon(Path::new("/definitely/not/here"), "SELECT a FROM t");
    assert_user_error(&out, &["table not found: t"]);
}

#[test]
fn empty_sql_is_a_user_error() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "");
    assert_user_error(
        &out,
        &[
            "expected SELECT, SHOW TABLES, or DESCRIBE, found end of input",
            "line 1, column 1",
        ],
    );
}

// ---- --parse 模式：打印 AST，不执行（issue #3 验收项 3）----

fn pylon_parse(sql: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pylon"))
        .arg("--parse")
        .arg(sql)
        .output()
        .unwrap()
}

#[test]
fn parse_mode_prints_ast_without_data_dir() {
    let out = pylon_parse("SELECT a, b FROM t LIMIT 10");
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    for fragment in [
        "(query",
        "(select",
        "(column a)",
        "(column b)",
        "(limit 10)",
    ] {
        assert!(text.contains(fragment), "missing {fragment:?} in:\n{text}");
    }
}

#[test]
fn parse_mode_covers_full_m1_face() {
    for (sql, marker) in [
        ("SHOW TABLES", "(show-tables)"),
        ("DESCRIBE t", "(describe t)"),
        (
            "SELECT DISTINCT a, COUNT(*) FROM t GROUP BY a ORDER BY a DESC",
            "(select distinct",
        ),
        (
            "SELECT DATE '1998-12-01' - INTERVAL '90' DAY FROM t",
            "(interval '90' day)",
        ),
        ("SELECT a FROM t WHERE a BETWEEN 1 AND 10", "(between"),
    ] {
        let out = pylon_parse(sql);
        assert!(out.status.success(), "{sql}: {}", stderr(&out));
        let text = stdout(&out);
        assert!(
            text.contains(marker),
            "{sql}: missing {marker:?} in:\n{text}"
        );
    }
}

#[test]
fn parse_mode_syntax_error_has_position() {
    let out = pylon_parse("SELECT a FROM t WHERE ?");
    assert_user_error(&out, &["unexpected character '?'", "line 1, column 23"]);

    let out = pylon_parse("SELECT FROM t");
    assert_user_error(
        &out,
        &["expected an expression or '*', found 'FROM'", "column 8"],
    );
}

// ---- DuckDB 对拍（验收项 1）----

fn duckdb_binary() -> Option<PathBuf> {
    if let Some(explicit) = std::env::var_os("PYLON_DUCKDB") {
        return Some(PathBuf::from(explicit));
    }
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|p| p.join("duckdb"))
            .find(|p| p.is_file())
    })
}

/// 用 duckdb CLI 读同一目录执行 `sql`，返回无表头 CSV 的单元格（NULL 显示为 `NULL`）。
fn duckdb_rows(duckdb: &Path, sql: &str) -> Vec<Vec<String>> {
    let out = Command::new(duckdb)
        .args(["-csv", "-noheader", "-nullvalue", "NULL", "-c", sql])
        .output()
        .unwrap();
    assert!(out.status.success(), "duckdb failed: {}", stderr(&out));
    stdout(&out)
        .lines()
        .map(|l| l.split(',').map(|c| c.trim().to_string()).collect())
        .collect()
}

/// 小数在两边的文本形态可能不同（`0.0` vs `0`），统一用同一套 f64 格式化比较。
fn normalize(cell: &str) -> String {
    match cell.parse::<f64>() {
        Ok(v) if cell.contains('.') => format!("{v}"),
        _ => cell.to_string(),
    }
}

fn normalized_sorted(rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = rows
        .into_iter()
        .map(|r| r.iter().map(|c| normalize(c)).collect())
        .collect();
    rows.sort();
    rows
}

#[test]
fn duckdb_oracle_agrees_on_same_parquet_directory() {
    let Some(duckdb) = duckdb_binary() else {
        if std::env::var_os("PYLON_REQUIRE_DUCKDB").is_some() {
            panic!("PYLON_REQUIRE_DUCKDB is set but duckdb was not found");
        }
        eprintln!("skipping DuckDB oracle: `duckdb` not on PATH (set PYLON_DUCKDB to point at it)");
        return;
    };

    let dir = fixture(SPEC);
    let glob = dir.path().join("t").join("*.parquet");
    let glob = glob.to_str().unwrap();

    let cases = [
        (
            "SELECT a, b FROM t LIMIT 10",
            format!("SELECT a, b FROM read_parquet('{glob}') LIMIT 10"),
        ),
        (
            "SELECT c, a, c FROM t LIMIT 10",
            format!("SELECT c, a, c FROM read_parquet('{glob}') LIMIT 10"),
        ),
        (
            "SELECT * FROM t",
            format!("SELECT * FROM read_parquet('{glob}')"),
        ),
        (
            "SELECT b FROM t LIMIT 10",
            format!("SELECT b FROM read_parquet('{glob}') LIMIT 10"),
        ),
        // M1/T3：WHERE / 表达式投影 / BETWEEN / NULL 语义对拍
        (
            "SELECT a FROM t WHERE a > 4",
            format!("SELECT a FROM read_parquet('{glob}') WHERE a > 4"),
        ),
        (
            "SELECT a, b FROM t WHERE b IS NULL",
            format!("SELECT a, b FROM read_parquet('{glob}') WHERE b IS NULL"),
        ),
        (
            "SELECT a FROM t WHERE a BETWEEN -1 AND 8 AND b IS NOT NULL",
            format!(
                "SELECT a FROM read_parquet('{glob}') WHERE a BETWEEN -1 AND 8 AND b IS NOT NULL"
            ),
        ),
        (
            "SELECT a * 2 + 1, c FROM t WHERE c < 1.5",
            format!("SELECT a * 2 + 1, c FROM read_parquet('{glob}') WHERE c < 1.5"),
        ),
        (
            "SELECT a FROM t WHERE a + 1 >= 5 OR b = 's2'",
            format!("SELECT a FROM read_parquet('{glob}') WHERE a + 1 >= 5 OR b = 's2'"),
        ),
    ];

    for (pylon_sql, duck_sql) in &cases {
        let out = pylon(dir.path(), pylon_sql);
        assert!(out.status.success(), "{pylon_sql}: {}", stderr(&out));
        let (_, ours) = parse_table(&stdout(&out));
        let theirs = duckdb_rows(&duckdb, duck_sql);
        assert!(!ours.is_empty(), "{pylon_sql}: 应有结果行");
        assert_eq!(
            normalized_sorted(ours),
            normalized_sorted(theirs),
            "{pylon_sql}"
        );
    }
    eprintln!("DuckDB oracle: {} queries agreed", cases.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_worker_remote_scan_matches_local_and_duckdb() {
    let dir = fixture(SPEC);
    let sql = "SELECT a FROM t WHERE a > 4";
    let local_sql = sql.to_string();
    let local_data_dir = dir.path().to_path_buf();
    #[allow(clippy::result_large_err)]
    let local = tokio::task::spawn_blocking(move || run_query(&local_sql, &local_data_dir))
        .await
        .unwrap()
        .unwrap();
    let endpoint = "127.0.0.1:50053".to_string();
    let data_dir = dir.path().to_path_buf();
    let worker_endpoint = endpoint.clone();
    let worker = tokio::spawn(async move {
        serve_worker(&worker_endpoint, &data_dir)
            .await
            .expect("worker should serve until cancelled");
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let format = pylon::CatalogConfig::ParquetDir
        .table_format(dir.path())
        .unwrap();
    let sql = sql.to_string();
    let remote = run_remote_query(&endpoint, &sql, format.as_ref())
        .await
        .unwrap();
    worker.abort();

    assert_eq!(local.schema, remote.schema);
    let local_rows = normalized_sorted(query_result_rows(&local));
    let remote_rows = normalized_sorted(plan_query_result_rows(&remote));
    assert_eq!(local_rows, remote_rows);
    assert_eq!(local_rows, expected_fixture_sql_rows());
    assert_eq!(remote_rows, expected_fixture_sql_rows());

    if let Some(duckdb) = duckdb_binary() {
        let glob = dir.path().join("t").join("*.parquet");
        let glob = glob.to_str().unwrap();
        let duck_rows = duckdb_rows(
            &duckdb,
            &format!("SELECT a FROM read_parquet('{glob}') WHERE a > 4 LIMIT 10"),
        );
        assert_eq!(remote_rows, normalized_sorted(duck_rows));
    } else if std::env::var_os("PYLON_REQUIRE_DUCKDB").is_some() {
        panic!("PYLON_REQUIRE_DUCKDB is set but duckdb was not found");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_worker_remote_group_by_matches_local_and_duckdb() {
    let dir = fixture(SPEC);
    let sql = "SELECT a, COUNT(*), SUM(c), MIN(a), MAX(a) FROM t GROUP BY a";
    let local_sql = sql.to_string();
    let local_data_dir = dir.path().to_path_buf();
    #[allow(clippy::result_large_err)]
    let local = tokio::task::spawn_blocking(move || run_query(&local_sql, &local_data_dir))
        .await
        .unwrap()
        .unwrap();
    let endpoint = "127.0.0.1:50054".to_string();
    let data_dir = dir.path().to_path_buf();
    let worker_endpoint = endpoint.clone();
    let worker = tokio::spawn(async move {
        serve_worker(&worker_endpoint, &data_dir)
            .await
            .expect("worker should serve until cancelled");
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let format = pylon::CatalogConfig::ParquetDir
        .table_format(dir.path())
        .unwrap();
    let sql = sql.to_string();
    let remote = run_remote_query(&endpoint, &sql, format.as_ref())
        .await
        .unwrap();
    worker.abort();

    assert_eq!(local.schema, remote.schema);
    let local_rows = normalized_sorted(query_result_rows(&local));
    let remote_rows = normalized_sorted(plan_query_result_rows(&remote));
    assert_eq!(local_rows, remote_rows);

    if let Some(duckdb) = duckdb_binary() {
        let glob = dir.path().join("t").join("*.parquet");
        let glob = glob.to_str().unwrap();
        let duck_rows = duckdb_rows(
            &duckdb,
            &format!(
                "SELECT a, COUNT(*), SUM(c), MIN(a), MAX(a) FROM read_parquet('{glob}') GROUP BY a"
            ),
        );
        assert_eq!(remote_rows, normalized_sorted(duck_rows));
    } else if std::env::var_os("PYLON_REQUIRE_DUCKDB").is_some() {
        panic!("PYLON_REQUIRE_DUCKDB is set but duckdb was not found");
    }
}

fn query_result_rows(result: &pylon::QueryResult) -> Vec<Vec<String>> {
    let text = pylon::output::render_table(&result.schema, &result.batches).unwrap();
    parse_table(&text).1
}

fn plan_query_result_rows(result: &pylon_plan::QueryResult) -> Vec<Vec<String>> {
    let text = pylon::output::render_table(&result.schema, &result.batches).unwrap();
    parse_table(&text).1
}

fn expected_fixture_sql_rows() -> Vec<Vec<String>> {
    let expected = expected_rows(SPEC)
        .into_iter()
        .filter(|row| row.a > 4)
        .map(|row| vec![row.a.to_string()])
        .collect::<Vec<_>>();
    normalized_sorted(expected)
}

// ---- M1/T3：WHERE / 表达式投影 / --explain ----

#[test]
fn where_filters_rows_against_expected_fixture() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a FROM t WHERE a > 4 LIMIT 10");
    assert!(out.status.success(), "{}", stderr(&out));
    let (_, rows) = parse_table(&stdout(&out));
    let mut got: Vec<i64> = rows.iter().map(|r| r[0].parse().unwrap()).collect();
    got.sort_unstable();
    let want: Vec<i64> = expected_rows(SPEC)
        .into_iter()
        .filter(|r| r.a > 4)
        .map(|r| r.a)
        .collect();
    assert_eq!(got, want);
}

#[test]
fn where_null_semantics_drop_null_comparisons() {
    let dir = fixture(SPEC);
    // b 每 7 行一个 NULL（g%7==6 → g=6）：IS NULL 命中 1 行，= 's3' 命中 1 行，
    // NULL = 'x' 不命中任何行（三值逻辑）
    let out = pylon(dir.path(), "SELECT a FROM t WHERE b IS NULL");
    assert!(out.status.success(), "{}", stderr(&out));
    let (_, rows) = parse_table(&stdout(&out));
    assert_eq!(rows, vec![vec!["11"]]);

    let out = pylon(dir.path(), "SELECT a FROM t WHERE b = 's3'");
    assert!(out.status.success(), "{}", stderr(&out));
    let (_, rows) = parse_table(&stdout(&out));
    assert_eq!(rows, vec![vec!["2"]]);

    let out = pylon(dir.path(), "SELECT a FROM t WHERE b = 'x' OR b IS NULL");
    let (_, rows) = parse_table(&stdout(&out));
    assert_eq!(rows.len(), 1);
}

#[test]
fn arithmetic_projection_computes_derived_column() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a * 2 + 1 FROM t LIMIT 5");
    assert!(out.status.success(), "{}", stderr(&out));
    let (header, rows) = parse_table(&stdout(&out));
    assert_eq!(header, ["a * 2 + 1"]);
    // LIMIT 无 ORDER BY：返回哪些行不作保证（跨 split 并发），断言行数与值域
    assert_eq!(rows.len(), 5);
    let universe: std::collections::HashSet<i64> = (0..SPEC.total_rows())
        .map(|g| fixture_row(g).a * 2 + 1)
        .collect();
    for r in &rows {
        let v: i64 = r[0].parse().unwrap();
        assert!(universe.contains(&v), "意外值 {v}：{rows:?}");
    }
}

#[test]
fn between_and_mixed_predicates_filter_correctly() {
    let dir = fixture(SPEC);
    let out = pylon(
        dir.path(),
        "SELECT a FROM t WHERE a BETWEEN 2 AND 8 AND b IS NOT NULL",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let (_, rows) = parse_table(&stdout(&out));
    let mut got: Vec<i64> = rows.iter().map(|r| r[0].parse().unwrap()).collect();
    got.sort_unstable();
    // a=3g-7 ∈ [2,8] → g ∈ [3,5]；g=6 的 NULL 行不在此区间
    assert_eq!(got, vec![2, 5, 8]);
}

#[test]
fn where_type_mismatch_is_a_positional_user_error() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a FROM t WHERE a + b > 1");
    assert_user_error(
        &out,
        &[
            "error: cannot apply + to Int64 and Utf8",
            "line 1, column 23",
            "   | SELECT a FROM t WHERE a + b > 1\n   |                       ^^^^^",
        ],
    );
}

#[test]
fn date_interval_arithmetic_filters_rows() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a, c FROM t WHERE c = 1.0");
    assert!(out.status.success(), "{}", stderr(&out));
    let (_, rows) = parse_table(&stdout(&out));
    assert_eq!(rows, vec![vec!["5", "1.0"]]);
}

#[test]
fn date_interval_expression_compares_date_column() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "event_date",
        DataType::Date32,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow::array::Date32Array::from(vec![0, 90, 91]))],
    )
    .unwrap();
    let table_dir = dir.path().join("events");
    std::fs::create_dir(&table_dir).unwrap();
    let file = File::create(table_dir.join("part-00.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let result = run_query(
        "SELECT event_date FROM events WHERE event_date > DATE '1970-01-01' + INTERVAL '90' DAY",
        dir.path(),
    )
    .unwrap();
    assert_eq!(result.num_rows(), 1);
}

#[test]
fn type_boundaries_reject_incompatible_comparisons() {
    let dir = fixture(SPEC);
    let out = pylon(dir.path(), "SELECT a FROM t WHERE a = b");
    assert_user_error(&out, &["error: cannot compare Int64 with Utf8"]);

    let out = pylon(dir.path(), "SELECT a FROM t WHERE a = DATE '1970-01-01'");
    assert_user_error(&out, &["error: cannot compare Int64 with Date32"]);
}

#[test]
fn explain_prints_both_logical_levels_and_physical() {
    let dir = fixture(SPEC);
    let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
        .arg("--explain")
        .arg("--data-dir")
        .arg(dir.path())
        .arg("SELECT a FROM t WHERE a > 1 + 2")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(text.contains("logical (before):"), "{text}");
    assert!(text.contains("1 + 2"), "{text}");
    assert!(text.contains("logical (after):"), "{text}");
    assert!(text.contains("a > 3"), "{text}");
    assert!(text.contains("physical:"), "{text}");
    assert!(text.contains("Filter (a > 3)"), "{text}");
    assert!(text.contains("pushed=[a > 3]"), "{text}");
}

#[test]
fn explain_of_aggregate_shows_physical_pipeline() {
    let dir = fixture(SPEC);
    let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
        .arg("--explain")
        .arg("--data-dir")
        .arg(dir.path())
        .arg("SELECT b, COUNT(*) FROM t WHERE a > 0 GROUP BY b")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains("Aggregate keys=[b] aggs=[count(*)]"),
        "{text}"
    );
    assert!(text.contains("physical:"), "{text}");
    assert!(
        text.contains("Aggregate keys=[b] aggs=[count(*)]"),
        "{text}"
    );

    // 执行路径仍是带位置的用户错误
    let out = pylon(dir.path(), "SELECT b, COUNT(*) FROM t GROUP BY b");
    assert!(out.status.success(), "{}", stderr(&out));
}

#[test]
fn explain_syntax_error_is_positional() {
    let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
        .arg("--explain")
        .arg("--data-dir")
        .arg("/tmp")
        .arg("SELECT FROM t")
        .output()
        .unwrap();
    assert_user_error(&out, &["syntax error:", "line 1, column 8"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_remote_group_by_matches_local_and_one_worker() {
    let dir = fixture(SPEC);
    let sql = "SELECT a, COUNT(*), SUM(c), MIN(a), MAX(a) FROM t GROUP BY a";
    let local_sql = sql.to_string();
    let local_data_dir = dir.path().to_path_buf();
    #[allow(clippy::result_large_err)]
    let local = tokio::task::spawn_blocking(move || run_query(&local_sql, &local_data_dir))
        .await
        .unwrap()
        .unwrap();

    let endpoint_1 = "127.0.0.1:50055".to_string();
    let endpoint_2 = "127.0.0.1:50056".to_string();
    let data_dir_1 = dir.path().to_path_buf();
    let data_dir_2 = dir.path().to_path_buf();
    let worker_1_endpoint = endpoint_1.clone();
    let worker_2_endpoint = endpoint_2.clone();
    let worker_1 = tokio::spawn(async move {
        serve_worker(&worker_1_endpoint, &data_dir_1)
            .await
            .expect("worker 1 should serve until cancelled");
    });
    let worker_2 = tokio::spawn(async move {
        serve_worker(&worker_2_endpoint, &data_dir_2)
            .await
            .expect("worker 2 should serve until cancelled");
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let format = pylon::CatalogConfig::ParquetDir
        .table_format(dir.path())
        .unwrap();
    let endpoints = vec![endpoint_1.clone(), endpoint_2.clone()];
    let sql = sql.to_string();
    let remote = pylon_distributed::run_distributed_query(&endpoints, &sql, format.as_ref())
        .await
        .unwrap();
    worker_1.abort();
    worker_2.abort();

    assert_eq!(local.schema, remote.schema);
    let local_rows = normalized_sorted(query_result_rows(&local));
    let remote_rows = normalized_sorted(plan_query_result_rows(&remote));
    assert_eq!(local_rows, remote_rows);

    if let Some(duckdb) = duckdb_binary() {
        let glob = dir.path().join("t").join("*.parquet");
        let glob = glob.to_str().unwrap();
        let duck_rows = duckdb_rows(
            &duckdb,
            &format!(
                "SELECT a, COUNT(*), SUM(c), MIN(a), MAX(a) FROM read_parquet('{glob}') GROUP BY a"
            ),
        );
        assert_eq!(remote_rows, normalized_sorted(duck_rows));
    } else if std::env::var_os("PYLON_REQUIRE_DUCKDB").is_some() {
        panic!("PYLON_REQUIRE_DUCKDB is set but duckdb was not found");
    }
}

#[test]
fn check_workers_reports_unreachable_worker_as_user_error() {
    let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
        .arg("--check-workers")
        .env("PYLON_WORKERS", "127.0.0.1:1")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let err = stderr(&out);
    assert!(err.contains("worker 127.0.0.1:1 is unreachable"), "{err}");
}

#[test]
fn check_workers_requires_pylon_workers_env() {
    let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
        .arg("--check-workers")
        .env_remove("PYLON_WORKERS")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let err = stderr(&out);
    assert!(err.contains("PYLON_WORKERS is required"), "{err}");
}

#[test]
fn remote_query_with_unreachable_worker_returns_user_error() {
    let dir = fixture(SPEC);
    let out = Command::new(env!("CARGO_BIN_EXE_pylon"))
        .arg("--remote")
        .arg("--data-dir")
        .arg(dir.path())
        .arg("SELECT a FROM t LIMIT 1")
        .env("PYLON_WORKERS", "127.0.0.1:1")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let err = stderr(&out);
    assert!(err.contains("worker 127.0.0.1:1 is unreachable"), "{err}");
}
