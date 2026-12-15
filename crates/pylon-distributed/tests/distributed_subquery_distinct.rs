use std::fs::{self, File};
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::ArrowWriter;
use pylon_exec::PipelineDriver;
use tokio::task::JoinHandle;

fn values_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]))
}

fn write_values(root: &Path, g: &[i64], v: &[Option<i64>], file_index: usize) {
    let schema = values_schema();
    let directory = root.join("values");
    fs::create_dir_all(&directory).unwrap();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(g.to_vec())),
            Arc::new(Int64Array::from(v.to_vec())),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(
        File::create(directory.join(format!("part-{file_index}.parquet"))).unwrap(),
        schema,
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    write_values(dir.path(), &[1, 1], &[Some(10), Some(10)], 0);
    write_values(dir.path(), &[1, 1, 2], &[Some(20), Some(30), None], 1);
    dir
}

async fn allocate_endpoint() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().to_string()
}

async fn start_worker(endpoint: String, data_dir: &Path) -> JoinHandle<()> {
    let data_dir = data_dir.to_path_buf();
    tokio::spawn(async move {
        pylon_distributed::serve_worker(&endpoint, &data_dir)
            .await
            .expect("worker should serve until cancelled");
    })
}

fn duckdb_binary() -> Option<PathBuf> {
    if let Some(explicit) = std::env::var_os("PYLON_DUCKDB") {
        return Some(PathBuf::from(explicit));
    }
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|path| path.join("duckdb"))
            .find(|path| path.is_file())
    })
}

fn duckdb_int_rows(duckdb: &Path, sql: &str) -> Vec<Vec<Option<i64>>> {
    let output = Command::new(duckdb)
        .args(["-csv", "-noheader", "-nullvalue", "NULL", "-c", sql])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "duckdb failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            line.split(',')
                .map(|value| (value != "NULL").then(|| value.parse().unwrap()))
                .collect()
        })
        .collect()
}

fn sorted_int_rows(result: &pylon_plan::QueryResult) -> Vec<Vec<Option<i64>>> {
    let mut rows = int_rows(result);
    rows.sort();
    rows
}

#[allow(clippy::result_large_err)]
async fn run_local(
    sql: &str,
    data_dir: &Path,
) -> Result<pylon_plan::QueryResult, Box<dyn std::error::Error>> {
    let sql = sql.to_string();
    let data_dir = data_dir.to_path_buf();
    #[allow(clippy::result_large_err)]
    tokio::task::spawn_blocking(move || {
        let format = pylon_table::ParquetDirFormat::new(&data_dir);
        let pipeline = pylon_plan::plan(&sql, &format).map_err(|error| error.to_string())?;
        let batches = PipelineDriver::default()
            .run(&pipeline)
            .map_err(|error| error.to_string())?;
        Ok::<_, String>(pylon_plan::QueryResult {
            schema: pipeline.output_schema,
            batches,
        })
    })
    .await?
    .map_err(Into::into)
}

fn int_rows(result: &pylon_plan::QueryResult) -> Vec<Vec<Option<i64>>> {
    let batch = concat_batches(&result.schema, &result.batches).expect("valid result batches");
    (0..batch.num_rows())
        .map(|row| {
            (0..batch.num_columns())
                .map(|column| {
                    let values = batch
                        .column(column)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("int output");
                    values
                        .is_null(row)
                        .then_some(())
                        .is_none()
                        .then_some(values.value(row))
                })
                .collect()
        })
        .collect()
}

fn assert_same_result(
    sql: &str,
    local: &pylon_plan::QueryResult,
    remote: &pylon_plan::QueryResult,
) {
    assert_eq!(local.schema, remote.schema, "{sql}");
    let mut expected = int_rows(local);
    expected.sort();
    let mut actual = int_rows(remote);
    actual.sort();
    assert_eq!(expected, actual, "{sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uncorrelated_subqueries_match_local_across_workers() {
    let dir = fixture();
    let endpoint_1 = allocate_endpoint().await;
    let endpoint_2 = allocate_endpoint().await;
    let worker_1 = start_worker(endpoint_1.clone(), dir.path()).await;
    let worker_2 = start_worker(endpoint_2.clone(), dir.path()).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let format = pylon_table::ParquetDirFormat::new(dir.path());
    let cases = [
        "SELECT (SELECT max(v) FROM values) AS max_v FROM values",
        "SELECT (SELECT v FROM values WHERE v > 100) AS missing FROM values",
        "SELECT g, v FROM values WHERE v IN (SELECT v FROM values)",
        "SELECT g, v FROM values WHERE v NOT IN (SELECT v + 1 FROM values)",
    ];
    for sql in cases {
        let local = run_local(sql, dir.path()).await.unwrap();
        let one_worker = pylon_distributed::run_distributed_query(
            std::slice::from_ref(&endpoint_1),
            sql,
            &format,
        )
        .await
        .unwrap();
        let two_workers = pylon_distributed::run_distributed_query(
            &[endpoint_1.clone(), endpoint_2.clone()],
            sql,
            &format,
        )
        .await
        .unwrap();
        assert_same_result(sql, &local, &one_worker);
        assert_same_result(sql, &local, &two_workers);
        let Some(duckdb) = duckdb_binary() else {
            if std::env::var_os("PYLON_REQUIRE_DUCKDB").is_some() {
                panic!("PYLON_REQUIRE_DUCKDB is set but duckdb was not found");
            }
            continue;
        };
        let glob = dir.path().join("values").join("*.parquet");
        let glob = glob.to_str().unwrap();
        let duck_sql = sql.replace("FROM values", &format!("FROM read_parquet('{glob}')"));
        let expected = duckdb_int_rows(&duckdb, &duck_sql);
        assert_eq!(sorted_int_rows(&local), expected, "{sql} local vs DuckDB");
        assert_eq!(
            sorted_int_rows(&two_workers),
            expected,
            "{sql} 2W vs DuckDB"
        );
    }
    worker_1.abort();
    worker_2.abort();
}

#[test]
fn encode_fragment_rejects_unmaterialized_subqueries() {
    let dir = fixture();
    let format = pylon_table::ParquetDirFormat::new(dir.path());
    let pipeline = pylon_plan::plan(
        "SELECT (SELECT max(v) FROM values) AS max_v FROM values",
        &format,
    )
    .unwrap();
    assert!(!pipeline.subqueries.is_empty());
    let error = pylon_distributed::encode_fragment(&pipeline, &[]).unwrap_err();
    assert!(matches!(error, pylon_distributed::FragmentError::Encode(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn count_distinct_matches_local_across_workers() {
    let dir = fixture();
    let endpoint_1 = allocate_endpoint().await;
    let endpoint_2 = allocate_endpoint().await;
    let worker_1 = start_worker(endpoint_1.clone(), dir.path()).await;
    let worker_2 = start_worker(endpoint_2.clone(), dir.path()).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let format = pylon_table::ParquetDirFormat::new(dir.path());
    let sql = "SELECT g, COUNT(DISTINCT v) AS distinct_values \
               FROM values GROUP BY g";
    let local = run_local(sql, dir.path()).await.unwrap();
    let one_worker =
        pylon_distributed::run_distributed_query(std::slice::from_ref(&endpoint_1), sql, &format)
            .await
            .unwrap();
    let two_workers =
        pylon_distributed::run_distributed_query(&[endpoint_1, endpoint_2], sql, &format)
            .await
            .unwrap();
    assert_same_result(sql, &local, &one_worker);
    assert_same_result(sql, &local, &two_workers);
    let mut rows = int_rows(&two_workers);
    rows.sort();
    assert_eq!(rows, [vec![Some(1), Some(3)], vec![Some(2), Some(0)]]);
    worker_1.abort();
    worker_2.abort();
}
