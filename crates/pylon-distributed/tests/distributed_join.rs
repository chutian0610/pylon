use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::ArrowWriter;
use pylon_distributed::{JoinExchangeRequest, WireJoinKind, WireJoinSpec};
use pylon_exec::PipelineDriver;

const ENDPOINT_1: &str = "127.0.0.1:50057";
const ENDPOINT_2: &str = "127.0.0.1:50058";
const ENDPOINT_3: &str = "127.0.0.1:50059";

fn join_schema(value_name: &str, width: usize) -> SchemaRef {
    let mut fields = vec![
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
    ];
    if width == 2 {
        fields.remove(1);
        fields[0] = Field::new("k", DataType::Int64, true);
    }
    fields.push(Field::new(value_name, DataType::Int64, true));
    Arc::new(Schema::new(fields))
}

fn write_join_table(
    root: &Path,
    table: &str,
    value_name: &str,
    width: usize,
    rows: &[&[Option<i64>]],
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = join_schema(value_name, width);
    let directory = root.join(table);
    fs::create_dir_all(&directory)?;
    let rows_per_file = rows.len().div_ceil(2);
    for (file_index, file_rows) in rows.chunks(rows_per_file).enumerate() {
        let mut columns: Vec<ArrayRef> = Vec::new();
        if width == 3 {
            columns.push(Arc::new(Int64Array::from(
                file_rows.iter().map(|row| row[0]).collect::<Vec<_>>(),
            )));
            columns.push(Arc::new(Int64Array::from(
                file_rows.iter().map(|row| row[1]).collect::<Vec<_>>(),
            )));
        } else {
            columns.push(Arc::new(Int64Array::from(
                file_rows.iter().map(|row| row[0]).collect::<Vec<_>>(),
            )));
        }
        columns.push(Arc::new(Int64Array::from(
            file_rows
                .iter()
                .map(|row| row[width - 1])
                .collect::<Vec<_>>(),
        )));
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        let path = directory.join(format!("part-{file_index:02}.parquet"));
        let mut writer = ArrowWriter::try_new(File::create(path)?, schema.clone(), None)?;
        writer.write(&batch)?;
        writer.close()?;
    }
    Ok(())
}

fn join_fixture() -> Result<tempfile::TempDir, Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    write_join_table(
        dir.path(),
        "single_left",
        "value",
        2,
        &[
            &[Some(1), Some(10)],
            &[Some(1), Some(11)],
            &[Some(2), Some(20)],
            &[Some(3), Some(30)],
            &[None, Some(40)],
        ],
    )?;
    write_join_table(
        dir.path(),
        "single_right",
        "right_value",
        2,
        &[
            &[Some(1), Some(100)],
            &[Some(1), Some(101)],
            &[Some(2), Some(200)],
            &[None, Some(900)],
            &[Some(4), Some(400)],
        ],
    )?;
    write_join_table(
        dir.path(),
        "single_third",
        "third_value",
        2,
        &[
            &[Some(1), Some(1000)],
            &[Some(2), Some(2000)],
            &[Some(3), Some(3000)],
        ],
    )?;
    write_join_table(
        dir.path(),
        "compound_left",
        "left_value",
        3,
        &[
            &[Some(1), Some(10), Some(100)],
            &[Some(1), Some(10), Some(101)],
            &[Some(2), Some(20), Some(200)],
            &[None, Some(30), Some(300)],
        ],
    )?;
    write_join_table(
        dir.path(),
        "compound_right",
        "right_value",
        3,
        &[
            &[Some(1), Some(10), Some(1000)],
            &[Some(1), Some(10), Some(1001)],
            &[Some(2), Some(20), Some(2000)],
            &[Some(4), None, Some(4000)],
        ],
    )?;
    Ok(dir)
}

async fn start_worker(endpoint: &'static str, data_dir: &Path) -> tokio::task::JoinHandle<()> {
    let data_dir = data_dir.to_path_buf();
    tokio::spawn(async move {
        pylon_distributed::serve_worker(endpoint, &data_dir)
            .await
            .expect("worker should serve until cancelled");
    })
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

fn optional_int_rows(result: &pylon_plan::QueryResult) -> Vec<Vec<Option<i64>>> {
    let schema = concat_batches(&result.schema, &result.batches).expect("valid result batches");
    (0..schema.num_rows())
        .map(|row| {
            (0..schema.num_columns())
                .map(|column| {
                    let values = schema
                        .column(column)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("int join output");
                    if values.is_null(row) {
                        None
                    } else {
                        Some(values.value(row))
                    }
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn assert_same_result(
    sql: &str,
    local: &pylon_plan::QueryResult,
    remote: &pylon_plan::QueryResult,
) {
    assert_eq!(local.schema, remote.schema, "{sql}");
    let mut expected = optional_int_rows(local);
    expected.sort();
    let mut actual = optional_int_rows(remote);
    actual.sort();
    assert_eq!(expected, actual, "{sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_hash_join_matches_one_worker_and_local() {
    let dir = join_fixture().unwrap();
    let worker_1 = start_worker(ENDPOINT_1, dir.path()).await;
    let worker_2 = start_worker(ENDPOINT_2, dir.path()).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let cases = [
        "SELECT l.left_value, r.right_value FROM compound_left l \
         JOIN compound_right r ON l.k1 = r.k1 AND l.k2 = r.k2",
        "SELECT l.k, r.right_value FROM single_left l \
         LEFT JOIN single_right r ON l.k = r.k",
        "SELECT l.value FROM single_left l \
         JOIN single_right r ON l.k = r.k WHERE l.value > 10",
        "SELECT l.value FROM single_left l \
         JOIN single_right r ON l.k = r.k WHERE r.right_value > 100",
        "SELECT l.value + 1, r.right_value + 10 \
         FROM single_left l JOIN single_right r ON l.k = r.k",
        "SELECT l.value + r.right_value \
         FROM single_left l JOIN single_right r ON l.k = r.k",
        "SELECT r.k, l.value FROM single_left l \
         RIGHT JOIN single_right r ON l.k = r.k",
        "SELECT l.value, r.right_value, t.third_value \
         FROM single_left l \
         JOIN single_right r ON l.k = r.k \
         JOIN single_third t ON l.k = t.k",
        "SELECT l.k, COUNT(*), SUM(l.value + r.right_value) \
         FROM single_left l JOIN single_right r ON l.k = r.k \
         GROUP BY l.k HAVING COUNT(*) > 1",
    ];
    let format = pylon_table::ParquetDirFormat::new(dir.path());
    for sql in cases {
        let local = run_local(sql, dir.path()).await.unwrap();
        let one_worker =
            pylon_distributed::run_distributed_query(&[ENDPOINT_1.to_string()], sql, &format)
                .await
                .unwrap();
        let two_workers = pylon_distributed::run_distributed_query(
            &[ENDPOINT_1.to_string(), ENDPOINT_2.to_string()],
            sql,
            &format,
        )
        .await
        .unwrap();
        assert_same_result(sql, &local, &one_worker);
        assert_same_result(sql, &local, &two_workers);

        let repeat = pylon_distributed::run_distributed_query(
            &[ENDPOINT_1.to_string(), ENDPOINT_2.to_string()],
            sql,
            &format,
        )
        .await
        .unwrap();
        assert_same_result(sql, &two_workers, &repeat);
    }

    let ordered_sql = "SELECT l.k, COUNT(*) AS rows \
                       FROM single_left l JOIN single_right r ON l.k = r.k \
                       GROUP BY l.k ORDER BY k DESC LIMIT 2";
    let local = run_local(ordered_sql, dir.path()).await.unwrap();
    let remote = pylon_distributed::run_distributed_query(
        &[ENDPOINT_1.to_string(), ENDPOINT_2.to_string()],
        ordered_sql,
        &format,
    )
    .await
    .unwrap();
    let expected = optional_int_rows(&local);
    let actual = optional_int_rows(&remote);
    assert_eq!(expected, actual);
    assert!(
        actual.windows(2).all(|pair| pair[0][0] >= pair[1][0]),
        "remote join result is not ordered: {actual:?}"
    );

    worker_1.abort();
    worker_2.abort();
}

#[tokio::test]
async fn unreachable_worker_join_returns_user_visible_error() {
    let dir = join_fixture().unwrap();
    let format = pylon_table::ParquetDirFormat::new(dir.path());
    let error = pylon_distributed::run_distributed_query(
        &["127.0.0.1:1".to_string()],
        "SELECT l.value FROM single_left l JOIN single_right r ON l.k = r.k",
        &format,
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("worker 127.0.0.1:1 is unreachable"),
        "{error}"
    );
}

#[test]
fn arbitrary_join_key_columns_hash_partition_consistently() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(Int64Array::from(vec![Some(1), Some(1), Some(2), None])),
            Arc::new(Int64Array::from(vec![
                Some(10),
                Some(10),
                Some(20),
                Some(30),
            ])),
        ],
    )
    .unwrap();
    let partitions =
        pylon_distributed::hash_partition_batches_by_columns(&[batch], &[1, 2], 2).unwrap();
    let total: usize = partitions
        .iter()
        .map(|partition| {
            partition
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>()
        })
        .sum();
    assert_eq!(total, 4);
    let mut key_partition = std::collections::HashMap::new();
    for (partition_index, partition) in partitions.iter().enumerate() {
        for batch in partition {
            let first = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let second = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                if first.is_null(row) {
                    continue;
                }
                let key = (first.value(row), second.value(row));
                let previous = key_partition.insert(key, partition_index);
                if let Some(previous) = previous {
                    assert_eq!(previous, partition_index, "key {key:?} moved partitions");
                }
            }
        }
    }
    assert!(partitions.iter().all(|partition| {
        partition
            .iter()
            .all(|batch| batch.schema().fields().len() == 3)
    }));
}

#[tokio::test]
async fn join_exchange_memory_limit_returns_user_visible_error() {
    let dir = join_fixture().unwrap();
    let worker = start_worker(ENDPOINT_3, dir.path()).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let schema = join_schema("value", 2);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![10])),
        ],
    )
    .unwrap();
    let request = JoinExchangeRequest {
        join_spec: WireJoinSpec {
            kind: WireJoinKind::Inner,
            probe_keys: Vec::new(),
            build_keys: Vec::new(),
            residual: None,
            schema: schema_bytes(&schema),
        },
        probe_schema: schema_bytes(&schema),
        build_schema: schema_bytes(&schema),
        post_join_projection: Vec::new(),
        output_schema: schema_bytes(&schema),
        probe_row_count: 0,
        memory_limit_bytes: 1,
    };
    let error =
        pylon_distributed::exchange_join_with_worker(ENDPOINT_3, &request, Vec::new(), vec![batch])
            .await
            .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("failed exchange"), "{message}");
    assert!(message.contains("exceeding limit of 1 bytes"), "{message}");
    worker.abort();
}

fn schema_bytes(schema: &SchemaRef) -> Vec<u8> {
    let mut buffer = Vec::new();
    let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buffer, schema).unwrap();
    writer.finish().unwrap();
    buffer
}
