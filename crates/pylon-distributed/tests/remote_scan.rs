use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::ArrowWriter;
use pylon_distributed::{
    decode_fragment, encode_fragment, execute_fragment, run_remote_scan, serve_worker,
};
use pylon_expr::Scalar;
use pylon_expr::serde::WireScalar;
use tokio::task::JoinHandle;

async fn start_worker(endpoint: String, data_dir: PathBuf) -> JoinHandle<()> {
    tokio::spawn(async move {
        serve_worker(&endpoint, &data_dir)
            .await
            .expect("worker should serve until cancelled");
    })
}

fn write_parquet(root: &Path, batches: Vec<RecordBatch>) -> PathBuf {
    let directory = root.join("orders");
    fs::create_dir_all(&directory).unwrap();
    let path = directory.join("part.parquet");
    let mut writer = ArrowWriter::try_new(
        fs::File::create(&path).unwrap(),
        batches.first().unwrap().schema(),
        None,
    )
    .unwrap();
    for batch in batches {
        writer.write(&batch).unwrap();
    }
    writer.close().unwrap();
    path
}

fn batch(schema: &SchemaRef, order_id: Vec<i64>, region: Vec<&str>) -> RecordBatch {
    RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(order_id)),
            Arc::new(StringArray::from(region)),
        ],
    )
    .unwrap()
}

#[test]
fn fragment_roundtrip_executes_scan_filter_and_project() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ]));
    let data_dir = tempfile::tempdir().unwrap();
    write_parquet(
        data_dir.path(),
        vec![batch(&schema, vec![1, 2, 3], vec!["west", "east", "west"])],
    );
    let format = pylon_table::ParquetDirFormat::new(data_dir.path());
    let pipeline = pylon_plan::plan(
        "SELECT order_id + 1 FROM orders WHERE region = 'west'",
        &format,
    )
    .unwrap();
    unsafe {
        std::env::set_var("PYLON_DATA_DIR", data_dir.path());
    }

    let encoded = encode_fragment(&pipeline, &[]).unwrap();
    let decoded = decode_fragment(&encoded).unwrap();
    assert_eq!(decoded.table, pipeline.table);
    assert_eq!(decoded.projection, pipeline.scan.projection);
    let result = execute_fragment(&decoded, data_dir.path()).unwrap();
    let rows: usize = result.batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 2);
    assert_eq!(
        result.schema,
        Arc::new(Schema::new(vec![Field::new(
            "order_id + 1",
            DataType::Int64,
            true
        )]))
    );
}

#[tokio::test]
async fn flight_worker_executes_remote_scan() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ]));
    let data_dir = tempfile::tempdir().unwrap();
    write_parquet(
        data_dir.path(),
        vec![batch(&schema, vec![1, 2, 3], vec!["west", "east", "west"])],
    );
    let format = pylon_table::ParquetDirFormat::new(data_dir.path());
    let pipeline = pylon_plan::plan(
        "SELECT order_id + 1 FROM orders WHERE region = 'west'",
        &format,
    )
    .unwrap();
    let fragment = decode_fragment(&encode_fragment(&pipeline, &[]).unwrap()).unwrap();
    let endpoint = "127.0.0.1:50052".to_string();
    let worker = start_worker(endpoint.clone(), data_dir.path().to_path_buf()).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let result = run_remote_scan(&endpoint, &fragment).await.unwrap();
    let rows: usize = result.batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 2);
    worker.abort();
}

#[test]
fn fragment_roundtrip_executes_group_by_aggregate() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("amount", DataType::Float64, true),
    ]));
    let data_dir = tempfile::tempdir().unwrap();
    let directory = data_dir.path().join("orders");
    fs::create_dir_all(&directory).unwrap();
    let path = directory.join("part.parquet");
    let batches = vec![
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["west", "east", "west"])),
                Arc::new(arrow::array::Float64Array::from(vec![
                    Some(10.0),
                    Some(20.0),
                    Some(30.0),
                ])),
            ],
        )
        .unwrap(),
    ];
    let mut writer = ArrowWriter::try_new(
        fs::File::create(&path).unwrap(),
        batches.first().unwrap().schema(),
        None,
    )
    .unwrap();
    for batch in &batches {
        writer.write(batch).unwrap();
    }
    writer.close().unwrap();

    let format = pylon_table::ParquetDirFormat::new(data_dir.path());
    let pipeline = pylon_plan::plan(
        "SELECT region, COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount) FROM orders GROUP BY region",
        &format,
    )
    .unwrap();
    let encoded = encode_fragment(&pipeline, &[]).unwrap();
    let decoded = decode_fragment(&encoded).unwrap();
    assert!(decoded.aggregate.is_some());
    let result = execute_fragment(&decoded, data_dir.path()).unwrap();
    let rows: usize = result.batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 2);
}

#[test]
fn hash_partition_is_stable_and_complete() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("pylon_key_0", DataType::Utf8, true),
        Field::new("pylon_count", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        ],
    )
    .unwrap();
    let batch_for_repeatability = batch.clone();
    let partitions = pylon_distributed::hash_partition_batches(&[batch], 1, 2).unwrap();
    assert_eq!(partitions.len(), 2);
    let total: usize = partitions
        .iter()
        .map(|p| p.iter().map(|b| b.num_rows()).sum::<usize>())
        .sum();
    assert_eq!(total, 4);

    let again =
        pylon_distributed::hash_partition_batches(&[batch_for_repeatability], 1, 2).unwrap();
    for (a, b) in partitions.iter().zip(again.iter()) {
        let a_rows: Vec<usize> = a.iter().map(|batch| batch.num_rows()).collect();
        let b_rows: Vec<usize> = b.iter().map(|batch| batch.num_rows()).collect();
        assert_eq!(a_rows, b_rows);
    }
}

#[test]
fn hash_partition_preserves_all_rows_for_empty_group_key() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]))],
    )
    .unwrap();

    let partitions = pylon_distributed::hash_partition_batches(&[batch], 0, 2).unwrap();
    assert_eq!(partitions.len(), 2);
    let total: usize = partitions
        .iter()
        .map(|partition| {
            partition
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>()
        })
        .sum();
    assert_eq!(total, 5);
}

#[test]
fn decimal_scalar_survives_json_wire_roundtrip() {
    let scalar = Scalar::Decimal(-12345678901234567890123456789012345678, 38, 6);
    let wire = WireScalar::try_from(&scalar).unwrap();
    let decoded: WireScalar = serde_json::from_str(&serde_json::to_string(&wire).unwrap()).unwrap();
    assert_eq!(Scalar::try_from(decoded).unwrap(), scalar);
}
