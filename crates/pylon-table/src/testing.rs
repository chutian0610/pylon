//! 测试 fixture：生成确定性的本地 Parquet 目录，供全仓各 crate 的测试复用。
//!
//! 表 schema 固定为 `a: Int64 (非空), b: Utf8 (可空), c: Float64 (非空)`；
//! 第 `g` 行（全局行号）的值由 [`fixture_row`] 给定，测试据此得到无需手写的期望结果。

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use iceberg::Catalog;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFileFormat, Literal, NestedField, PartitionKey, PartitionSpec, PrimitiveType,
    Schema as IcebergSchema, Struct, Transform, Type,
};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::IcebergWriter;
use iceberg::writer::IcebergWriterBuilder;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixtureSpec {
    pub files: usize,
    pub rows_per_file: usize,
}

impl FixtureSpec {
    pub fn total_rows(&self) -> usize {
        self.files * self.rows_per_file
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FixtureRow {
    pub a: i64,
    pub b: Option<String>,
    pub c: f64,
}

pub fn fixture_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Utf8, true),
        Field::new("c", DataType::Float64, false),
    ]))
}

/// 全局第 `g` 行的内容：`a` 覆盖负数，`b` 每 7 行一个 NULL，`c` 为精确可表示的小数。
pub fn fixture_row(g: usize) -> FixtureRow {
    FixtureRow {
        a: g as i64 * 3 - 7,
        b: if g % 7 == 6 {
            None
        } else {
            Some(format!("s{g}"))
        },
        c: g as f64 / 4.0,
    }
}

pub fn expected_rows(spec: FixtureSpec) -> Vec<FixtureRow> {
    (0..spec.total_rows()).map(fixture_row).collect()
}

/// 在 `<root>/<table>/part-<i>.parquet` 写入 fixture（每 1024 行一个 row group），返回表 schema。
pub fn write_fixture_table(
    root: &Path,
    table: &str,
    spec: FixtureSpec,
) -> Result<SchemaRef, Box<dyn std::error::Error>> {
    let dir = root.join(table);
    std::fs::create_dir_all(&dir)?;
    let schema = fixture_schema();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1024))
        .build();

    for f in 0..spec.files {
        let rows: Vec<FixtureRow> = (f * spec.rows_per_file..(f + 1) * spec.rows_per_file)
            .map(fixture_row)
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.a).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.b.as_deref()).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    rows.iter().map(|r| r.c).collect::<Vec<_>>(),
                )),
            ],
        )?;
        let file = File::create(dir.join(format!("part-{f:02}.parquet")))?;
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props.clone()))?;
        writer.write(&batch)?;
        writer.close()?;
    }
    Ok(schema)
}

/// 建一张三分区 Iceberg 表，每分区一行，供 CLI 子进程 opt-in 验收。
pub async fn create_iceberg_partitioned_table(
    root: &Path,
    table: &str,
) -> Result<crate::IcebergFormat, Box<dyn std::error::Error>> {
    let format =
        crate::IcebergFormat::new_local_sqlite(root.join("catalog.db"), root.join("warehouse"))
            .await?;
    format
        .test_catalog()
        .create_namespace(format.test_namespace(), HashMap::new())
        .await?;

    let schema = IcebergSchema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "partition_value", Type::Primitive(PrimitiveType::Long))
                .into(),
        ])
        .build()?;
    let partition_spec = PartitionSpec::builder(schema.clone())
        .add_partition_field("partition_value", "partition_value", Transform::Identity)?
        .build()?;
    let created = format
        .test_catalog()
        .create_table(
            format.test_namespace(),
            iceberg::TableCreation::builder()
                .name(table.to_string())
                .schema(schema.clone())
                .partition_spec(partition_spec.clone().into_unbound())
                .build(),
        )
        .await?;

    let arrow_schema = SchemaRef::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
        Field::new("partition_value", DataType::Int64, false).with_metadata(HashMap::from([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )])),
    ]));
    let location = DefaultLocationGenerator::with_data_location(format!(
        "{}/data",
        created.metadata().location()
    ));
    let file_name = DefaultFileNameGenerator::new(table.to_string(), None, DataFileFormat::Parquet);
    let writer_builder =
        DataFileWriterBuilder::new(RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(
                parquet::file::properties::WriterProperties::builder().build(),
                Arc::new(schema),
            ),
            FileIO::new_with_fs(),
            location,
            file_name,
        ));

    let mut data_files = Vec::new();
    for partition_value in 0..3i64 {
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![partition_value * 10 + 1])),
                Arc::new(Int64Array::from(vec![partition_value])),
            ],
        )?;
        let partition_key = PartitionKey::new(
            partition_spec.clone(),
            created.current_schema_ref(),
            Struct::from_iter([Some(Literal::long(partition_value))]),
        );
        let mut writer = writer_builder.build(Some(partition_key)).await?;
        writer.write(batch).await?;
        data_files.extend(writer.close().await?);
    }

    let transaction = Transaction::new(&created);
    let transaction = transaction
        .fast_append()
        .add_data_files(data_files)
        .apply(transaction)?;
    transaction.commit(format.test_catalog()).await?;
    Ok(format)
}

/// 建一张含 Decimal 字段的 Iceberg 表，验证类型硬化在 Iceberg 路径生效。
pub async fn create_iceberg_decimal_table(
    root: &Path,
    table: &str,
) -> Result<crate::IcebergFormat, Box<dyn std::error::Error>> {
    let format =
        crate::IcebergFormat::new_local_sqlite(root.join("catalog.db"), root.join("warehouse"))
            .await?;
    format
        .test_catalog()
        .create_namespace(format.test_namespace(), HashMap::new())
        .await?;

    let schema = IcebergSchema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(
                2,
                "amount",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 12,
                    scale: 2,
                }),
            )
            .into(),
        ])
        .build()?;
    let created = format
        .test_catalog()
        .create_table(
            format.test_namespace(),
            iceberg::TableCreation::builder()
                .name(table.to_string())
                .schema(schema.clone())
                .build(),
        )
        .await?;

    let arrow_schema = SchemaRef::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
            "1".to_string(),
        )])),
        Field::new("amount", DataType::Decimal128(12, 2), false).with_metadata(HashMap::from([(
            parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )])),
    ]));
    let location = DefaultLocationGenerator::with_data_location(format!(
        "{}/data",
        created.metadata().location()
    ));
    let file_name = DefaultFileNameGenerator::new(table.to_string(), None, DataFileFormat::Parquet);
    let writer_builder =
        DataFileWriterBuilder::new(RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(
                parquet::file::properties::WriterProperties::builder().build(),
                Arc::new(schema),
            ),
            FileIO::new_with_fs(),
            location,
            file_name,
        ));

    let batch = RecordBatch::try_new(
        arrow_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(
                Decimal128Array::from(vec![100_i128, 250_i128, 5_i128])
                    .with_precision_and_scale(12, 2)?,
            ),
        ],
    )?;
    let mut writer = writer_builder.build(None).await?;
    writer.write(batch).await?;
    let data_files = writer.close().await?;

    let transaction = Transaction::new(&created);
    let transaction = transaction
        .fast_append()
        .add_data_files(data_files)
        .apply(transaction)?;
    transaction.commit(format.test_catalog()).await?;
    Ok(format)
}
