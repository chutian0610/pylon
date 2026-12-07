use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::thread;

use arrow::array::RecordBatch as ArrowRecordBatch;
use arrow::compute::cast;
use arrow::datatypes::SchemaRef;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::BoxFuture;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::{Predicate, Reference};
use iceberg::io::LocalFsStorageFactory;
use iceberg::spec::Datum;
#[cfg(test)]
use iceberg::spec::PartitionKey;
use iceberg::{Catalog, CatalogBuilder, ErrorKind, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_catalog_sql::{
    SQL_CATALOG_PROP_BIND_STYLE, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE, SqlBindStyle,
    SqlCatalogBuilder,
};
use tokio::runtime::{Handle, Runtime};

use crate::{
    CmpOp, MorselStream, ScanPlan, ScanPredicate, ScanSplit, TableError, TableFormat,
    normalize_projection,
};
use pylon_expr::Scalar;

fn iceberg_runtime() -> Result<&'static RwLock<Runtime>, TableError> {
    static RUNTIME: OnceLock<RwLock<Runtime>> = OnceLock::new();
    let runtime = RUNTIME.get_or_init(|| {
        RwLock::new(
            thread::spawn(|| Runtime::new().expect("create Iceberg runtime"))
                .join()
                .expect("initialize Iceberg runtime"),
        )
    });
    if Handle::try_current()
        .is_ok_and(|current| runtime.read().unwrap().handle().id() == current.id())
    {
        Err(TableError::Unsupported(
            "cannot synchronously load an Iceberg table from its blocking runtime".to_string(),
        ))
    } else {
        Ok(runtime)
    }
}

#[derive(Debug)]
pub struct IcebergFormat {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
}

impl IcebergFormat {
    pub async fn new_local_sqlite(
        database_path: impl AsRef<Path>,
        warehouse_root: impl Into<PathBuf>,
    ) -> Result<Self, TableError> {
        let database_path = database_path.as_ref();
        if let Some(parent) = database_path.parent() {
            std::fs::create_dir_all(parent).map_err(|source| TableError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let database_path = database_path.to_str().ok_or_else(|| {
            TableError::Unsupported("database path contains invalid Unicode".to_string())
        })?;
        let database_uri = format!("sqlite://{database_path}?mode=rwc");
        let catalog = SqlCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "pylon",
                HashMap::from([
                    (SQL_CATALOG_PROP_URI.to_string(), database_uri),
                    (
                        SQL_CATALOG_PROP_WAREHOUSE.to_string(),
                        warehouse_root.into().display().to_string(),
                    ),
                    (
                        SQL_CATALOG_PROP_BIND_STYLE.to_string(),
                        SqlBindStyle::QMark.to_string(),
                    ),
                ]),
            )
            .await
            .map_err(TableError::Iceberg)?;
        let catalog = Arc::new(catalog) as Arc<dyn Catalog>;
        Ok(Self {
            catalog,
            namespace: NamespaceIdent::new("pylon".to_string()),
        })
    }

    pub async fn new_rest(
        uri: impl Into<String>,
        warehouse: impl Into<String>,
        s3_endpoint: impl Into<String>,
        s3_access_key_id: impl Into<String>,
        s3_secret_access_key: impl Into<String>,
        s3_region: impl Into<String>,
    ) -> Result<Self, TableError> {
        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(
                iceberg_storage_opendal::OpenDalStorageFactory::S3 {
                    customized_credential_load: None,
                },
            ))
            .load(
                "pylon",
                HashMap::from([
                    (
                        iceberg_catalog_rest::REST_CATALOG_PROP_URI.to_string(),
                        uri.into(),
                    ),
                    (
                        iceberg_catalog_rest::REST_CATALOG_PROP_WAREHOUSE.to_string(),
                        warehouse.into(),
                    ),
                    ("s3.endpoint".to_string(), s3_endpoint.into()),
                    ("s3.access-key-id".to_string(), s3_access_key_id.into()),
                    (
                        "s3.secret-access-key".to_string(),
                        s3_secret_access_key.into(),
                    ),
                    ("s3.region".to_string(), s3_region.into()),
                    ("s3.path-style-access".to_string(), "true".to_string()),
                ]),
            )
            .await
            .map_err(TableError::Iceberg)?;
        let catalog = Arc::new(catalog) as Arc<dyn Catalog>;
        Ok(Self {
            catalog,
            namespace: NamespaceIdent::new("pylon".to_string()),
        })
    }

    fn identifier(&self, table: &str) -> TableIdent {
        TableIdent::new(self.namespace.clone(), table.to_string())
    }

    #[doc(hidden)]
    pub fn test_catalog(&self) -> &dyn Catalog {
        self.catalog.as_ref()
    }

    #[doc(hidden)]
    pub fn test_namespace(&self) -> &NamespaceIdent {
        &self.namespace
    }
}

impl TableFormat for IcebergFormat {
    fn name(&self) -> &'static str {
        "iceberg"
    }

    fn table_schema(&self, table: &str) -> Result<SchemaRef, TableError> {
        let identifier = self.identifier(table);
        let table = load_blocking(self.catalog.as_ref(), &identifier)?;
        Ok(Arc::new(schema_to_arrow_schema(
            table.current_schema_ref().as_ref(),
        )?))
    }

    fn scan(
        &self,
        table: &str,
        projection: Option<&[usize]>,
        filters: &[ScanPredicate],
    ) -> Result<ScanPlan, TableError> {
        let identifier = self.identifier(table);
        let table = load_blocking(self.catalog.as_ref(), &identifier)?;
        let table = Arc::new(table);
        let schema = table.current_schema_ref();
        let columns = normalize_projection(
            table.identifier().name(),
            projection,
            schema.as_struct().fields().len(),
        )?;
        let column_names: Vec<String> = columns
            .iter()
            .map(|&index| schema.as_struct().fields()[index].name.clone())
            .collect();
        let projection_names = column_names.clone();
        let mut predicates = Vec::with_capacity(filters.len());
        for filter in filters {
            predicates.push(to_iceberg_predicate(filter, &schema, table.identifier())?);
        }
        let split = Box::new(IcebergTableSplit {
            table,
            columns: column_names,
            projection: projection_names,
            predicates,
        }) as Box<dyn ScanSplit>;
        Ok(ScanPlan {
            projection: columns,
            splits: vec![split],
        })
    }

    fn list_tables(&self) -> Result<Vec<String>, TableError> {
        let tables = iceberg_runtime()?
            .read()
            .unwrap()
            .block_on(async { self.catalog.list_tables(&self.namespace).await })?;
        let mut tables = tables
            .into_iter()
            .map(|table| table.name().to_string())
            .collect::<Vec<_>>();
        tables.sort();
        Ok(tables)
    }
}

fn load_blocking(
    catalog: &dyn Catalog,
    identifier: &TableIdent,
) -> Result<iceberg::table::Table, TableError> {
    iceberg_runtime()?.read().unwrap().block_on(async {
        match catalog.load_table(identifier).await {
            Ok(table) => Ok(table),
            Err(err) if err.kind() == ErrorKind::TableNotFound => {
                Err(TableError::TableNotFound(identifier.name().to_string()))
            }
            Err(err) => Err(TableError::Iceberg(err)),
        }
    })
}

fn to_iceberg_predicate(
    filter: &ScanPredicate,
    schema: &iceberg::spec::SchemaRef,
    identifier: &TableIdent,
) -> Result<Predicate, TableError> {
    let fields = schema.as_struct().fields();
    let Some(field) = fields.get(filter.column) else {
        return Err(TableError::ColumnOutOfRange {
            table: identifier.name().to_string(),
            index: filter.column,
            width: fields.len(),
        });
    };
    let iceberg::spec::Type::Primitive(primitive) = field.field_type.as_ref() else {
        return Err(TableError::Unsupported(format!(
            "predicate pushdown is not supported for nested type {}",
            field.field_type
        )));
    };
    let datum: Option<Datum> = match (&filter.value, primitive) {
        (Scalar::Int64(value), iceberg::spec::PrimitiveType::Long) => Some(Datum::long(*value)),
        (Scalar::Float64(value), iceberg::spec::PrimitiveType::Double) => {
            Some(Datum::double(*value))
        }
        (
            Scalar::Decimal(..),
            iceberg::spec::PrimitiveType::Decimal {
                precision: _,
                scale: _field_scale,
            },
        ) => None,
        (Scalar::Utf8(value), iceberg::spec::PrimitiveType::String) => {
            Some(Datum::string(value.clone()))
        }
        (Scalar::Boolean(value), iceberg::spec::PrimitiveType::Boolean) => {
            Some(Datum::bool(*value))
        }
        (Scalar::Date32(value), iceberg::spec::PrimitiveType::Date) => Some(Datum::date(*value)),
        _ => {
            return Err(TableError::Unsupported(format!(
                "cannot push predicate on column {} with value type {}",
                field.name,
                filter.value.data_type()
            )));
        }
    };
    let Some(datum) = datum else {
        return Ok(Predicate::AlwaysTrue);
    };
    let reference = Reference::new(field.name.as_str());
    let filter = match filter.op {
        CmpOp::Eq => reference.equal_to(datum),
        CmpOp::NotEq => reference.not_equal_to(datum),
        CmpOp::Lt => reference.less_than(datum),
        CmpOp::LtEq => reference.less_than_or_equal_to(datum),
        CmpOp::Gt => reference.greater_than(datum),
        CmpOp::GtEq => reference.greater_than_or_equal_to(datum),
    };
    Ok(filter)
}

#[derive(Debug, Clone)]
struct IcebergTableSplit {
    table: Arc<iceberg::table::Table>,
    columns: Vec<String>,
    projection: Vec<String>,
    predicates: Vec<Predicate>,
}

impl ScanSplit for IcebergTableSplit {
    fn describe(&self) -> String {
        self.table.identifier().to_string()
    }

    fn open(&self, morsel_rows: usize) -> BoxFuture<'static, Result<MorselStream, TableError>> {
        let columns = self.columns.clone();
        let projection = self.projection.clone();
        let projection_indices = self
            .table
            .current_schema_ref()
            .as_struct()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| projection.contains(&field.name))
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let predicates = self.predicates.clone();
        let table = self.table.clone();
        let projection_indices = Arc::new(projection_indices);
        Box::pin(async move {
            let _ = &projection;
            if table.metadata().partition_specs_iter().count() > 1 {
                return Err(TableError::Unsupported(
                    "cannot read tables with multiple partition specs".to_string(),
                ));
            }
            let mut scan = table.scan().select(columns);
            for predicate in predicates {
                scan = scan.with_filter(predicate);
            }
            let scan = scan
                .with_batch_size(Some(morsel_rows.max(1)))
                .with_row_selection_enabled(true)
                .build()?;
            let partition_spec = table.metadata().default_partition_spec().clone();
            let tasks = scan.plan_files().await?.map(move |task_result| {
                task_result.map(|mut task| {
                    task.partition_spec = Some(partition_spec.clone());
                    task
                })
            });
            let tasks = Box::pin(tasks);
            let scan_result = table
                .reader_builder()
                .with_batch_size(morsel_rows.max(1))
                .with_data_file_concurrency_limit(1)
                .with_row_selection_enabled(true)
                .build()
                .read(tasks)?;
            let expected_arrow_schema =
                schema_to_arrow_schema(table.current_schema_ref().as_ref())?;
            let expected_arrow_schema = Arc::new(
                expected_arrow_schema
                    .project(projection_indices.as_slice())
                    .map_err(|source| {
                        TableError::Unsupported(format!(
                            "cannot project Iceberg table schema: {source}"
                        ))
                    })?,
            );
            let stream = scan_result
                .stream()
                .map(move |result| {
                    result.and_then(|batch| {
                        let columns = (0..batch.num_columns())
                            .map(|index| {
                                let column = batch.column(index);
                                let expected_type = expected_arrow_schema.field(index).data_type();
                                if column.data_type() == expected_type {
                                    Ok(column.clone())
                                } else {
                                    cast(column, expected_type).map_err(|source| {
                                        TableError::Unsupported(format!(
                                            "cannot normalize Iceberg column: {source}"
                                        ))
                                    })
                                }
                            })
                            .collect::<Result<Vec<_>, TableError>>()
                            .map_err(|error| match error {
                                TableError::Iceberg(error) => error,
                                error => iceberg::Error::new(
                                    iceberg::ErrorKind::Unexpected,
                                    format!("failed to normalize Iceberg batch: {error}"),
                                ),
                            })?;
                        ArrowRecordBatch::try_new(expected_arrow_schema.clone(), columns).map_err(
                            |source| {
                                iceberg::Error::new(
                                    iceberg::ErrorKind::Unexpected,
                                    format!("invalid Iceberg batch: {source}"),
                                )
                            },
                        )
                    })
                })
                .map_err(TableError::Iceberg);
            Ok(Box::pin(stream) as MorselStream)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, RecordBatch as ArrowRecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use futures_util::StreamExt;
    use iceberg::io::FileIO;
    use iceberg::spec::{
        DataFileFormat, Literal, NestedField, PartitionSpec, PrimitiveType,
        Schema as IcebergSchema, Struct, Transform, Type,
    };
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
    use iceberg::writer::file_writer::ParquetWriterBuilder;
    use iceberg::writer::file_writer::location_generator::{
        DefaultFileNameGenerator, DefaultLocationGenerator,
    };
    use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
    use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};

    #[tokio::test]
    async fn initializes_local_sql_catalog() {
        let root = tempfile::tempdir().unwrap();
        let database = root.path().join("catalog.db");
        let warehouse = root.path().join("warehouse");
        let format = IcebergFormat::new_local_sqlite(database, warehouse)
            .await
            .unwrap();
        assert_eq!(format.name(), "iceberg");
    }

    const TEST_ROWS: usize = 7;

    async fn create_test_format(table: &str) -> (IcebergFormat, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        let format = IcebergFormat::new_local_sqlite(
            root.path().join("catalog.db"),
            root.path().join("warehouse"),
        )
        .await
        .unwrap();
        format
            .catalog
            .create_namespace(&format.namespace, HashMap::new())
            .await
            .unwrap();

        let schema = IcebergSchema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let created = format
            .catalog
            .create_table(
                &format.namespace,
                iceberg::TableCreation::builder()
                    .name(table.to_string())
                    .schema(schema.clone())
                    .build(),
            )
            .await
            .unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
            ArrowField::new("name", DataType::Utf8, false).with_metadata(HashMap::from([(
                parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                "2".to_string(),
            )])),
        ]));
        let batch = ArrowRecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int64Array::from((0..TEST_ROWS as i64).collect::<Vec<_>>())),
                Arc::new(StringArray::from(
                    (0..TEST_ROWS)
                        .map(|index| format!("row-{index}"))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();

        let location = DefaultLocationGenerator::with_data_location(format!(
            "{}/data",
            created.metadata().location()
        ));
        let file_name =
            DefaultFileNameGenerator::new(table.to_string(), None, DataFileFormat::Parquet);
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
        let mut writer = writer_builder.build(None).await.unwrap();
        writer.write(batch).await.unwrap();
        let data_files = writer.close().await.unwrap();

        let transaction = Transaction::new(&created);
        transaction
            .fast_append()
            .add_data_files(data_files)
            .apply(transaction)
            .unwrap()
            .commit(format.catalog.as_ref())
            .await
            .unwrap();

        (format, root)
    }

    fn create_test_format_blocking(
        table: &str,
    ) -> (IcebergFormat, tempfile::TempDir, tokio::runtime::Runtime) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (format, root) = runtime.block_on(create_test_format(table));
        (format, root, runtime)
    }

    fn create_partitioned_test_format_blocking(
        table: &str,
    ) -> (IcebergFormat, tempfile::TempDir, tokio::runtime::Runtime) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (format, root) = runtime.block_on(create_partitioned_test_format(table));
        (format, root, runtime)
    }

    async fn collect(plan: ScanPlan, morsel_rows: usize) -> Vec<ArrowRecordBatch> {
        let mut batches = Vec::new();
        for split in plan.splits {
            let mut stream = split.open(morsel_rows).await.unwrap();
            while let Some(batch) = stream.next().await {
                batches.push(batch.unwrap());
            }
        }
        batches
    }

    #[test]
    fn scans_schema_projection_and_morsel_limit() {
        let (format, _root, runtime) = create_test_format_blocking("reads");
        let schema = format.table_schema("reads").unwrap();
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|field| field.name().to_owned())
                .collect::<Vec<_>>(),
            ["id", "name"]
        );
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);

        let plan = format.scan("reads", Some(&[1, 0]), &[]).unwrap();
        assert_eq!(plan.projection, [0, 1]);
        let batches = runtime.block_on(collect(plan, 3));
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            TEST_ROWS
        );
        assert!(batches.iter().all(|batch| batch.num_rows() <= 3));
    }

    #[test]
    fn scans_with_pushed_predicate() {
        let (format, _root, runtime) = create_test_format_blocking("filtered");
        let plan = format
            .scan(
                "filtered",
                None,
                &[ScanPredicate {
                    column: 0,
                    op: CmpOp::Gt,
                    value: Scalar::Int64(3),
                }],
            )
            .unwrap();
        let rows = runtime
            .block_on(collect(plan, 2))
            .into_iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..ids.len())
                    .map(|index| ids.value(index))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(rows, [4, 5, 6]);
    }

    async fn create_partitioned_test_format(table: &str) -> (IcebergFormat, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        let format = IcebergFormat::new_local_sqlite(
            root.path().join("catalog.db"),
            root.path().join("warehouse"),
        )
        .await
        .unwrap();
        format
            .catalog
            .create_namespace(&format.namespace, HashMap::new())
            .await
            .unwrap();

        let schema = IcebergSchema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "partition_value", Type::Primitive(PrimitiveType::Long))
                    .into(),
            ])
            .build()
            .unwrap();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .add_partition_field("partition_value", "partition_value", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let created = format
            .catalog
            .create_table(
                &format.namespace,
                iceberg::TableCreation::builder()
                    .name(table.to_string())
                    .schema(schema.clone())
                    .partition_spec(partition_spec.clone().into_unbound())
                    .build(),
            )
            .await
            .unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
            ArrowField::new("partition_value", DataType::Int64, false).with_metadata(
                HashMap::from([(
                    parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
                    "2".to_string(),
                )]),
            ),
        ]));

        let location = DefaultLocationGenerator::with_data_location(format!(
            "{}/data",
            created.metadata().location()
        ));
        let file_name =
            DefaultFileNameGenerator::new(table.to_string(), None, DataFileFormat::Parquet);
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
            let batch = ArrowRecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![partition_value * 10 + 1])),
                    Arc::new(Int64Array::from(vec![partition_value])),
                ],
            )
            .unwrap();
            let partition_key = PartitionKey::new(
                partition_spec.clone(),
                created.current_schema_ref(),
                Struct::from_iter([Some(Literal::long(partition_value))]),
            );
            let mut writer = writer_builder.build(Some(partition_key)).await.unwrap();
            writer.write(batch).await.unwrap();
            data_files.extend(writer.close().await.unwrap());
        }

        let transaction = Transaction::new(&created);
        transaction
            .fast_append()
            .add_data_files(data_files)
            .apply(transaction)
            .unwrap()
            .commit(format.catalog.as_ref())
            .await
            .unwrap();

        (format, root)
    }

    #[test]
    /// Identity 分区列由 manifest 元数据还原；分区谓词会裁剪到对应文件。
    fn scans_identity_partition_values_and_prunes_files() {
        let (format, _root, runtime) = create_partitioned_test_format_blocking("partitioned");
        let schema = format.table_schema("partitioned").unwrap();
        assert_eq!(schema.fields().len(), 2);

        let unfiltered_plan = format.scan("partitioned", None, &[]).unwrap();
        let batches = runtime.block_on(collect(unfiltered_plan, 10));
        let rows: Vec<(i64, i64)> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let partition_values = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|index| (ids.value(index), partition_values.value(index)))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(rows, [(1, 0), (11, 1), (21, 2)]);

        let filtered_plan = format
            .scan(
                "partitioned",
                None,
                &[ScanPredicate {
                    column: 1,
                    op: CmpOp::Eq,
                    value: Scalar::Int64(2),
                }],
            )
            .unwrap();
        let batches = runtime.block_on(collect(filtered_plan, 10));
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let partition_values = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 21);
        assert_eq!(partition_values.value(0), 2);
    }
}
