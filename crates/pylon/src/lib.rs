//! Pylon CLI 前门：SQL 文本进，Arrow 结果（或带位置的用户可见错误）出。
//!
//! 这是规格级接缝——M1 全部 e2e 验收都钉在这里的外部行为上（结果数据、错误消息与
//! 位置），不断言内部计划或结构（见 M1 spec「Testing Decisions」）。

pub mod output;

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use pylon_exec::ExecError;
use pylon_exec::PipelineDriver;
use pylon_plan::PlanError;
use pylon_table::{IcebergFormat, ParquetDirFormat, TableFormat};

pub struct QueryResult {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

impl QueryResult {
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PylonError {
    #[error(transparent)]
    Plan(#[from] PlanError),
    #[error(transparent)]
    Exec(#[from] ExecError),
    #[error("catalog error: {0}")]
    Catalog(String),
}

/// 查询入口的表格式配置；默认保持本地 Parquet 目录形态。
#[derive(Debug, Clone)]
pub enum CatalogConfig {
    ParquetDir,
    IcebergLocalSqlite {
        database: PathBuf,
        warehouse: PathBuf,
    },
    IcebergRest {
        uri: String,
        warehouse: String,
        s3_endpoint: String,
        s3_access_key_id: String,
        s3_secret_access_key: String,
        s3_region: String,
    },
}

impl CatalogConfig {
    #[allow(clippy::result_large_err)]
    pub fn from_env() -> Result<Self, PylonError> {
        let rest_fields = (
            std::env::var("PYLON_ICEBERG_REST_URI"),
            std::env::var("PYLON_ICEBERG_REST_WAREHOUSE"),
        );
        let s3_fields = (
            std::env::var("PYLON_ICEBERG_S3_ENDPOINT"),
            std::env::var("PYLON_ICEBERG_S3_ACCESS_KEY_ID"),
            std::env::var("PYLON_ICEBERG_S3_SECRET_ACCESS_KEY"),
        );
        match (rest_fields, s3_fields) {
            (
                (Ok(uri), Ok(warehouse)),
                (Ok(s3_endpoint), Ok(s3_access_key_id), Ok(s3_secret_access_key)),
            ) => {
                return Ok(Self::IcebergRest {
                    uri,
                    warehouse,
                    s3_endpoint,
                    s3_access_key_id,
                    s3_secret_access_key,
                    s3_region: std::env::var("PYLON_ICEBERG_S3_REGION")
                        .unwrap_or_else(|_| "us-east-1".to_string()),
                });
            }
            ((Ok(_), Ok(_)), _) => {
                return Err(PylonError::Catalog(
                    "PYLON_ICEBERG_S3_ENDPOINT, PYLON_ICEBERG_S3_ACCESS_KEY_ID, and PYLON_ICEBERG_S3_SECRET_ACCESS_KEY must be set with REST catalog".into(),
                ));
            }
            ((Ok(_), Err(_)) | (Err(_), Ok(_)), _) => {
                return Err(PylonError::Catalog(
                    "PYLON_ICEBERG_REST_URI and PYLON_ICEBERG_REST_WAREHOUSE must be set together"
                        .into(),
                ));
            }
            _ => {}
        }
        match (
            std::env::var("PYLON_ICEBERG_DB"),
            std::env::var("PYLON_ICEBERG_WAREHOUSE"),
        ) {
            (Ok(database), Ok(warehouse)) => Ok(Self::IcebergLocalSqlite {
                database: database.into(),
                warehouse: warehouse.into(),
            }),
            (Ok(_), Err(_)) | (Err(_), Ok(_)) => Err(PylonError::Catalog(
                "PYLON_ICEBERG_DB and PYLON_ICEBERG_WAREHOUSE must be set together".into(),
            )),
            (Err(_), Err(_)) => Ok(Self::ParquetDir),
        }
    }

    #[allow(clippy::result_large_err)]
    pub fn table_format(&self, data_dir: &Path) -> Result<Box<dyn TableFormat>, PylonError> {
        match self {
            Self::ParquetDir => Ok(Box::new(ParquetDirFormat::new(data_dir))),
            Self::IcebergLocalSqlite {
                database,
                warehouse,
            } => {
                let runtime = catalog_runtime()?;
                let format = runtime
                    .block_on(IcebergFormat::new_local_sqlite(database, warehouse))
                    .map_err(|error| PylonError::Catalog(error.to_string()))?;
                Ok(Box::new(format))
            }
            Self::IcebergRest {
                uri,
                warehouse,
                s3_endpoint,
                s3_access_key_id,
                s3_secret_access_key,
                s3_region,
            } => {
                let runtime = catalog_runtime()?;
                let format = runtime
                    .block_on(IcebergFormat::new_rest(
                        uri,
                        warehouse,
                        s3_endpoint,
                        s3_access_key_id,
                        s3_secret_access_key,
                        s3_region,
                    ))
                    .map_err(|error| PylonError::Catalog(error.to_string()))?;
                Ok(Box::new(format))
            }
        }
    }
}

#[allow(clippy::result_large_err)]
fn catalog_runtime() -> Result<&'static tokio::runtime::Runtime, PylonError> {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    Ok(RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(2)
            .build()
            .expect("create catalog runtime")
    }))
}

impl PylonError {
    /// 渲染为用户可见错误文本；带位置的错误附源码行与脱字符。
    pub fn render(&self, sql: &str) -> String {
        match self {
            PylonError::Plan(e) => e.render(sql),
            PylonError::Catalog(_) | PylonError::Exec(_) => format!("error: {self}"),
        }
    }
}

/// 执行一条查询。`data_dir` 下的每个子目录是一张 Parquet 目录表（M1/T1 fixture 形态）。
#[allow(clippy::result_large_err)]
pub fn run_query(sql: &str, data_dir: &Path) -> Result<QueryResult, PylonError> {
    run_query_with(sql, data_dir, &PipelineDriver::default())
}

#[allow(clippy::result_large_err)]
pub fn run_query_with(
    sql: &str,
    data_dir: &Path,
    driver: &PipelineDriver,
) -> Result<QueryResult, PylonError> {
    let format = CatalogConfig::from_env()?.table_format(data_dir)?;
    let pipeline = pylon_plan::plan(sql, format.as_ref())?;
    let batches = driver.run(&pipeline)?;
    Ok(QueryResult {
        schema: pipeline.output_schema,
        batches,
    })
}
