use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use arrow::array::RecordBatch;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightClient, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures_util::{Stream, StreamExt};
use pylon_exec::PipelineDriver;
use pylon_expr::{Expr, Scalar, scalar_at};
use pylon_plan::{Operator, Pipeline};
use pylon_table::{ParquetDirFormat, ScanPlan, TableFormat};
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

pub const WORKER_HEALTH_ACTION: &str = "pylon-health";

type FlightStream<T> = Pin<Box<dyn Stream<Item = std::result::Result<T, Status>> + Send>>;
type ServiceResult<T> = std::result::Result<Response<T>, Status>;

#[cfg(test)]
mod memory_tests;

#[derive(Debug, thiserror::Error)]
pub enum FragmentError {
    #[error("failed to encode query fragment: {0}")]
    Encode(String),
    #[error("failed to decode query fragment: {0}")]
    Decode(String),
    #[error("failed to execute query fragment: {0}")]
    Execute(String),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QueryFragment {
    pub table: String,
    pub files: Vec<String>,
    pub projection: Vec<usize>,
    pub ops: Vec<WireOperator>,
    pub aggregate: Option<WireAggregateSpec>,
    pub post_aggregate_projection: Option<(Vec<pylon_expr::serde::WireExpr>, Vec<u8>)>,
    pub output_schema: Vec<u8>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum WireOperator {
    Filter {
        predicate: pylon_expr::serde::WireExpr,
    },
    Project {
        exprs: Vec<pylon_expr::serde::WireExpr>,
        schema: Vec<u8>,
    },
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WireAggregateSpec {
    pub keys: Vec<pylon_expr::serde::WireExpr>,
    pub aggs: Vec<WireAggExpr>,
    pub partial_aggregate: pylon_plan::PartialAggregateEnvelope,
    pub schema: Vec<u8>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WireAggExpr {
    pub func: WireAggFunc,
    pub arg: Option<pylon_expr::serde::WireExpr>,
    #[serde(default)]
    pub distinct: bool,
    pub name: String,
    pub data_type: pylon_expr::serde::WireDataType,
    pub partial_role: Option<pylon_plan::PartialAggregateRole>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WireAggFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

impl TryFrom<pylon_sql::AggFunc> for WireAggFunc {
    type Error = FragmentError;

    fn try_from(value: pylon_sql::AggFunc) -> Result<Self, Self::Error> {
        Ok(match value {
            pylon_sql::AggFunc::Count => Self::Count,
            pylon_sql::AggFunc::Sum => Self::Sum,
            pylon_sql::AggFunc::Min => Self::Min,
            pylon_sql::AggFunc::Max => Self::Max,
            pylon_sql::AggFunc::Avg => Self::Avg,
        })
    }
}

impl TryFrom<WireAggFunc> for pylon_sql::AggFunc {
    type Error = FragmentError;

    fn try_from(value: WireAggFunc) -> Result<Self, Self::Error> {
        Ok(match value {
            WireAggFunc::Count => Self::Count,
            WireAggFunc::Sum => Self::Sum,
            WireAggFunc::Min => Self::Min,
            WireAggFunc::Max => Self::Max,
            WireAggFunc::Avg => Self::Avg,
        })
    }
}

pub fn encode_fragment(
    pipeline: &Pipeline,
    files: &[String],
) -> std::result::Result<Vec<u8>, FragmentError> {
    if !files.is_empty() {
        return Err(FragmentError::Encode(
            "scan files must be derived from the pipeline".to_string(),
        ));
    }
    let files = pipeline
        .scan
        .splits
        .iter()
        .map(|split| split.describe())
        .collect::<Vec<_>>();
    if !pipeline.join_stages.is_empty() {
        return Err(FragmentError::Encode(
            "distributed fragments do not yet support joins".to_string(),
        ));
    }
    if !pipeline.subqueries.is_empty() {
        return Err(FragmentError::Encode(
            "remote fragments do not support unmaterialized subqueries".to_string(),
        ));
    }
    if pipeline.sort.is_some() {
        return Err(FragmentError::Encode(
            "remote fragments support scan, filter, project, and aggregate only".to_string(),
        ));
    }
    let ops = pipeline
        .ops
        .iter()
        .map(wire_operator)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let aggregate = pipeline
        .aggregate
        .as_ref()
        .map(wire_aggregate_spec)
        .transpose()?;
    let post_aggregate_projection = pipeline
        .post_aggregate_projection
        .as_ref()
        .map(|(exprs, schema)| -> std::result::Result<_, FragmentError> {
            Ok((
                exprs
                    .iter()
                    .map(pylon_expr::serde::WireExpr::try_from)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|error| FragmentError::Encode(error.to_string()))?,
                encode_schema(schema)?,
            ))
        })
        .transpose()?;
    serde_json::to_vec(&QueryFragment {
        table: pipeline.table.clone(),
        files: files.to_vec(),
        projection: pipeline.scan.projection.clone(),
        ops,
        aggregate,
        post_aggregate_projection,
        output_schema: encode_schema(&pipeline.output_schema)?,
    })
    .map_err(|error| FragmentError::Encode(error.to_string()))
}

pub fn decode_fragment(bytes: &[u8]) -> std::result::Result<QueryFragment, FragmentError> {
    serde_json::from_slice(bytes).map_err(|error| FragmentError::Decode(error.to_string()))
}

pub fn execute_fragment(
    fragment: &QueryFragment,
    data_dir: &Path,
) -> std::result::Result<pylon_plan::QueryResult, FragmentError> {
    let format = ParquetDirFormat::new(data_dir);
    let pipeline = rebuild_pipeline(fragment, &format)?;
    let batches = PipelineDriver::default()
        .run(&pipeline)
        .map_err(|error| FragmentError::Execute(error.to_string()))?;
    Ok(pylon_plan::QueryResult {
        schema: pipeline.output_schema,
        batches,
    })
}

fn rebuild_pipeline(
    fragment: &QueryFragment,
    format: &ParquetDirFormat,
) -> std::result::Result<Pipeline, FragmentError> {
    let table_schema = format
        .table_schema(&fragment.table)
        .map_err(|error| FragmentError::Execute(error.to_string()))?;
    let mut scan = format
        .scan(&fragment.table, Some(&fragment.projection), &[])
        .map_err(|error| FragmentError::Execute(error.to_string()))?;
    if scan.projection != fragment.projection {
        return Err(FragmentError::Decode(
            "worker scan projection differs from fragment projection".to_string(),
        ));
    }
    let files = fragment.files.clone();
    let filtered_splits = scan
        .splits
        .into_iter()
        .filter(|split| files.contains(&split.describe()))
        .collect::<Vec<_>>();
    if filtered_splits.len() != files.len() {
        return Err(FragmentError::Decode(
            "worker scan could not find all fragment files".to_string(),
        ));
    }
    scan.splits = filtered_splits;
    let scan_schema = std::sync::Arc::new(
        table_schema
            .project(&scan.projection)
            .map_err(|error| FragmentError::Decode(error.to_string()))?,
    );
    let ops = fragment
        .ops
        .iter()
        .map(local_operator)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let aggregate = fragment
        .aggregate
        .as_ref()
        .map(local_aggregate_spec)
        .transpose()?;
    let post_aggregate_projection = fragment
        .post_aggregate_projection
        .as_ref()
        .map(|(exprs, schema)| -> std::result::Result<_, FragmentError> {
            Ok((
                exprs
                    .iter()
                    .map(|expr| Expr::try_from(expr.clone()))
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|error| FragmentError::Decode(error.to_string()))?,
                std::sync::Arc::new(decode_schema(schema)?),
            ))
        })
        .transpose()?;
    Ok(Pipeline {
        table: fragment.table.clone(),
        scan,
        scan_schema,
        ops,
        output_schema: std::sync::Arc::new(decode_schema(&fragment.output_schema)?),
        limit: None,
        aggregate,
        pre_aggregate: None,
        pre_aggregate_filter: None,
        pre_aggregate_projection: None,
        post_aggregate_projection,
        sort: None,
        join_stages: Vec::new(),
        post_aggregate_filter: None,
        source_pipeline: None,
        subqueries: Vec::new(),
    })
}

fn wire_operator(operator: &Operator) -> std::result::Result<WireOperator, FragmentError> {
    match operator {
        Operator::Filter { predicate } => Ok(WireOperator::Filter {
            predicate: pylon_expr::serde::WireExpr::try_from(predicate)
                .map_err(|error| FragmentError::Encode(error.to_string()))?,
        }),
        Operator::Project { exprs, schema } => Ok(WireOperator::Project {
            exprs: exprs
                .iter()
                .map(pylon_expr::serde::WireExpr::try_from)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|error| FragmentError::Encode(error.to_string()))?,
            schema: encode_schema(schema)?,
        }),
    }
}

fn wire_aggregate_spec(
    spec: &pylon_plan::AggregateSpec,
) -> std::result::Result<WireAggregateSpec, FragmentError> {
    Ok(WireAggregateSpec {
        keys: spec
            .keys
            .iter()
            .map(pylon_expr::serde::WireExpr::try_from)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| FragmentError::Encode(error.to_string()))?,
        partial_aggregate: pylon_plan::partial_aggregate_envelope(spec)
            .map_err(|error| FragmentError::Encode(error.to_string()))?,
        aggs: spec
            .aggs
            .iter()
            .map(|agg| -> std::result::Result<WireAggExpr, FragmentError> {
                Ok(WireAggExpr {
                    func: WireAggFunc::try_from(agg.func)?,
                    arg: agg
                        .arg
                        .as_ref()
                        .map(pylon_expr::serde::WireExpr::try_from)
                        .transpose()
                        .map_err(|error| FragmentError::Encode(error.to_string()))?,
                    distinct: agg.distinct,
                    name: agg.name.clone(),
                    data_type: pylon_expr::serde::WireDataType::try_from(&agg.data_type)
                        .map_err(|error| FragmentError::Encode(error.to_string()))?,
                    partial_role: agg.partial_role,
                })
            })
            .collect::<std::result::Result<Vec<_>, _>>()?,
        schema: encode_schema(&spec.schema)?,
    })
}

fn local_operator(operator: &WireOperator) -> std::result::Result<Operator, FragmentError> {
    match operator {
        WireOperator::Filter { predicate } => Ok(Operator::Filter {
            predicate: Expr::try_from(predicate.clone())
                .map_err(|error| FragmentError::Decode(error.to_string()))?,
        }),
        WireOperator::Project { exprs, schema } => Ok(Operator::Project {
            exprs: exprs
                .iter()
                .map(|expr| Expr::try_from(expr.clone()))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|error| FragmentError::Decode(error.to_string()))?,
            schema: std::sync::Arc::new(decode_schema(schema)?),
        }),
    }
}

fn local_aggregate_spec(
    spec: &WireAggregateSpec,
) -> std::result::Result<pylon_plan::AggregateSpec, FragmentError> {
    Ok(pylon_plan::AggregateSpec {
        keys: spec
            .keys
            .iter()
            .map(|key| Expr::try_from(key.clone()))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| FragmentError::Decode(error.to_string()))?,
        aggs: spec
            .aggs
            .iter()
            .map(
                |agg| -> std::result::Result<pylon_plan::AggExpr, FragmentError> {
                    Ok(pylon_plan::AggExpr {
                        func: pylon_sql::AggFunc::try_from(agg.func)
                            .map_err(|error| FragmentError::Decode(error.to_string()))?,
                        arg: agg
                            .arg
                            .clone()
                            .map(Expr::try_from)
                            .transpose()
                            .map_err(|error| FragmentError::Decode(error.to_string()))?,
                        distinct: agg.distinct,
                        name: agg.name.clone(),
                        data_type: wire_data_type(&agg.data_type)?,
                        partial_role: agg.partial_role,
                    })
                },
            )
            .collect::<std::result::Result<Vec<_>, _>>()?,
        schema: std::sync::Arc::new(decode_schema(&spec.schema)?),
    })
}

fn wire_data_type(
    value: &pylon_expr::serde::WireDataType,
) -> std::result::Result<arrow::datatypes::DataType, FragmentError> {
    <pylon_expr::serde::WireDataType as TryInto<arrow::datatypes::DataType>>::try_into(
        value.clone(),
    )
    .map_err(|error| FragmentError::Decode(error.to_string()))
}

fn encode_schema(schema: &arrow::datatypes::Schema) -> std::result::Result<Vec<u8>, FragmentError> {
    let mut buffer = Vec::new();
    let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buffer, schema)
        .map_err(|error| FragmentError::Encode(error.to_string()))?;
    writer
        .finish()
        .map_err(|error| FragmentError::Encode(error.to_string()))?;
    Ok(buffer)
}

fn decode_schema(bytes: &[u8]) -> std::result::Result<arrow::datatypes::Schema, FragmentError> {
    let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|error| FragmentError::Decode(error.to_string()))?;
    Ok(reader.schema().as_ref().clone())
}

fn once_stream<T: Send + 'static>(value: std::result::Result<T, Status>) -> FlightStream<T> {
    Box::pin(futures_util::stream::once(async move { value }))
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "request_type", rename_all = "snake_case")]
enum ExchangeRequest {
    Join(JoinExchangeRequest),
    Shuffle(ShuffleRequest),
}

fn parse_exchange_request(bytes: &[u8]) -> Result<ExchangeRequest, serde_json::Error> {
    serde_json::from_slice(bytes)
}

fn validate_exchange_batch(
    batch: &arrow::array::RecordBatch,
    schema: &arrow::datatypes::SchemaRef,
) -> Result<(), Status> {
    if batch.schema() == *schema {
        Ok(())
    } else {
        Err(Status::invalid_argument(
            "exchange batch schema differs from exchange request schema",
        ))
    }
}

fn batch_memory_size(batch: &arrow::array::RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| {
            column
                .to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| column.get_array_memory_size())
        })
        .sum()
}

fn bounded_batch_receiver(
    batches: Vec<arrow::array::RecordBatch>,
) -> async_channel::Receiver<arrow::array::RecordBatch> {
    let (sender, receiver) = async_channel::bounded(EXCHANGE_QUEUE_DEPTH);
    tokio::spawn(async move {
        for batch in batches {
            if sender.send(batch).await.is_err() {
                return;
            }
        }
    });
    receiver
}

#[derive(Debug, thiserror::Error)]
pub enum DistributedError {
    #[error("invalid worker topology '{topology}': expected host:port entries separated by commas")]
    InvalidTopology { topology: String },
    #[error("worker {endpoint} is unreachable: {source}")]
    WorkerUnreachable {
        endpoint: String,
        #[source]
        source: Status,
    },
    #[error("worker {endpoint} failed health check: {source}")]
    WorkerHealthFailed {
        endpoint: String,
        #[source]
        source: Status,
    },
    #[error("worker {endpoint} failed exchange: {source}")]
    ExchangeFailed {
        endpoint: String,
        #[source]
        source: Status,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum CoordinatorError {
    #[error("metadata statements are not supported by the distributed coordinator")]
    Metadata,
    #[error("ordering is not supported until M2/T4")]
    UnsupportedOperator,
    #[error("catalog error: {0}")]
    Catalog(String),
    #[error("join exchange exceeded memory limit of {limit} bytes")]
    MemoryLimit { limit: usize },
    #[error("{what} is not supported by the distributed coordinator")]
    UnsupportedCapability { what: String },
    #[error(transparent)]
    Plan(#[from] pylon_plan::PlanError),
    #[error(transparent)]
    Distributed(#[from] DistributedError),
    #[error(transparent)]
    Fragment(#[from] FragmentError),
}

pub const JOIN_EXCHANGE_MEMORY_LIMIT_BYTES: usize = 512 << 20;
const EXCHANGE_QUEUE_DEPTH: usize = 16;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum WireJoinKind {
    Inner,
    Left,
    Right,
}

impl TryFrom<pylon_sql::JoinKind> for WireJoinKind {
    type Error = FragmentError;

    fn try_from(value: pylon_sql::JoinKind) -> Result<Self, Self::Error> {
        Ok(match value {
            pylon_sql::JoinKind::Inner => Self::Inner,
            pylon_sql::JoinKind::Left => Self::Left,
            pylon_sql::JoinKind::Right => Self::Right,
        })
    }
}

impl TryFrom<WireJoinKind> for pylon_sql::JoinKind {
    type Error = FragmentError;

    fn try_from(value: WireJoinKind) -> Result<Self, Self::Error> {
        Ok(match value {
            WireJoinKind::Inner => Self::Inner,
            WireJoinKind::Left => Self::Left,
            WireJoinKind::Right => Self::Right,
        })
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WireJoinSpec {
    pub kind: WireJoinKind,
    pub probe_keys: Vec<pylon_expr::serde::WireExpr>,
    pub build_keys: Vec<pylon_expr::serde::WireExpr>,
    pub residual: Option<pylon_expr::serde::WireExpr>,
    pub schema: Vec<u8>,
}

fn wire_join_spec(spec: &pylon_plan::JoinSpec) -> Result<WireJoinSpec, FragmentError> {
    let wire_expr = |expr: &Expr| -> Result<_, FragmentError> {
        pylon_expr::serde::WireExpr::try_from(expr)
            .map_err(|error| FragmentError::Encode(error.to_string()))
    };
    Ok(WireJoinSpec {
        kind: WireJoinKind::try_from(spec.kind)?,
        probe_keys: spec
            .probe_keys
            .iter()
            .map(wire_expr)
            .collect::<Result<Vec<_>, _>>()?,
        build_keys: spec
            .build_keys
            .iter()
            .map(wire_expr)
            .collect::<Result<Vec<_>, _>>()?,
        residual: spec.residual.as_ref().map(wire_expr).transpose()?,
        schema: encode_schema(&spec.schema)?,
    })
}

fn local_join_spec(spec: &WireJoinSpec) -> Result<pylon_plan::JoinSpec, FragmentError> {
    let local_expr = |expr: &pylon_expr::serde::WireExpr| -> Result<_, FragmentError> {
        Expr::try_from(expr.clone()).map_err(|error| FragmentError::Decode(error.to_string()))
    };
    Ok(pylon_plan::JoinSpec {
        kind: pylon_sql::JoinKind::try_from(spec.kind.clone())?,
        probe_keys: spec
            .probe_keys
            .iter()
            .map(local_expr)
            .collect::<Result<Vec<_>, _>>()?,
        build_keys: spec
            .build_keys
            .iter()
            .map(local_expr)
            .collect::<Result<Vec<_>, _>>()?,
        residual: spec.residual.as_ref().map(local_expr).transpose()?,
        schema: std::sync::Arc::new(decode_schema(&spec.schema)?),
    })
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct JoinExchangeRequest {
    pub join_spec: WireJoinSpec,
    pub probe_schema: Vec<u8>,
    pub build_schema: Vec<u8>,
    pub post_join_projection: Vec<WireOperator>,
    pub output_schema: Vec<u8>,
    pub probe_row_count: usize,
    pub memory_limit_bytes: usize,
}

impl CoordinatorError {
    pub fn render(&self, sql: &str) -> String {
        match self {
            Self::Plan(error) => error.render(sql),
            other => format!("error: {other}"),
        }
    }
}

pub fn parse_worker_endpoints(value: &str) -> std::result::Result<Vec<String>, DistributedError> {
    let endpoints = value
        .split(',')
        .map(str::trim)
        .filter(|endpoint| !endpoint.is_empty())
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    if endpoints.is_empty() {
        return Err(DistributedError::InvalidTopology {
            topology: value.to_string(),
        });
    }
    Ok(endpoints)
}

fn unreachable(endpoint: &str, source: impl Into<Status>) -> DistributedError {
    DistributedError::WorkerUnreachable {
        endpoint: endpoint.to_string(),
        source: source.into(),
    }
}

fn exchange_failed(endpoint: &str, source: impl Into<Status>) -> DistributedError {
    DistributedError::ExchangeFailed {
        endpoint: endpoint.to_string(),
        source: source.into(),
    }
}

fn default_data_dir() -> PathBuf {
    PathBuf::from(".")
}

#[derive(Debug)]
pub struct WorkerService {
    data_dir: PathBuf,
}

impl Default for WorkerService {
    fn default() -> Self {
        Self {
            data_dir: default_data_dir(),
        }
    }
}

#[tonic::async_trait]
impl FlightService for WorkerService {
    type HandshakeStream = FlightStream<HandshakeResponse>;
    type ListFlightsStream = FlightStream<FlightInfo>;
    type DoGetStream = FlightStream<FlightData>;
    type DoPutStream = FlightStream<PutResult>;
    type DoExchangeStream = FlightStream<FlightData>;
    type DoActionStream = FlightStream<arrow_flight::Result>;
    type ListActionsStream = FlightStream<ActionType>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> ServiceResult<Self::HandshakeStream> {
        Err(Status::unimplemented("handshake is not part of M2/T1"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> ServiceResult<Self::ListFlightsStream> {
        Err(Status::unimplemented("list_flights is not part of M2/T1"))
    }

    async fn get_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> ServiceResult<FlightInfo> {
        Err(Status::unimplemented(
            "get_flight_info is not part of M2/T1",
        ))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> ServiceResult<PollInfo> {
        Err(Status::unimplemented(
            "poll_flight_info is not part of M2/T1",
        ))
    }

    async fn get_schema(&self, _request: Request<FlightDescriptor>) -> ServiceResult<SchemaResult> {
        Err(Status::unimplemented("get_schema is not part of M2/T1"))
    }

    async fn do_get(&self, _request: Request<Ticket>) -> ServiceResult<Self::DoGetStream> {
        let fragment = decode_fragment(&_request.get_ref().ticket)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let data_dir = self.data_dir.clone();
        let result = tokio::task::spawn_blocking(move || execute_fragment(&fragment, &data_dir))
            .await
            .map_err(|source| Status::internal(source.to_string()))?
            .map_err(|error| Status::internal(error.to_string()))?;
        let stream = futures_util::stream::iter(
            result
                .batches
                .into_iter()
                .map(std::result::Result::Ok::<_, arrow_flight::error::FlightError>),
        );
        let encoded = arrow_flight::encode::FlightDataEncoderBuilder::new()
            .with_schema(result.schema)
            .build(stream);
        let encoded = encoded.map(|item| item.map_err(tonic::Status::from));
        Ok(Response::new(Box::pin(encoded) as Self::DoGetStream))
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> ServiceResult<Self::DoPutStream> {
        Err(Status::unimplemented("do_put is not part of M2/T1"))
    }

    async fn do_exchange(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> ServiceResult<Self::DoExchangeStream> {
        let mut stream = request.into_inner();
        let first = stream
            .next()
            .await
            .transpose()
            .map_err(|source| Status::invalid_argument(source.to_string()))?
            .ok_or_else(|| Status::invalid_argument("shuffle request missing header"))?;
        let descriptor = first
            .flight_descriptor
            .ok_or_else(|| Status::invalid_argument("shuffle header missing descriptor"))?;
        let request = parse_exchange_request(&descriptor.cmd)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let mut probe_batches = Vec::new();
        let mut build_batches = Vec::new();
        let mut shuffle_batches = Vec::new();
        let mut probe_rows_remaining = match &request {
            ExchangeRequest::Join(request) => request.probe_row_count,
            ExchangeRequest::Shuffle(_) => 0,
        };
        let (batch_sender, batch_receiver) = async_channel::bounded(EXCHANGE_QUEUE_DEPTH);
        let stream = stream.map(|item| {
            item.map_err(|source| arrow_flight::error::FlightError::DecodeError(source.to_string()))
        });
        let mut decoder = arrow_flight::decode::FlightDataDecoder::new(stream);
        let exchange_reader = {
            let request = request.clone();
            let mut received_memory = 0usize;
            async move {
                while let Some(item) = decoder.next().await {
                    let item =
                        item.map_err(|source| Status::invalid_argument(source.to_string()))?;
                    if let arrow_flight::decode::DecodedPayload::RecordBatch(batch) = item.payload {
                        let memory = batch_memory_size(&batch);
                        let limit = match &request {
                            ExchangeRequest::Join(request) => request.memory_limit_bytes,
                            ExchangeRequest::Shuffle(_) => JOIN_EXCHANGE_MEMORY_LIMIT_BYTES,
                        };
                        received_memory += memory;
                        if received_memory > limit {
                            batch_sender.close();
                            return Err(Status::resource_exhausted(format!(
                                "exchange input uses {received_memory} bytes, exceeding limit of {limit} bytes"
                            )));
                        }
                        if batch_sender.send(batch).await.is_err() {
                            return Ok(());
                        }
                    }
                }
                batch_sender.close();
                Ok(())
            }
        };
        let exchange_reader = tokio::task::spawn(exchange_reader);
        while let Ok(batch) = batch_receiver.recv().await {
            let probe_side = probe_rows_remaining > 0;
            probe_rows_remaining = probe_rows_remaining.saturating_sub(batch.num_rows());
            match (&request, probe_side) {
                (ExchangeRequest::Join(request), true) => {
                    let schema = std::sync::Arc::new(
                        decode_schema(&request.probe_schema)
                            .map_err(|error| Status::invalid_argument(error.to_string()))?,
                    );
                    validate_exchange_batch(&batch, &schema)?;
                    probe_batches.push(batch);
                }
                (ExchangeRequest::Join(request), false) => {
                    let schema = std::sync::Arc::new(
                        decode_schema(&request.build_schema)
                            .map_err(|error| Status::invalid_argument(error.to_string()))?,
                    );
                    validate_exchange_batch(&batch, &schema)?;
                    build_batches.push(batch);
                }
                (ExchangeRequest::Shuffle(_), _) => shuffle_batches.push(batch),
            }
        }
        exchange_reader
            .await
            .map_err(|source| Status::internal(source.to_string()))??;
        let result = match request {
            ExchangeRequest::Shuffle(request) => {
                let post_projection = request.post_aggregate_projection;
                let final_aggregate = request.final_aggregate;
                tokio::task::spawn_blocking(move || {
                    merge_shuffle_batches(&final_aggregate, &post_projection, shuffle_batches)
                })
                .await
                .map_err(|source| Status::internal(source.to_string()))?
                .map_err(|error| Status::internal(error.to_string()))?
            }
            ExchangeRequest::Join(request) => {
                if probe_rows_remaining > 0 {
                    return Err(Status::invalid_argument(
                        "join exchange did not receive the probe/build boundary",
                    ));
                }
                let driver = PipelineDriver::default();
                let join_spec = local_join_spec(&request.join_spec)
                    .map_err(|error| Status::internal(error.to_string()))?;
                let ops = request
                    .post_join_projection
                    .iter()
                    .map(local_operator)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|error| Status::internal(error.to_string()))?;
                let output_schema = std::sync::Arc::new(
                    decode_schema(&request.output_schema)
                        .map_err(|error| Status::internal(error.to_string()))?,
                );
                let build_schema = std::sync::Arc::new(
                    decode_schema(&request.build_schema)
                        .map_err(|error| Status::internal(error.to_string()))?,
                );
                let response_schema = output_schema.clone();
                let join_input = (probe_batches, build_batches);
                #[allow(clippy::result_large_err)]
                let join_result = tokio::task::spawn_blocking(move || {
                    let (probe_batches, build_batches) = join_input;
                    driver
                        .run_prebuilt_hash_join(
                            &join_spec,
                            build_schema,
                            probe_batches,
                            build_batches,
                            &ops,
                            output_schema,
                        )
                        .map(|batches| pylon_plan::QueryResult {
                            schema: response_schema,
                            batches,
                        })
                })
                .await
                .map_err(|source| Status::internal(source.to_string()))?
                .map_err(|error| Status::internal(error.to_string()))?;
                join_result
            }
        };
        let output = futures_util::stream::iter(
            result
                .batches
                .into_iter()
                .map(std::result::Result::Ok::<_, arrow_flight::error::FlightError>),
        );
        let encoded = arrow_flight::encode::FlightDataEncoderBuilder::new()
            .with_schema(result.schema)
            .build(output);
        let encoded = encoded.map(|item| item.map_err(tonic::Status::from));
        Ok(Response::new(Box::pin(encoded) as Self::DoExchangeStream))
    }

    async fn do_action(&self, request: Request<Action>) -> ServiceResult<Self::DoActionStream> {
        let action_type = request.get_ref().r#type.clone();
        if action_type == WORKER_HEALTH_ACTION {
            let response = arrow_flight::Result {
                body: b"ok".to_vec().into(),
            };
            return Ok(Response::new(once_stream(Ok(response))));
        }
        Err(Status::unimplemented(format!(
            "unknown action: {action_type}"
        )))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> ServiceResult<Self::ListActionsStream> {
        let action = ActionType {
            r#type: WORKER_HEALTH_ACTION.to_string(),
            description: "worker health check".to_string(),
        };
        Ok(Response::new(once_stream(Ok(action))))
    }
}

pub async fn serve_worker(
    address: &str,
    data_dir: &Path,
) -> std::result::Result<(), DistributedError> {
    let endpoint =
        address
            .parse::<SocketAddr>()
            .map_err(|_| DistributedError::InvalidTopology {
                topology: address.to_string(),
            })?;
    let listener = tokio::net::TcpListener::bind(endpoint)
        .await
        .map_err(|source| unreachable(address, Status::unavailable(source.to_string())))?;
    let service = FlightServiceServer::new(WorkerService {
        data_dir: data_dir.to_path_buf(),
    });
    Server::builder()
        .add_service(service)
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
        .await
        .map_err(|source| unreachable(address, Status::unavailable(source.to_string())))?;
    Ok(())
}

pub async fn check_worker(endpoint: &str) -> std::result::Result<(), DistributedError> {
    let channel = Endpoint::from_shared(format!("http://{endpoint}"))
        .map_err(|source| unreachable(endpoint, Status::invalid_argument(source.to_string())))?
        .connect()
        .await
        .map_err(|source| unreachable(endpoint, Status::unavailable(source.to_string())))?;
    let mut client = FlightClient::new(channel);
    let action = Action {
        r#type: WORKER_HEALTH_ACTION.to_string(),
        body: Vec::new().into(),
    };
    let mut responses = client
        .do_action(action)
        .await
        .map_err(|source| exchange_failed(endpoint, source))?;
    let response = responses
        .next()
        .await
        .transpose()
        .map_err(|source| unreachable(endpoint, source))?;
    match response {
        Some(response) if response.as_ref() == b"ok" => Ok(()),
        _ => Err(DistributedError::WorkerHealthFailed {
            endpoint: endpoint.to_string(),
            source: Status::unavailable("worker returned no health response"),
        }),
    }
}

pub async fn check_topology(value: &str) -> std::result::Result<Vec<String>, DistributedError> {
    let endpoints = parse_worker_endpoints(value)?;
    for endpoint in &endpoints {
        check_worker(endpoint).await?;
    }
    Ok(endpoints)
}

pub async fn run_remote_scan(
    endpoint: &str,
    fragment: &QueryFragment,
) -> std::result::Result<pylon_plan::QueryResult, DistributedError> {
    let channel = Endpoint::from_shared(format!("http://{endpoint}"))
        .map_err(|source| unreachable(endpoint, Status::invalid_argument(source.to_string())))?
        .connect()
        .await
        .map_err(|source| unreachable(endpoint, Status::unavailable(source.to_string())))?;
    let mut client = FlightClient::new(channel);
    let ticket = Ticket {
        ticket: serde_json::to_vec(fragment)
            .map_err(|source| unreachable(endpoint, Status::invalid_argument(source.to_string())))?
            .into(),
    };
    let mut response = client
        .do_get(ticket)
        .await
        .map_err(|source| unreachable(endpoint, source))?;
    let mut schema = None;
    let mut batches = Vec::new();
    while let Some(batch) = response
        .next()
        .await
        .transpose()
        .map_err(|source| exchange_failed(endpoint, Status::internal(source.to_string())))?
    {
        if schema.is_none() {
            schema = Some(batch.schema());
        }
        batches.push(batch);
    }
    let schema = schema.ok_or_else(|| DistributedError::WorkerHealthFailed {
        endpoint: endpoint.to_string(),
        source: Status::internal("worker returned no Arrow schema"),
    })?;
    Ok(pylon_plan::QueryResult { schema, batches })
}

pub async fn run_remote_query(
    endpoint: &str,
    sql: &str,
    format: &dyn pylon_table::TableFormat,
) -> std::result::Result<pylon_plan::QueryResult, CoordinatorError> {
    let pipeline = pylon_plan::plan(sql, format)?;
    execute_pipeline(&[endpoint.to_string()], pipeline).await
}

fn group_key_may_be_null(key: &Expr, scan_schema: &arrow::datatypes::SchemaRef) -> bool {
    match key {
        Expr::Literal { value, .. } => matches!(value, pylon_expr::Scalar::Null(_)),
        Expr::Column { index, .. } => scan_schema.field(*index).is_nullable(),
        _ => true,
    }
}

// ---- M2/T4: hash shuffle ----

/// DoExchange 请求头：final merge 需要的聚合 spec 和后投影。
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ShuffleRequest {
    pub final_aggregate: WireAggregateSpec,
    pub post_aggregate_projection: Option<(Vec<pylon_expr::serde::WireExpr>, Vec<u8>)>,
}

/// 对 partial aggregate 批次按 group key hash 分区。
///
/// 返回 `num_partitions` 个分区，每个分区为 `Vec<RecordBatch>`。
/// 使用 Arrow RowConverter 编码 keys 并用 `DefaultHasher` 计算稳定 hash。
#[allow(clippy::result_large_err)]
pub fn hash_partition_batches(
    batches: &[arrow::array::RecordBatch],
    key_count: usize,
    num_partitions: usize,
) -> std::result::Result<Vec<Vec<arrow::array::RecordBatch>>, FragmentError> {
    let key_indices = (0..key_count).collect::<Vec<_>>();
    hash_partition_batches_by_columns(batches, &key_indices, num_partitions)
}

/// Hash partition arbitrary batches using the selected key columns' values.
#[allow(clippy::result_large_err)]
pub fn hash_partition_batches_by_columns(
    batches: &[arrow::array::RecordBatch],
    key_indices: &[usize],
    num_partitions: usize,
) -> std::result::Result<Vec<Vec<arrow::array::RecordBatch>>, FragmentError> {
    use std::collections::HashMap;
    use std::hash::{Hash, Hasher};

    use arrow::row::{RowConverter, SortField};

    let partitions: Vec<HashMap<Vec<u8>, Vec<arrow::array::RecordBatch>>> =
        (0..num_partitions).map(|_| HashMap::new()).collect();
    let Some(first) = batches.first() else {
        return Ok(partitions.into_iter().map(|_| Vec::new()).collect());
    };
    let key_types = first
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(index, _)| key_indices.contains(index))
        .map(|(_, field)| SortField::new(field.data_type().clone()))
        .collect::<Vec<_>>();
    let converter =
        RowConverter::new(key_types).map_err(|error| FragmentError::Execute(error.to_string()))?;
    let mut partition_batches: Vec<Vec<arrow::array::RecordBatch>> =
        (0..num_partitions).map(|_| Vec::new()).collect();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let key_arrays = (0..key_indices.len())
            .map(|key_index| batch.column(key_indices[key_index]).clone())
            .collect::<Vec<_>>();
        let encoded = converter
            .convert_columns(&key_arrays)
            .map_err(|error| FragmentError::Execute(error.to_string()))?;
        let mut row_assignments = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let key_bytes = if key_indices.is_empty() {
                Vec::new()
            } else {
                encoded.row(row).data().to_vec()
            };
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            key_bytes.hash(&mut hasher);
            let partition = (hasher.finish() as usize) % num_partitions;
            row_assignments.push((partition, key_bytes, row));
        }
        // 按 partition 分组行，再 take 出子批次
        let mut partition_rows: Vec<Vec<u32>> = (0..num_partitions).map(|_| Vec::new()).collect();
        for (partition, _, row) in &row_assignments {
            partition_rows[*partition].push(*row as u32);
        }
        for (partition_index, rows) in partition_rows.into_iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            let indices = arrow::array::UInt32Array::from(rows);
            let taken = arrow::compute::take_record_batch(batch, &indices)
                .map_err(|error| FragmentError::Execute(error.to_string()))?;
            partition_batches[partition_index].push(taken);
        }
    }
    Ok(partition_batches)
}

/// 执行 partial aggregate fragment，输出中间 schema 批次。
#[allow(clippy::result_large_err)]
pub fn execute_partial_fragment(
    fragment: &QueryFragment,
    data_dir: &Path,
) -> std::result::Result<Vec<arrow::array::RecordBatch>, FragmentError> {
    let format = ParquetDirFormat::new(data_dir);
    let pipeline = rebuild_pipeline(fragment, &format)?;
    let Some(spec) = pipeline.aggregate.clone() else {
        return Err(FragmentError::Execute(
            "partial fragment requires an aggregate spec".to_string(),
        ));
    };
    let mut pipeline = pipeline;
    pipeline.aggregate = Some(spec.clone());
    pipeline.output_schema = pylon_plan::partial_aggregate_schema(&spec)
        .map_err(|error| FragmentError::Execute(error.to_string()))?;
    pipeline.post_aggregate_projection = None;
    PipelineDriver::default()
        .run(&pipeline)
        .map_err(|error| FragmentError::Execute(error.to_string()))
}

/// 合并 partial 中间批次为最终聚合结果。
#[allow(clippy::result_large_err)]
pub fn merge_shuffle_batches(
    final_aggregate: &WireAggregateSpec,
    post_aggregate_projection: &Option<(Vec<pylon_expr::serde::WireExpr>, Vec<u8>)>,
    batches: Vec<arrow::array::RecordBatch>,
) -> std::result::Result<pylon_plan::QueryResult, FragmentError> {
    let spec = local_aggregate_spec(final_aggregate)?;
    let mut result = pylon_exec::merge_partial_aggregate(&spec, batches)
        .map_err(|error| FragmentError::Execute(error.to_string()))?;
    let schema = if let Some((exprs, schema_bytes)) = post_aggregate_projection {
        let schema = std::sync::Arc::new(decode_schema(schema_bytes)?);
        let projection = Operator::Project {
            exprs: exprs
                .iter()
                .map(|expr| Expr::try_from(expr.clone()))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|error| FragmentError::Decode(error.to_string()))?,
            schema: schema.clone(),
        };
        result = result
            .into_iter()
            .map(|batch| {
                pylon_exec::eval_operator(&projection, &batch)
                    .map_err(|error| FragmentError::Execute(error.to_string()))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        schema
    } else {
        spec.schema.clone()
    };
    Ok(pylon_plan::QueryResult {
        schema,
        batches: result,
    })
}

fn fragment_for_scan(
    table: &str,
    scan: &pylon_table::ScanPlan,
    scan_schema: &arrow::datatypes::SchemaRef,
    ops: Vec<WireOperator>,
) -> Result<QueryFragment, FragmentError> {
    let files = scan
        .splits
        .iter()
        .map(|split| split.describe())
        .collect::<Vec<_>>();
    Ok(QueryFragment {
        table: table.to_string(),
        files,
        projection: scan.projection.clone(),
        ops,
        aggregate: None,
        post_aggregate_projection: None,
        output_schema: encode_schema(scan_schema)?,
    })
}

fn join_key_indices(
    keys: &[Expr],
    schema: &arrow::datatypes::SchemaRef,
) -> Result<Vec<usize>, CoordinatorError> {
    keys.iter()
        .map(|key| match key {
            Expr::Column { index, .. } if *index < schema.fields().len() => Ok(*index),
            _ => Err(CoordinatorError::UnsupportedCapability {
                what: "non-column distributed join keys".to_string(),
            }),
        })
        .collect()
}

fn require_supported_join_pipeline(
    pipeline: &Pipeline,
) -> Result<&[pylon_plan::JoinStage], CoordinatorError> {
    for stage in pipeline.join_stages.iter() {
        if stage.build_scan.is_none() && stage.build_pipeline.is_none() {
            return Err(CoordinatorError::UnsupportedCapability {
                what: "derived distributed join build inputs".to_string(),
            });
        }
    }
    Ok(&pipeline.join_stages)
}

fn add_exchange_batches(
    total: usize,
    batches: &[arrow::array::RecordBatch],
) -> Result<usize, CoordinatorError> {
    let total = total + batches.iter().map(batch_memory_size).sum::<usize>();
    if total > JOIN_EXCHANGE_MEMORY_LIMIT_BYTES {
        return Err(CoordinatorError::MemoryLimit {
            limit: JOIN_EXCHANGE_MEMORY_LIMIT_BYTES,
        });
    }
    Ok(total)
}

async fn scan_join_input(
    endpoints: &[String],
    fragment: &QueryFragment,
) -> Result<Vec<arrow::array::RecordBatch>, CoordinatorError> {
    let total_files = fragment.files.len();
    let files_per_worker = total_files.div_ceil(endpoints.len());
    let mut batches = Vec::new();
    for (index, endpoint) in endpoints.iter().enumerate() {
        let start = index * files_per_worker;
        let end = ((index + 1) * files_per_worker).min(total_files);
        let mut worker_fragment = fragment.clone();
        worker_fragment.files = fragment.files[start..end].to_vec();
        let result = run_remote_scan(endpoint, &worker_fragment).await?;
        batches.extend(result.batches);
    }
    Ok(batches)
}

async fn perform_exchange(
    endpoint: &str,
    request: &ExchangeRequest,
    probe_batches: Vec<arrow::array::RecordBatch>,
    build_batches: Vec<arrow::array::RecordBatch>,
) -> Result<pylon_plan::QueryResult, DistributedError> {
    let channel = Endpoint::from_shared(format!("http://{endpoint}"))
        .map_err(|source| unreachable(endpoint, Status::invalid_argument(source.to_string())))?
        .connect()
        .await
        .map_err(|source| unreachable(endpoint, Status::unavailable(source.to_string())))?;
    let mut client = FlightClient::new(channel);
    let descriptor = FlightDescriptor {
        r#type: arrow_flight::flight_descriptor::DescriptorType::Cmd as i32,
        cmd: serde_json::to_vec(request)
            .map_err(|source| unreachable(endpoint, Status::invalid_argument(source.to_string())))?
            .into(),
        path: Vec::new(),
    };
    let header = FlightData {
        flight_descriptor: Some(descriptor),
        data_header: Default::default(),
        app_metadata: Default::default(),
        data_body: Default::default(),
    };
    let probe_stream = bounded_batch_receiver(probe_batches)
        .map(std::result::Result::<_, arrow_flight::error::FlightError>::Ok);
    let build_stream = bounded_batch_receiver(build_batches)
        .map(std::result::Result::<_, arrow_flight::error::FlightError>::Ok);
    let encoded_probe = arrow_flight::encode::FlightDataEncoderBuilder::new().build(probe_stream);
    let encoded_build = arrow_flight::encode::FlightDataEncoderBuilder::new().build(build_stream);
    let outgoing = futures_util::stream::once(async move { Ok(header) })
        .chain(encoded_probe)
        .chain(futures_util::stream::empty())
        .chain(encoded_build);
    let mut response = client
        .do_exchange(outgoing)
        .await
        .map_err(|source| exchange_failed(endpoint, source))?;
    let mut schema = None;
    let mut result_batches = Vec::new();
    while let Some(batch) = response
        .next()
        .await
        .transpose()
        .map_err(|source| exchange_failed(endpoint, Status::internal(source.to_string())))?
    {
        if schema.is_none() {
            schema = Some(batch.schema());
        }
        result_batches.push(batch);
    }
    Ok(pylon_plan::QueryResult {
        schema: match schema {
            Some(schema) => schema,
            None => match request {
                ExchangeRequest::Join(request) => {
                    std::sync::Arc::new(decode_schema(&request.output_schema).map_err(|error| {
                        exchange_failed(endpoint, Status::internal(error.to_string()))
                    })?)
                }
                ExchangeRequest::Shuffle(_) => {
                    return Err(DistributedError::WorkerHealthFailed {
                        endpoint: endpoint.to_string(),
                        source: Status::internal("worker returned no Arrow schema"),
                    });
                }
            },
        },
        batches: result_batches,
    })
}

pub async fn exchange_join_with_worker(
    endpoint: &str,
    request: &JoinExchangeRequest,
    probe_batches: Vec<arrow::array::RecordBatch>,
    build_batches: Vec<arrow::array::RecordBatch>,
) -> Result<pylon_plan::QueryResult, DistributedError> {
    perform_exchange(
        endpoint,
        &ExchangeRequest::Join(request.clone()),
        probe_batches,
        build_batches,
    )
    .await
}

#[allow(clippy::result_large_err)]
pub async fn run_distributed_join(
    endpoints: &[String],
    sql: &str,
    format: &dyn pylon_table::TableFormat,
) -> Result<pylon_plan::QueryResult, CoordinatorError> {
    if endpoints.is_empty() {
        return Err(CoordinatorError::Catalog(
            "no worker endpoints configured".to_string(),
        ));
    }
    let pipeline = pylon_plan::plan(sql, format)?;
    execute_pipeline(endpoints, pipeline).await
}

fn placeholder_pipeline(schema: arrow::datatypes::SchemaRef) -> Pipeline {
    Pipeline {
        table: String::new(),
        scan: ScanPlan {
            projection: Vec::new(),
            splits: Vec::new(),
        },
        scan_schema: schema.clone(),
        ops: Vec::new(),
        output_schema: schema,
        limit: None,
        aggregate: None,
        pre_aggregate: None,
        pre_aggregate_filter: None,
        pre_aggregate_projection: None,
        post_aggregate_projection: None,
        sort: None,
        join_stages: Vec::new(),
        post_aggregate_filter: None,
        source_pipeline: None,
        subqueries: Vec::new(),
    }
}

async fn materialize_subqueries(
    endpoints: &[String],
    pipeline: &mut Pipeline,
) -> Result<(), CoordinatorError> {
    for index in 0..pipeline.subqueries.len() {
        let schema = pipeline.subqueries[index].pipeline.output_schema.clone();
        let subquery_pipeline = std::mem::replace(
            &mut pipeline.subqueries[index].pipeline,
            placeholder_pipeline(schema.clone()),
        );
        let result = Box::pin(execute_pipeline(endpoints, subquery_pipeline)).await?;
        match &pipeline.subqueries[index].value {
            pylon_plan::SubqueryValue::Bool(value) => {
                value.set(result.batches.iter().any(|batch| batch.num_rows() > 0));
            }
            pylon_plan::SubqueryValue::Scalar(value) => {
                let row_count: usize = result.batches.iter().map(RecordBatch::num_rows).sum();
                if row_count > 1 {
                    return Err(CoordinatorError::Fragment(FragmentError::Execute(
                        "scalar subquery returned more than one row".to_string(),
                    )));
                }
                let scalar = result
                    .batches
                    .iter()
                    .find(|batch| batch.num_rows() > 0)
                    .map(|batch| scalar_at(batch.column(0).as_ref(), 0))
                    .unwrap_or_else(|| Scalar::Null(schema.field(0).data_type().clone()));
                value.set(Some(scalar));
            }
            pylon_plan::SubqueryValue::List(value) => {
                if result.batches.is_empty() {
                    value.set(arrow::array::new_null_array(schema.field(0).data_type(), 0));
                } else {
                    let list = arrow::compute::concat_batches(&schema, &result.batches).map_err(
                        |error| {
                            CoordinatorError::Fragment(FragmentError::Execute(error.to_string()))
                        },
                    )?;
                    value.set(list.column(0).clone());
                }
            }
        }
    }
    pipeline.subqueries.clear();
    Ok(())
}

async fn execute_pipeline(
    endpoints: &[String],
    mut pipeline: Pipeline,
) -> Result<pylon_plan::QueryResult, CoordinatorError> {
    if endpoints.is_empty() {
        return Err(CoordinatorError::Catalog(
            "no worker endpoints configured".to_string(),
        ));
    }
    materialize_subqueries(endpoints, &mut pipeline).await?;
    if !pipeline.join_stages.is_empty() {
        return run_join_pipeline(endpoints, pipeline).await;
    }
    if can_distribute_aggregate(&pipeline) {
        return run_distributed_aggregate_pipeline(endpoints, pipeline).await;
    }
    execute_scan_pipeline(endpoints, pipeline).await
}

fn can_distribute_aggregate(pipeline: &Pipeline) -> bool {
    pipeline.source_pipeline.is_none()
        && pipeline.aggregate.is_some()
        && pipeline.pre_aggregate.is_none()
        && pipeline.post_aggregate_filter.is_none()
        && pipeline.sort.is_none()
        && pipeline.limit.is_none()
        && !pipeline.aggregate.as_ref().is_some_and(|spec| {
            spec.keys
                .iter()
                .any(|key| group_key_may_be_null(key, &pipeline.scan_schema))
        })
}

async fn execute_scan_pipeline(
    endpoints: &[String],
    pipeline: Pipeline,
) -> Result<pylon_plan::QueryResult, CoordinatorError> {
    let scan_schema = pipeline.scan_schema.clone();
    let fragment = fragment_for_scan(&pipeline.table, &pipeline.scan, &scan_schema, Vec::new())?;
    let mut batches = scan_join_input(endpoints, &fragment).await?;
    if batches.is_empty() {
        batches.push(empty_exchange_batch(&scan_schema)?);
    }
    let result_batches = PipelineDriver::default()
        .run_prebuilt_post_join(&pipeline, batches)
        .map_err(|error| CoordinatorError::Fragment(FragmentError::Execute(error.to_string())))?;
    Ok(pylon_plan::QueryResult {
        schema: pipeline.output_schema,
        batches: result_batches,
    })
}

async fn run_distributed_aggregate_pipeline(
    endpoints: &[String],
    pipeline: Pipeline,
) -> Result<pylon_plan::QueryResult, CoordinatorError> {
    let spec = pipeline
        .aggregate
        .clone()
        .ok_or(CoordinatorError::UnsupportedOperator)?;
    let output_schema = pipeline.output_schema.clone();
    let mut combined_batches = Vec::new();
    let num_workers = endpoints.len();
    let post_aggregate_projection = pipeline.post_aggregate_projection.clone();
    let mut partial_pipeline = pipeline;
    partial_pipeline.aggregate = Some(
        pylon_plan::partial_aggregate_spec(&spec)
            .map_err(|error| FragmentError::Execute(error.to_string()))?,
    );
    partial_pipeline.output_schema = pylon_plan::partial_aggregate_schema(&spec)
        .map_err(|error| FragmentError::Execute(error.to_string()))?;
    partial_pipeline.post_aggregate_projection = None;
    let full_fragment = decode_fragment(&encode_fragment(&partial_pipeline, &[])?)?;
    let total_files = full_fragment.files.len();
    let files_per_worker = total_files.div_ceil(num_workers);

    let mut partial_results = Vec::with_capacity(num_workers);
    for (index, endpoint) in endpoints.iter().enumerate() {
        let start = index * files_per_worker;
        let end = ((index + 1) * files_per_worker).min(total_files);
        let mut fragment = full_fragment.clone();
        fragment.files = full_fragment.files[start..end].to_vec();
        let batches = run_partial_scan(endpoint, &fragment).await?;
        partial_results.push(batches);
    }

    let all_partials = partial_results.into_iter().flatten().collect::<Vec<_>>();
    let key_count = spec.keys.len();
    let final_workers = if key_count == 0 {
        &endpoints[..1]
    } else {
        endpoints
    };
    let mut partitions = hash_partition_batches(&all_partials, key_count, final_workers.len())?;
    let shuffle_request = ShuffleRequest {
        final_aggregate: wire_aggregate_spec(&spec)?,
        post_aggregate_projection: post_aggregate_projection
            .as_ref()
            .map(|(exprs, schema)| -> std::result::Result<_, FragmentError> {
                Ok((
                    exprs
                        .iter()
                        .map(pylon_expr::serde::WireExpr::try_from)
                        .collect::<std::result::Result<Vec<_>, _>>()
                        .map_err(|error| FragmentError::Encode(error.to_string()))?,
                    encode_schema(schema)?,
                ))
            })
            .transpose()?,
    };

    let mut final_results = Vec::with_capacity(num_workers);
    for (index, endpoint) in final_workers.iter().enumerate() {
        let batches = std::mem::take(&mut partitions[index]);
        let result = exchange_with_worker(endpoint, &shuffle_request, batches).await?;
        final_results.push(result);
    }

    let mut schema = None;
    for result in final_results {
        if schema.is_none() {
            schema = Some(result.schema.clone());
        }
        combined_batches.extend(result.batches);
    }
    if schema.as_ref() != Some(&output_schema) {
        combined_batches = combined_batches
            .into_iter()
            .map(|batch| {
                RecordBatch::try_new(output_schema.clone(), batch.columns().to_vec()).map_err(
                    |error| CoordinatorError::Fragment(FragmentError::Execute(error.to_string())),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        schema = Some(output_schema);
    }
    Ok(pylon_plan::QueryResult {
        schema: schema.ok_or(CoordinatorError::UnsupportedOperator)?,
        batches: combined_batches,
    })
}

async fn run_join_pipeline(
    endpoints: &[String],
    mut pipeline: Pipeline,
) -> Result<pylon_plan::QueryResult, CoordinatorError> {
    let stage_count = {
        let stages = require_supported_join_pipeline(&pipeline)?;
        stages.len()
    };
    let has_source_pipeline = pipeline.source_pipeline.is_some();
    let (mut probe_input_batches, mut current_schema) =
        if let Some(source_pipeline) = pipeline.source_pipeline.take() {
            let result = Box::pin(execute_pipeline(endpoints, *source_pipeline)).await?;
            if result.schema != pipeline.scan_schema {
                return Err(CoordinatorError::Fragment(FragmentError::Decode(
                    "join source pipeline schema differs from planned probe schema".to_string(),
                )));
            }
            (result.batches, pipeline.scan_schema.clone())
        } else {
            (Vec::new(), pipeline.scan_schema.clone())
        };
    let mut combined_batches = Vec::new();
    for stage_index in 0..stage_count {
        let (build_schema, build_pipeline, build_scan) = {
            let stage = &mut pipeline.join_stages[stage_index];
            let build_schema = stage.build_schema.clone().ok_or_else(|| {
                CoordinatorError::UnsupportedCapability {
                    what: "join build schema".to_string(),
                }
            })?;
            (
                build_schema,
                stage.build_pipeline.take(),
                stage.build_scan.take(),
            )
        };
        let probe_schema = current_schema.clone();
        let join_spec = pipeline.join_stages[stage_index].spec.clone();

        let mut probe_batches = if stage_index == 0 {
            if has_source_pipeline {
                std::mem::take(&mut probe_input_batches)
            } else {
                let probe_fragment =
                    fragment_for_scan(&pipeline.table, &pipeline.scan, &probe_schema, Vec::new())?;
                scan_join_input(endpoints, &probe_fragment).await?
            }
        } else {
            std::mem::take(&mut combined_batches)
        };
        if stage_index == 0 && probe_batches.is_empty() {
            probe_batches.push(empty_exchange_batch(&probe_schema)?);
        }
        let build_batches = if let Some(build_pipeline) = build_pipeline {
            let result = Box::pin(execute_pipeline(endpoints, *build_pipeline)).await?;
            if result.schema != build_schema {
                return Err(CoordinatorError::Fragment(FragmentError::Decode(
                    "derived join build schema differs from planned build schema".to_string(),
                )));
            }
            result.batches
        } else {
            let build_scan = build_scan.as_ref().expect("checked above");
            let build_fragment = fragment_for_scan(
                &pipeline.join_stages[stage_index].build_table,
                build_scan,
                &build_schema,
                Vec::new(),
            )?;
            scan_join_input(endpoints, &build_fragment).await?
        };
        add_exchange_batches(add_exchange_batches(0, &probe_batches)?, &build_batches)?;
        let probe_key_indices = join_key_indices(
            &pipeline.join_stages[stage_index].spec.probe_keys,
            &probe_schema,
        )?;
        let build_key_indices = join_key_indices(
            &pipeline.join_stages[stage_index].spec.build_keys,
            &build_schema,
        )?;
        let probe_partitions =
            hash_partition_batches_by_columns(&probe_batches, &probe_key_indices, endpoints.len())?;
        let build_partitions =
            hash_partition_batches_by_columns(&build_batches, &build_key_indices, endpoints.len())?;

        let mut request = JoinExchangeRequest {
            join_spec: wire_join_spec(&join_spec)?,
            probe_schema: encode_schema(&probe_schema)?,
            build_schema: encode_schema(&build_schema)?,
            post_join_projection: Vec::new(),
            output_schema: encode_schema(&join_spec.schema)?,
            probe_row_count: 0,
            memory_limit_bytes: JOIN_EXCHANGE_MEMORY_LIMIT_BYTES,
        };
        for ((endpoint, probe_batches), build_batches) in
            endpoints.iter().zip(probe_partitions).zip(build_partitions)
        {
            request.probe_row_count = probe_batches
                .iter()
                .map(arrow::array::RecordBatch::num_rows)
                .sum();
            let result =
                exchange_join_with_worker(endpoint, &request, probe_batches, build_batches).await?;
            if result.schema != join_spec.schema {
                return Err(CoordinatorError::Fragment(FragmentError::Decode(
                    "join exchange output schema differs from planned join output".to_string(),
                )));
            }
            combined_batches.extend(result.batches);
        }
        current_schema = join_spec.schema.clone();
        if stage_index + 1 != stage_count && combined_batches.is_empty() {
            combined_batches.push(empty_exchange_batch(&join_spec.schema)?);
        }
    }
    let result_batches = PipelineDriver::default()
        .run_prebuilt_post_join(&pipeline, combined_batches)
        .map_err(|error| CoordinatorError::Fragment(FragmentError::Execute(error.to_string())))?;
    Ok(pylon_plan::QueryResult {
        schema: pipeline.output_schema,
        batches: result_batches,
    })
}

fn empty_exchange_batch(
    schema: &arrow::datatypes::SchemaRef,
) -> Result<arrow::array::RecordBatch, CoordinatorError> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| arrow::array::new_null_array(field.data_type(), 0))
        .collect::<Vec<_>>();
    arrow::array::RecordBatch::try_new(schema.clone(), columns)
        .map_err(|error| CoordinatorError::Fragment(FragmentError::Execute(error.to_string())))
}

/// 多 Worker 分布式 GROUP BY：partial → hash shuffle (DoExchange) → final merge。
pub async fn run_distributed_query(
    endpoints: &[String],
    sql: &str,
    format: &dyn pylon_table::TableFormat,
) -> std::result::Result<pylon_plan::QueryResult, CoordinatorError> {
    let pipeline = pylon_plan::plan(sql, format)?;
    execute_pipeline(endpoints, pipeline).await
}

/// 请求 worker 执行 partial aggregate 并返回中间 schema batches。
pub async fn run_partial_scan(
    endpoint: &str,
    fragment: &QueryFragment,
) -> std::result::Result<Vec<arrow::array::RecordBatch>, DistributedError> {
    let result = run_remote_scan(endpoint, fragment).await?;
    Ok(result.batches)
}

/// 通过 DoExchange 将 partition batches 发送给 worker 并接收最终结果。
pub async fn exchange_with_worker(
    endpoint: &str,
    request: &ShuffleRequest,
    batches: Vec<arrow::array::RecordBatch>,
) -> std::result::Result<pylon_plan::QueryResult, DistributedError> {
    perform_exchange(
        endpoint,
        &ExchangeRequest::Shuffle(request.clone()),
        batches,
        Vec::new(),
    )
    .await
}
