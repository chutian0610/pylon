use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightClient, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures_util::{Stream, StreamExt};
use pylon_exec::PipelineDriver;
use pylon_expr::Expr;
use pylon_plan::{Operator, Pipeline};
use pylon_table::{ParquetDirFormat, TableFormat};
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

pub const WORKER_HEALTH_ACTION: &str = "pylon-health";

type FlightStream<T> = Pin<Box<dyn Stream<Item = std::result::Result<T, Status>> + Send>>;
type ServiceResult<T> = std::result::Result<Response<T>, Status>;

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
    pub schema: Vec<u8>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WireAggExpr {
    pub func: WireAggFunc,
    pub arg: Option<pylon_expr::serde::WireExpr>,
    pub name: String,
    pub data_type: pylon_expr::serde::WireDataType,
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
    if pipeline.join.is_some() || pipeline.build_scan.is_some() {
        return Err(FragmentError::Encode(
            "distributed fragments do not yet support joins".to_string(),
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
        post_aggregate_projection,
        sort: None,
        join: None,
        build_table: String::new(),
        build_scan: None,
        build_schema: None,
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
                    name: agg.name.clone(),
                    data_type: pylon_expr::serde::WireDataType::try_from(&agg.data_type)
                        .map_err(|error| FragmentError::Encode(error.to_string()))?,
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
                        name: agg.name.clone(),
                        data_type: wire_data_type(&agg.data_type)?,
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
}

#[derive(Debug, thiserror::Error)]
pub enum CoordinatorError {
    #[error("metadata statements are not supported by the distributed coordinator")]
    Metadata,
    #[error("ordering is not supported until M2/T4")]
    UnsupportedOperator,
    #[error("catalog error: {0}")]
    Catalog(String),
    #[error(transparent)]
    Plan(#[from] pylon_plan::PlanError),
    #[error(transparent)]
    Distributed(#[from] DistributedError),
    #[error(transparent)]
    Fragment(#[from] FragmentError),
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
        let request: ShuffleRequest = serde_json::from_slice(&descriptor.cmd)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let mut batches = Vec::new();
        let stream = stream.map(|item| {
            item.map_err(|source| arrow_flight::error::FlightError::DecodeError(source.to_string()))
        });
        let mut decoder = arrow_flight::decode::FlightDataDecoder::new(stream);
        while let Some(item) = decoder
            .next()
            .await
            .transpose()
            .map_err(|source| Status::invalid_argument(source.to_string()))?
        {
            if let arrow_flight::decode::DecodedPayload::RecordBatch(batch) = item.payload {
                batches.push(batch);
            }
        }
        let post_projection = request.post_aggregate_projection.clone();
        let final_aggregate = request.final_aggregate.clone();
        let result = tokio::task::spawn_blocking(move || {
            merge_shuffle_batches(&final_aggregate, &post_projection, batches)
        })
        .await
        .map_err(|source| Status::internal(source.to_string()))?
        .map_err(|error| Status::internal(error.to_string()))?;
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
        .map_err(|source| unreachable(endpoint, source))?;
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
        .map_err(|source| unreachable(endpoint, Status::internal(source.to_string())))?
    {
        if schema.is_none() {
            schema = Some(batch.schema());
        }
        batches.push(batch);
    }
    Ok(pylon_plan::QueryResult {
        schema: schema.ok_or_else(|| DistributedError::WorkerHealthFailed {
            endpoint: endpoint.to_string(),
            source: Status::internal("worker returned no Arrow schema"),
        })?,
        batches,
    })
}

pub async fn run_remote_query(
    endpoint: &str,
    sql: &str,
    format: &dyn pylon_table::TableFormat,
) -> std::result::Result<pylon_plan::QueryResult, CoordinatorError> {
    let pipeline = pylon_plan::plan(sql, format)?;
    if pipeline.sort.is_some() {
        return Err(CoordinatorError::UnsupportedOperator);
    }
    if pipeline.aggregate.as_ref().is_some_and(|spec| {
        spec.keys
            .iter()
            .any(|key| group_key_may_be_null(key, &pipeline.scan_schema))
    }) {
        return Err(CoordinatorError::UnsupportedOperator);
    }
    let fragment = decode_fragment(&encode_fragment(&pipeline, &[])?)?;
    run_remote_scan(endpoint, &fragment)
        .await
        .map_err(CoordinatorError::from)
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
        .take(key_count)
        .map(|field| SortField::new(field.data_type().clone()))
        .collect::<Vec<_>>();
    let converter =
        RowConverter::new(key_types).map_err(|error| FragmentError::Execute(error.to_string()))?;
    let mut partition_batches: Vec<Vec<arrow::array::RecordBatch>> =
        (0..num_partitions).map(|_| Vec::new()).collect();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let key_arrays = (0..key_count)
            .map(|index| batch.column(index).clone())
            .collect::<Vec<_>>();
        let encoded = converter
            .convert_columns(&key_arrays)
            .map_err(|error| FragmentError::Execute(error.to_string()))?;
        let mut row_assignments = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let key_bytes = encoded.row(row).data().to_vec();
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
    pylon_exec::execute_partial_aggregate(pipeline, &spec, &PipelineDriver::default())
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
    let result = pylon_exec::merge_partial_aggregate(&spec, batches)
        .map_err(|error| FragmentError::Execute(error.to_string()))?;
    let schema = match post_aggregate_projection {
        Some((_, schema_bytes)) => std::sync::Arc::new(decode_schema(schema_bytes)?),
        None => spec.schema.clone(),
    };
    Ok(pylon_plan::QueryResult {
        schema,
        batches: result,
    })
}

/// 多 Worker 分布式 GROUP BY：partial → hash shuffle (DoExchange) → final merge。
pub async fn run_distributed_query(
    endpoints: &[String],
    sql: &str,
    format: &dyn pylon_table::TableFormat,
) -> std::result::Result<pylon_plan::QueryResult, CoordinatorError> {
    let pipeline = pylon_plan::plan(sql, format)?;
    if pipeline.sort.is_some() {
        return Err(CoordinatorError::UnsupportedOperator);
    }
    let Some(spec) = pipeline.aggregate.clone() else {
        return run_remote_query(
            endpoints.first().ok_or_else(|| {
                CoordinatorError::Catalog("no worker endpoints configured".to_string())
            })?,
            sql,
            format,
        )
        .await;
    };
    if spec
        .keys
        .iter()
        .any(|key| group_key_may_be_null(key, &pipeline.scan_schema))
    {
        return Err(CoordinatorError::UnsupportedOperator);
    }

    let num_workers = endpoints.len();
    let post_aggregate_projection = pipeline.post_aggregate_projection.clone();
    let mut partial_pipeline = pipeline;
    partial_pipeline.aggregate = Some(pylon_exec::partial_aggregate_spec(&spec));
    partial_pipeline.output_schema = pylon_exec::partial_aggregate_schema(&spec);
    partial_pipeline.post_aggregate_projection = None;
    let full_fragment = decode_fragment(&encode_fragment(&partial_pipeline, &[])?)?;
    let total_files = full_fragment.files.len();
    let files_per_worker = total_files.div_ceil(num_workers);

    // Phase 1: 每个 worker 执行 partial aggregate（扫描各自负责的文件子集）
    let mut partial_results = Vec::with_capacity(num_workers);
    for (index, endpoint) in endpoints.iter().enumerate() {
        let start = index * files_per_worker;
        let end = ((index + 1) * files_per_worker).min(total_files);
        let mut fragment = full_fragment.clone();
        fragment.files = full_fragment.files[start..end].to_vec();
        let batches = run_partial_scan(endpoint, &fragment).await?;
        partial_results.push(batches);
    }

    // Phase 2: coordinator 按 hash partition 收集所有 partial batches，然后分发给 workers
    let all_partials = partial_results.into_iter().flatten().collect::<Vec<_>>();
    let key_count = spec.keys.len();
    let mut partitions = hash_partition_batches(&all_partials, key_count, num_workers)?;

    // Phase 3: 每个 worker merge 自己 partition 的数据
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
    for (index, endpoint) in endpoints.iter().enumerate() {
        let batches = std::mem::take(&mut partitions[index]);
        let result = exchange_with_worker(endpoint, &shuffle_request, batches).await?;
        final_results.push(result);
    }

    // 合并所有 worker 的 final results（每个 worker 只处理自己 partition 的组，
    // 不应该有重叠的 keys，因此可以直接拼接 batches）
    let mut combined_batches = Vec::new();
    let mut schema = None;
    for result in final_results {
        if schema.is_none() {
            schema = Some(result.schema.clone());
        }
        combined_batches.extend(result.batches);
    }
    Ok(pylon_plan::QueryResult {
        schema: schema.ok_or(CoordinatorError::UnsupportedOperator)?,
        batches: combined_batches,
    })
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
    let batch_stream = futures_util::stream::iter(
        batches
            .into_iter()
            .map(std::result::Result::Ok::<_, arrow_flight::error::FlightError>),
    );
    let encoded = arrow_flight::encode::FlightDataEncoderBuilder::new().build(batch_stream);
    let outgoing = futures_util::stream::once(async move { Ok(header) }).chain(encoded);
    let mut response = client
        .do_exchange(outgoing)
        .await
        .map_err(|source| unreachable(endpoint, source))?;
    let mut schema = None;
    let mut result_batches = Vec::new();
    while let Some(batch) = response
        .next()
        .await
        .transpose()
        .map_err(|source| unreachable(endpoint, Status::internal(source.to_string())))?
    {
        if schema.is_none() {
            schema = Some(batch.schema());
        }
        result_batches.push(batch);
    }
    Ok(pylon_plan::QueryResult {
        schema: schema.ok_or_else(|| DistributedError::WorkerHealthFailed {
            endpoint: endpoint.to_string(),
            source: Status::internal("worker returned no Arrow schema"),
        })?,
        batches: result_batches,
    })
}
