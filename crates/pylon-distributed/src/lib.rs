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
    let scan = format
        .scan(&fragment.table, Some(&fragment.projection), &[])
        .map_err(|error| FragmentError::Execute(error.to_string()))?;
    if scan.projection != fragment.projection {
        return Err(FragmentError::Decode(
            "worker scan projection differs from fragment projection".to_string(),
        ));
    }
    let files = scan
        .splits
        .iter()
        .map(|split| split.describe())
        .collect::<Vec<_>>();
    if files != fragment.files {
        return Err(FragmentError::Decode(
            "worker scan files differ from fragment files".to_string(),
        ));
    }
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
        _request: Request<Streaming<FlightData>>,
    ) -> ServiceResult<Self::DoExchangeStream> {
        Err(Status::unimplemented("shuffle arrives in M2/T4"))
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
