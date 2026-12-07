use std::net::SocketAddr;
use std::pin::Pin;

use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightClient, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures_util::{Stream, StreamExt};
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

pub const WORKER_HEALTH_ACTION: &str = "pylon-health";

type FlightStream<T> = Pin<Box<dyn Stream<Item = std::result::Result<T, Status>> + Send>>;
type ServiceResult<T> = std::result::Result<Response<T>, Status>;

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

#[derive(Debug, Default)]
pub struct SkeletonFlightService;

#[tonic::async_trait]
impl FlightService for SkeletonFlightService {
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
        Err(Status::unimplemented("query execution arrives in M2/T2"))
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

pub async fn serve_worker(address: &str) -> std::result::Result<(), DistributedError> {
    let endpoint =
        address
            .parse::<SocketAddr>()
            .map_err(|_| DistributedError::InvalidTopology {
                topology: address.to_string(),
            })?;
    let listener = tokio::net::TcpListener::bind(endpoint)
        .await
        .map_err(|source| unreachable(address, Status::unavailable(source.to_string())))?;
    let service = FlightServiceServer::new(SkeletonFlightService);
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
