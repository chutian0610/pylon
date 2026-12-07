use pylon_distributed::{check_topology, parse_worker_endpoints, serve_worker};
use tokio::task::JoinHandle;

async fn start_worker(port: u16) -> (String, JoinHandle<()>) {
    let endpoint = format!("127.0.0.1:{port}");
    let worker = tokio::spawn({
        let endpoint = endpoint.clone();
        async move {
            serve_worker(&endpoint, std::path::Path::new("."))
                .await
                .expect("worker should serve until cancelled");
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    (endpoint, worker)
}

#[tokio::test]
async fn parses_and_checks_a_live_worker() {
    let (endpoint, worker) = start_worker(50051).await;
    let endpoints = check_topology(&format!("{endpoint}, ")).await.unwrap();
    assert_eq!(endpoints, vec![endpoint]);
    worker.abort();
}

#[tokio::test]
async fn unreachable_worker_is_a_readable_error() {
    let error = check_topology("127.0.0.1:1").await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("worker 127.0.0.1:1 is unreachable")
    );
}

#[test]
fn empty_topology_is_invalid() {
    let error = parse_worker_endpoints(" , ").unwrap_err();
    assert!(error.to_string().contains("invalid worker topology"));
}
