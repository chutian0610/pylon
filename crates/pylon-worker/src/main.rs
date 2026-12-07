use clap::Parser;
use std::path::PathBuf;
use std::process::ExitCode;

use pylon_distributed::serve_worker;

#[derive(Parser, Debug)]
#[command(name = "pylon-worker", version)]
struct WorkerCli {
    /// Address the worker binds to, for example 127.0.0.1:50051.
    #[arg(long, env = "PYLON_WORKER_BIND", default_value = "127.0.0.1:50051")]
    bind: String,

    /// Data directory used to resolve remote scan tables.
    #[arg(long, env = "PYLON_DATA_DIR", default_value = ".", value_name = "DIR")]
    data_dir: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = WorkerCli::parse();
    println!("pylon-worker listening on {}", cli.bind);
    match serve_worker(&cli.bind, &cli.data_dir).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(1)
        }
    }
}
