use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use pylon_sql::Statement;

/// Pylon：Arrow-native SQL 查询引擎（M1 单机）。
#[derive(Parser, Debug)]
#[command(name = "pylon", version)]
struct Cli {
    /// 要执行的 SQL（单条语句；`--check-workers` 模式下可省略）
    sql: Option<String>,

    /// 只解析并打印 AST，不执行（M1 SQL 面演示）
    #[arg(long)]
    parse: bool,

    /// 打印优化前后逻辑计划与物理计划，不执行
    #[arg(long)]
    explain: bool,

    /// 数据目录：表 t 解析为 <DIR>/t/*.parquet
    #[arg(long, env = "PYLON_DATA_DIR", default_value = ".", value_name = "DIR")]
    data_dir: PathBuf,

    /// Check the statically configured worker topology (PYLON_WORKERS), then exit.
    #[arg(long)]
    check_workers: bool,

    /// Execute remotely on the first configured worker.
    #[arg(long)]
    remote: bool,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if cli.check_workers {
        let workers = std::env::var("PYLON_WORKERS").unwrap_or_default();
        if workers.is_empty() {
            eprintln!("error: PYLON_WORKERS is required with --check-workers");
            return ExitCode::from(1);
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create worker check runtime");
        let result = runtime.block_on(pylon_distributed::check_topology(&workers));
        return match result {
            Ok(endpoints) => {
                for endpoint in endpoints {
                    println!("{endpoint}: ok");
                }
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("error: {error}");
                ExitCode::from(1)
            }
        };
    }
    let Some(sql) = cli.sql.as_deref() else {
        eprintln!("error: SQL is required unless --check-workers is set");
        return ExitCode::from(1);
    };
    if cli.parse {
        return match pylon_sql::parse(sql) {
            Ok(stmt) => {
                println!("{}", pylon_sql::pretty::render(&stmt));
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("{}", e.render(sql));
                ExitCode::from(1)
            }
        };
    }
    if cli.explain {
        let config = match pylon::CatalogConfig::from_env() {
            Ok(config) => config,
            Err(err) => {
                eprintln!("{}", err.render(sql));
                return ExitCode::from(1);
            }
        };
        #[allow(clippy::result_large_err)]
        let format = match config.table_format(&cli.data_dir) {
            Ok(format) => format,
            Err(err) => {
                eprintln!("{}", err.render(sql));
                return ExitCode::from(1);
            }
        };
        return match pylon_plan::plan_explain(sql, format.as_ref()) {
            Ok(e) => {
                println!(
                    "logical (before):\n{}",
                    pylon_plan::render::logical(&e.logical_before)
                );
                println!(
                    "logical (after):\n{}",
                    pylon_plan::render::logical(&e.logical_after)
                );
                match &e.pipeline {
                    Ok(p) => println!("physical:\n{}", pylon_plan::render::physical(p)),
                    Err(err) => println!("physical: not planned yet — {err}"),
                }
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("{}", e.render(sql));
                ExitCode::from(1)
            }
        };
    }
    if cli.remote {
        #[allow(clippy::result_large_err)]
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("create coordinator runtime");
        let result = runtime.block_on(async {
            let config = match pylon::CatalogConfig::from_env() {
                Ok(config) => config,
                Err(error) => {
                    return Err(pylon_distributed::CoordinatorError::Catalog(
                        error.to_string(),
                    ));
                }
            };
            let format = match config.table_format(&cli.data_dir) {
                Ok(format) => format,
                Err(error) => {
                    return Err(pylon_distributed::CoordinatorError::Catalog(
                        error.to_string(),
                    ));
                }
            };
            let workers = std::env::var("PYLON_WORKERS").map_err(|_| {
                pylon_distributed::DistributedError::InvalidTopology {
                    topology: "<unset>".to_string(),
                }
            })?;
            let endpoints = pylon_distributed::check_topology(&workers).await?;
            if endpoints.len() == 1 {
                pylon_distributed::run_remote_query(&endpoints[0], sql, format.as_ref()).await
            } else {
                pylon_distributed::run_distributed_query(&endpoints, sql, format.as_ref()).await
            }
        });
        return match result {
            Ok(result) => print_query_result(result),
            Err(error) => {
                eprintln!("{}", error.render(sql));
                ExitCode::from(1)
            }
        };
    }
    let parsed = pylon_sql::parse(sql);
    if matches!(
        parsed,
        Ok(Statement::ShowTables(_)) | Ok(Statement::Describe { .. })
    ) {
        return execute_metadata_cli(&cli, sql);
    }
    let result = match pylon::run_query(sql, &cli.data_dir) {
        Ok(result) => result,
        Err(err) => {
            eprintln!("{}", err.render(sql));
            return ExitCode::from(1);
        }
    };
    match pylon::output::render_table(&result.schema, &result.batches) {
        Ok(text) => print_query_text(text),
        Err(err) => {
            eprintln!("error: failed to render result: {err}");
            ExitCode::from(2)
        }
    }
}

fn print_query_result(result: pylon_plan::QueryResult) -> ExitCode {
    match pylon::output::render_table(&result.schema, &result.batches) {
        Ok(text) => print_query_text(text),
        Err(err) => {
            eprintln!("error: failed to render result: {err}");
            ExitCode::from(2)
        }
    }
}

fn print_query_text(text: String) -> ExitCode {
    let mut stdout = std::io::stdout().lock();
    if let Err(e) = writeln!(stdout, "{text}") {
        if e.kind() != std::io::ErrorKind::BrokenPipe {
            eprintln!("error: failed to write result: {e}");
            return ExitCode::from(2);
        }
    }
    ExitCode::SUCCESS
}

fn execute_metadata_cli(cli: &Cli, sql: &str) -> ExitCode {
    let config = match pylon::CatalogConfig::from_env() {
        Ok(config) => config,
        Err(err) => {
            eprintln!("{}", err.render(sql));
            return ExitCode::from(1);
        }
    };
    #[allow(clippy::result_large_err)]
    let format = match config.table_format(&cli.data_dir) {
        Ok(format) => format,
        Err(err) => {
            eprintln!("{}", err.render(sql));
            return ExitCode::from(1);
        }
    };
    let result = pylon_plan::plan_metadata(sql, format.as_ref())
        .and_then(|plan| pylon_plan::execute_metadata(plan, format.as_ref()))
        .map_err(pylon::PylonError::from);
    match result {
        Ok(result) => match pylon::output::render_table(&result.schema, &result.batches) {
            Ok(text) => {
                println!("{text}");
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("error: failed to render result: {err}");
                ExitCode::from(2)
            }
        },
        Err(err) => {
            eprintln!("{}", err.render(sql));
            ExitCode::from(1)
        }
    }
}
