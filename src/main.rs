//! bento-rs: a Rust port of the Bento stream processor. Streams are defined
//! in YAML as input -> pipeline.processors -> output and polled on an
//! interval, with failed deliveries retried with backoff.

mod api;
mod bloblang;
mod buffer;
mod config;
#[cfg(test)]
mod config_test;
mod engine;
#[cfg(test)]
mod engine_test;
mod httputil;
mod inputs;
mod manager;
mod message;
mod metrics;
mod nats;
mod outputs;
mod processors;
mod registry;
mod resources;

use log::{error, info};
use tokio::sync::watch;

fn usage() -> ! {
    eprintln!(
        "usage:\n  bento-rs run <config.yaml>     run a single stream\n  bento-rs streams <dir>         run every *.yaml in a directory as a stream\n  bento-rs lint <config.yaml>    validate a config without running it\n  bento-rs list                  print registered component types\n\noptions for run/streams:\n  --metrics <host:port>          serve Prometheus /metrics and /ping\n\noptions for streams:\n  --api <host:port>              serve the streams REST API (runtime\n                                 add/update/remove; keeps running even\n                                 when all streams finish)"
    );
    std::process::exit(2);
}

#[tokio::main]
async fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    let registry = registry::Registry::builtin();

    match args.first().map(String::as_str) {
        Some("list") => {
            println!("inputs: {:?}", registry.input_types());
            println!("processors: {:?}", registry.processor_types());
            println!("outputs: {:?}", registry.output_types());
        }
        Some("lint") => {
            let path = args.get(1).map(String::as_str).unwrap_or_else(|| usage());
            match config::load_stream(std::path::Path::new(path)).and_then(|conf| {
                engine::Stream::build("lint", &conf, &registry, &metrics::Metrics::new())
            }) {
                Ok(_) => println!("OK"),
                Err(err) => {
                    eprintln!("{err:#}");
                    std::process::exit(1);
                }
            }
        }
        Some("run") => {
            let path = args.get(1).map(String::as_str).unwrap_or_else(|| usage());
            let name = std::path::Path::new(path)
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("stream")
                .to_string();
            match config::load_stream(std::path::Path::new(path)) {
                Ok(conf) => run(vec![(name, conf)], &registry, addr_flag(&args, "--metrics")).await,
                Err(err) => {
                    error!("{err:#}");
                    std::process::exit(1);
                }
            }
        }
        Some("streams") => {
            let dir = args.get(1).map(String::as_str).unwrap_or_else(|| usage());
            if let Some(api_addr) = addr_flag(&args, "--api") {
                run_managed(dir, api_addr, addr_flag(&args, "--metrics")).await;
            } else {
                match config::load_streams_dir(std::path::Path::new(dir)) {
                    Ok(streams) => run(streams, &registry, addr_flag(&args, "--metrics")).await,
                    Err(err) => {
                        error!("{err:#}");
                        std::process::exit(1);
                    }
                }
            }
        }
        _ => usage(),
    }
}

/// Extracts an `<flag> <host:port>` pair from the argument list.
fn addr_flag(args: &[String], flag: &str) -> Option<std::net::SocketAddr> {
    let value = args
        .windows(2)
        .find(|pair| pair[0] == flag)
        .map(|pair| pair[1].as_str())?;
    match value.parse() {
        Ok(addr) => Some(addr),
        Err(_) => {
            eprintln!("invalid {flag} address {value:?} (expected host:port)");
            std::process::exit(2);
        }
    }
}

async fn run(
    configs: Vec<(String, config::StreamConf)>,
    registry: &registry::Registry,
    metrics_addr: Option<std::net::SocketAddr>,
) {
    let metrics = metrics::Metrics::new();
    let mut streams = Vec::new();
    for (name, conf) in &configs {
        match engine::Stream::build(name, conf, registry, &metrics) {
            Ok(stream) => streams.push(stream),
            Err(err) => {
                error!("failed to build stream {name:?}: {err:#}");
                std::process::exit(1);
            }
        }
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        wait_for_signal().await;
        info!("shutdown signal received");
        let _ = shutdown_tx.send(true);
    });

    if let Some(address) = metrics_addr {
        tokio::spawn(metrics::serve(
            metrics.clone(),
            address,
            shutdown_rx.clone(),
        ));
    }

    info!("running {} stream(s)", streams.len());
    engine::run_streams(streams, shutdown_rx).await;
    info!("stopped");
}

/// Streams mode with the REST API: streams are owned by a Manager so they
/// can be added, replaced and removed at runtime, and the process stays up
/// until a signal even when every stream has finished.
async fn run_managed(
    dir: &str,
    api_addr: std::net::SocketAddr,
    metrics_addr: Option<std::net::SocketAddr>,
) {
    let metrics = metrics::Metrics::new();
    let manager = manager::Manager::new(metrics.clone());

    let files = match config::stream_files(std::path::Path::new(dir)) {
        Ok(files) => files,
        Err(err) => {
            error!("{err:#}");
            std::process::exit(1);
        }
    };
    for (name, path) in files {
        let raw = match std::fs::read_to_string(&path) {
            Ok(raw) => raw,
            Err(err) => {
                error!("failed to read {}: {err}", path.display());
                std::process::exit(1);
            }
        };
        if let Err(err) = manager.add(&name, &raw).await {
            error!("failed to start stream {name:?}: {err}");
            std::process::exit(1);
        }
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    if let Some(address) = metrics_addr {
        tokio::spawn(metrics::serve(
            metrics.clone(),
            address,
            shutdown_rx.clone(),
        ));
    }
    tokio::spawn(api::serve(manager.clone(), api_addr, shutdown_rx.clone()));

    wait_for_signal().await;
    info!("shutdown signal received");
    let _ = shutdown_tx.send(true);
    manager.shutdown_all().await;
    info!("stopped");
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
