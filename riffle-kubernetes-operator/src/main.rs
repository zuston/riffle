mod api;
mod clients;
mod controller;
mod executor;
mod observed;
mod observer;
mod planner;
mod reconciler;
mod resources;
mod status;

use anyhow::{Context, Result, ensure};
use axum::{Router, routing::get};
use clap::Parser;
use reqwest::Url;
use tokio::net::TcpListener;

#[derive(Parser)]
#[command(version, about = "Manage RiffleClusters in one Kubernetes namespace")]
struct Options {
    #[arg(long, env = "POD_NAMESPACE")]
    namespace: String,
    #[arg(long, default_value = "http://0.0.0.0:8080/healthz")]
    liveness: Url,
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    let url = &options.liveness;
    ensure!(
        url.scheme() == "http" && !options.namespace.is_empty(),
        "expected HTTP liveness URL and nonempty namespace"
    );
    let listener = TcpListener::bind((
        url.host_str().context("missing liveness host")?,
        url.port().unwrap_or(80),
    ))
    .await?;
    let health = Router::new().route(url.path(), get(|| async { "ok" }));
    tokio::select! {
        result = controller::run(&options.namespace) => result,
        result = axum::serve(listener, health) => Ok(result?),
    }
}
