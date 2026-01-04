use curtain_bridge::{
    app::app,
    tcp_server::{ServerConfig, start_server},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing with env filter, defaulting to info and crate at trace.
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,curtain_bridge=trace"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();

    let config = ServerConfig {
        bind_addr: "0.0.0.0:9000".to_string(),
    };
    let handle = start_server(config).await?;
    tracing::info!("TCP server listening on 0.0.0.0:9000 (Ctrl+C to stop)");

    let api = handle.api();
    app(api).await;
    tokio::signal::ctrl_c().await?;
    handle.shutdown().await;
    Ok(())
}
