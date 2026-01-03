#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing with env filter, defaulting to info and crate at trace.
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,curtain_bridge=trace"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();

    let config = curtain_bridge::ServerConfig {
        bind_addr: "0.0.0.0:9000".to_string(),
    };
    let handle = curtain_bridge::start_server(config).await?;
    tracing::info!("TCP server listening on 0.0.0.0:9000 (Ctrl+C to stop)");
    {
        let api = handle.api();
        tokio::spawn(async move {
            use rand::{Rng, seq::SliceRandom};
            use tokio::time::{Duration, sleep};

            loop {
                sleep(Duration::from_secs(5)).await;

                let uuids = api.list_clients().await;
                if uuids.is_empty() {
                    tracing::info!("No clients connected; skipping random command.");
                    continue;
                }
                // Choose UUID and command using short-lived RNGs so nothing non-Send
                // is held across await points.
                let uuid = {
                    let mut rng = rand::thread_rng();
                    *uuids.choose(&mut rng).expect("non-empty")
                };

                let cmd = {
                    let mut rng = rand::thread_rng();
                    rng.gen_range(0..3)
                };

                match cmd {
                    0 => {
                        let value: u8 = {
                            let mut rng = rand::thread_rng();
                            rng.gen_range(0..=100)
                        };
                        match api.set_value(uuid, value).await {
                            Ok(()) => tracing::info!(%uuid, value, "random set_value sent"),
                            Err(e) => tracing::warn!(%uuid, error=%e, "random set_value failed"),
                        }
                    }
                    1 => match api.get_value(uuid).await {
                        Ok(v) => tracing::info!(%uuid, value=v, "random get_value received"),
                        Err(e) => tracing::warn!(%uuid, error=%e, "random get_value failed"),
                    },
                    _ => match api.calibrate(uuid).await {
                        Ok(()) => tracing::info!(%uuid, "random calibrate sent"),
                        Err(e) => tracing::warn!(%uuid, error=%e, "random calibrate failed"),
                    },
                }
            }
        });
    }
    tokio::signal::ctrl_c().await?;
    handle.shutdown().await;
    Ok(())
}
