use std::sync::Arc;

use axum::http::StatusCode;
use greenhouse_core::{
    smart_device_dto::{
        Type,
        config::{ConfigRequestDto, TypeOption},
        status::{DeviceStatusDto, DeviceStatusResponseDto},
    },
    smart_device_interface::{
        config::{Config, read_config_file_with_path, update_config_file_with_path},
        device_builder::DeviceBuilder,
        hybrid_device::init_hybrid_router,
    },
};
use serde_derive::{Deserialize, Serialize};

use crate::tcp_server::ServerApi;

#[derive(Serialize, Deserialize, Clone, Default)]
struct CurtainConfig {}

pub async fn app(api: ServerApi) {
    // Get config path from command line arguments, default to "./config/config.json"
    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "./config/config.json".to_string());

    let config: Config<CurtainConfig> = match read_config_file_with_path(&config_path) {
        Ok(config) => config,
        Err(_) => {
            let default_config = Config {
                port: 6001,
                datasource_id: "b6003cf3-8569-4793-9f76-21c05e51bbc8".to_string(),
                additional_config: CurtainConfig {},
                scripting_api: None,
            };

            // Create config directory if it doesn't exist
            if let Some(parent) = std::path::Path::new(&config_path).parent()
                && !parent.exists()
            {
                std::fs::create_dir_all(parent).unwrap();
            }

            // Create empty config file if it doesn't exist
            if !std::path::Path::new(&config_path).exists() {
                std::fs::write(&config_path, "{}").unwrap();
            }

            update_config_file_with_path(&default_config, &config_path).unwrap();
            panic!(
                "no config file found, created default config at {config_path} please check config file and try again"
            );
        }
    };

    // Handlers that capture the TCP ServerApi so reads/writes can send TCP messages.
    let write_handler = {
        let api = api.clone();
        move |data: Type, _cfg: Arc<Config<CurtainConfig>>| {
            let api = api.clone();
            async move {
                let value = match data {
                    Type::Number(number) => match number {
                        0.0..=100.0 => number,
                        _ => return StatusCode::BAD_REQUEST,
                    },
                    _ => return StatusCode::BAD_REQUEST,
                };
                let clients = api.list_clients().await;
                if clients.is_empty() {
                    return StatusCode::SERVICE_UNAVAILABLE;
                }
                let mut any_ok = false;
                for uuid in clients {
                    if api.set_value(uuid, value as u8).await.is_ok() {
                        any_ok = true;
                    }
                }
                if any_ok {
                    StatusCode::OK
                } else {
                    StatusCode::BAD_GATEWAY
                }
            }
        }
    };

    let read_handler = {
        let api = api.clone();
        move |_cfg: Arc<Config<CurtainConfig>>| {
            let api = api.clone();
            async move {
                let map = api.get_all_values().await;
                if map.is_empty() {
                    Type::Number(0.0)
                } else {
                    let sum: u64 = map.values().map(|v| *v as u64).sum();
                    let avg = (sum as f64) / (map.len() as f64);
                    Type::Number(avg)
                }
            }
        }
    };

    let device_service = DeviceBuilder::new_hybrid_device_with_config_path(
        read_handler,
        write_handler,
        status_handler,
        config_interceptor_handler,
        &config_path,
        TypeOption::Number,
        TypeOption::Number,
    )
    .unwrap();
    let router = init_hybrid_router(device_service);

    let url = format!("0.0.0.0:{}", config.port);

    let listener = tokio::net::TcpListener::bind(url).await.unwrap();
    println!("listening on {}", listener.local_addr().unwrap());
    println!("using config file: {config_path}");
    axum::serve(listener, router).await.unwrap();
}

async fn status_handler(config: Arc<Config<CurtainConfig>>) -> DeviceStatusResponseDto {
    DeviceStatusResponseDto {
        status: { DeviceStatusDto::Online },
        datasource_id: config.datasource_id.clone(),
    }
}

async fn config_interceptor_handler(
    _: ConfigRequestDto<CurtainConfig>,
    old_config: Arc<Config<CurtainConfig>>,
) -> Config<CurtainConfig> {
    Config {
        port: old_config.port,
        datasource_id: old_config.datasource_id.clone(),
        additional_config: { CurtainConfig {} },
        scripting_api: old_config.scripting_api.clone(),
    }
}
