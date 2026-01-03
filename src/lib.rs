use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, instrument, trace, warn};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("failed to start server task")]
    TaskStart,
    #[error("value must be in 0..=100")]
    InvalidValue,
    #[error("client not found")]
    ClientNotFound,
    #[error("client disconnected")]
    ClientDisconnected,
    #[error("remote error: {0}")]
    RemoteError(String),
    #[error("protocol error: {0}")]
    Protocol(String),
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind_addr: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "0.0.0.0:9000".to_string(),
        }
    }
}

#[derive(Debug)]
pub struct ServerHandle {
    shutdown_tx: broadcast::Sender<()>,
    join_handle: JoinHandle<()>,
    registry: SharedRegistry,
}

impl ServerHandle {
    pub fn api(&self) -> ServerApi {
        ServerApi {
            registry: self.registry.clone(),
        }
    }

    pub async fn shutdown(self) {
        // best-effort signal; ignore errors if no receivers
        let _ = self.shutdown_tx.send(());
        let _ = self.join_handle.await;
    }

    /// Send a set_value command (0..=100) to a specific client UUID and wait for ACK.
    pub async fn set_value(&self, client_uuid: Uuid, value: u8) -> Result<(), ServerError> {
        self.api().set_value(client_uuid, value).await
    }

    /// Send a get_value command and wait for the value (0..=100).
    pub async fn get_value(&self, client_uuid: Uuid) -> Result<u8, ServerError> {
        self.api().get_value(client_uuid).await
    }

    /// Send a calibrate command and wait for ACK.
    pub async fn calibrate(&self, client_uuid: Uuid) -> Result<(), ServerError> {
        self.api().calibrate(client_uuid).await
    }
}

#[derive(Debug, Clone)]
pub struct ServerApi {
    registry: SharedRegistry,
}

impl ServerApi {
    /// List UUIDs of all currently registered clients.
    pub async fn list_clients(&self) -> Vec<Uuid> {
        let lock = self.registry.lock().await;
        lock.clients.keys().cloned().collect()
    }

    /// Send a set_value command (0..=100) to a specific client UUID and wait for ACK.
    pub async fn set_value(&self, client_uuid: Uuid, value: u8) -> Result<(), ServerError> {
        if value > 100 {
            return Err(ServerError::InvalidValue);
        }
        trace!(%client_uuid, value = %value, "requesting set_value");
        let tx = {
            let lock = self.registry.lock().await;
            lock.clients.get(&client_uuid).map(|c| c.tx.clone())
        };
        let Some(tx) = tx else {
            return Err(ServerError::ClientNotFound);
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        tx.send(OutboundRequest::SetValue {
            value,
            resp: resp_tx,
        })
        .await
        .map_err(|_| ServerError::ClientDisconnected)?;
        match resp_rx.await {
            Ok(InboundResponse::Ack) => {
                debug!(%client_uuid, value = %value, "set_value acknowledged");
                Ok(())
            }
            Ok(InboundResponse::Error(msg)) => Err(ServerError::RemoteError(msg)),
            Ok(InboundResponse::Value(_)) => {
                Err(ServerError::Protocol("unexpected value response".into()))
            }
            Err(_) => Err(ServerError::ClientDisconnected),
        }
    }

    /// Send a get_value command and wait for the value (0..=100).
    pub async fn get_value(&self, client_uuid: Uuid) -> Result<u8, ServerError> {
        trace!(%client_uuid, "requesting get_value");
        let tx = {
            let lock = self.registry.lock().await;
            lock.clients.get(&client_uuid).map(|c| c.tx.clone())
        };
        let Some(tx) = tx else {
            return Err(ServerError::ClientNotFound);
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        tx.send(OutboundRequest::GetValue { resp: resp_tx })
            .await
            .map_err(|_| ServerError::ClientDisconnected)?;
        match resp_rx.await {
            Ok(InboundResponse::Value(v)) => {
                debug!(%client_uuid, value = %v, "get_value reply");
                Ok(v)
            }
            Ok(InboundResponse::Ack) => {
                Err(ServerError::Protocol("unexpected ack response".into()))
            }
            Ok(InboundResponse::Error(msg)) => Err(ServerError::RemoteError(msg)),
            Err(_) => Err(ServerError::ClientDisconnected),
        }
    }

    /// Send a calibrate command and wait for ACK.
    pub async fn calibrate(&self, client_uuid: Uuid) -> Result<(), ServerError> {
        trace!(%client_uuid, "requesting calibrate");
        let tx = {
            let lock = self.registry.lock().await;
            lock.clients.get(&client_uuid).map(|c| c.tx.clone())
        };
        let Some(tx) = tx else {
            return Err(ServerError::ClientNotFound);
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        tx.send(OutboundRequest::Calibrate { resp: resp_tx })
            .await
            .map_err(|_| ServerError::ClientDisconnected)?;
        match resp_rx.await {
            Ok(InboundResponse::Ack) => {
                debug!(%client_uuid, "calibrate acknowledged");
                Ok(())
            }
            Ok(InboundResponse::Error(msg)) => Err(ServerError::RemoteError(msg)),
            Ok(InboundResponse::Value(_)) => {
                Err(ServerError::Protocol("unexpected value response".into()))
            }
            Err(_) => Err(ServerError::ClientDisconnected),
        }
    }

    /// Get values from all connected clients; returns map of uuid -> value for successes.
    pub async fn get_all_values(&self) -> HashMap<Uuid, u8> {
        let uuids = {
            let lock = self.registry.lock().await;
            lock.clients.keys().cloned().collect::<Vec<_>>()
        };
        let mut results = HashMap::new();
        for uuid in uuids {
            match self.get_value(uuid).await {
                Ok(v) => {
                    results.insert(uuid, v);
                }
                Err(err) => {
                    warn!(%uuid, error=%err, "failed to get value from client");
                }
            }
        }
        results
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    Register { uuid: Uuid },
    Ack { id: u64, ok: bool },
    Value { id: u64, value: u8 },
    Error { id: Option<u64>, message: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Registered { ok: bool },
    SetValue { id: u64, value: u8 },
    GetValue { id: u64 },
    Calibrate { id: u64 },
    Error { id: u64, message: String },
}

#[derive(Debug, Default, Clone)]
struct ClientState {
    uuid: Option<Uuid>,
    registered: bool,
}

#[derive(Debug, Clone)]
struct ClientConnection {
    addr: SocketAddr,
    tx: mpsc::Sender<OutboundRequest>,
}

#[derive(Debug, Default)]
struct Registry {
    clients: HashMap<Uuid, ClientConnection>,
}

type SharedRegistry = Arc<Mutex<Registry>>;

enum OutboundRequest {
    SetValue {
        value: u8,
        resp: oneshot::Sender<InboundResponse>,
    },
    GetValue {
        resp: oneshot::Sender<InboundResponse>,
    },
    Calibrate {
        resp: oneshot::Sender<InboundResponse>,
    },
}

enum InboundResponse {
    Ack,
    Value(u8),
    Error(String),
}

pub async fn start_server(config: ServerConfig) -> Result<ServerHandle, ServerError> {
    let listener = TcpListener::bind(&config.bind_addr).await?;
    info!(bind_addr = %config.bind_addr, "server bound and ready to accept connections");
    let registry: SharedRegistry = Arc::new(Mutex::new(Registry::default()));
    let (shutdown_tx, mut shutdown_rx) = broadcast::channel::<()>(1);

    let join_handle = tokio::spawn({
        let registry = registry.clone();
        async move {
            loop {
                tokio::select! {
                    Ok((stream, addr)) = listener.accept() => {
                        debug!(%addr, "accepted client connection");
                        let registry = registry.clone();
                        tokio::spawn(async move {
                            if let Err(err) = handle_client(stream, addr, registry).await {
                                // best-effort log to stderr
                                warn!(%addr, error = %err, "client task exited with error");
                            }
                        });
                    }
                    _ = shutdown_rx.recv() => {
                        // graceful exit
                        break;
                    }
                }
            }
        }
    });

    if join_handle.is_finished() {
        return Err(ServerError::TaskStart);
    }

    Ok(ServerHandle {
        shutdown_tx,
        join_handle,
        registry,
    })
}

#[instrument(skip(stream, registry), fields(%addr))]
async fn handle_client(
    stream: TcpStream,
    addr: SocketAddr,
    registry: SharedRegistry,
) -> Result<(), ServerError> {
    let (reader, writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let mut writer = BufWriter::new(writer);

    let mut buf = String::new();
    let mut state = ClientState::default();
    let (tx, mut rx) = mpsc::channel::<OutboundRequest>(32);
    let mut next_id: u64 = 1;
    let mut pending: HashMap<u64, oneshot::Sender<InboundResponse>> = HashMap::new();

    loop {
        tokio::select! {
            res = reader.read_line(&mut buf) => {
                let n = res?;
                if n == 0 {
                    // connection closed
                    if let Some(uuid) = state.uuid {
                        let mut lock = registry.lock().await;
                        lock.clients.remove(&uuid);
                    }
                    info!(%addr, "connection closed");
                    break;
                }
                while buf.ends_with(['\r', '\n']) {
                    buf.pop();
                }
                trace!(%addr, raw = buf.as_str(), "received line from client");
                let parsed: Result<ClientMessage, _> = serde_json::from_str(&buf);
                buf.clear();
                let msg = match parsed {
                    Ok(m) => m,
                    Err(err) => {
                        warn!(%addr, error = %err, "invalid json from client");
                        continue;
                    }
                };
                match msg {
                    ClientMessage::Register { uuid } => {
                        state.uuid = Some(uuid);
                        state.registered = true;
                        let mut lock = registry.lock().await;
                        lock.clients.insert(uuid, ClientConnection { addr, tx: tx.clone() });
                        info!(%addr, %uuid, "client registered");
                        send_json(&mut writer, &ServerMessage::Registered { ok: true }).await?;
                    }
                    _ if !state.registered => {
                        warn!(%addr, "client not registered yet; ignoring message");
                    }
                    ClientMessage::Ack { id, ok } => {
                        trace!(%addr, %id, %ok, "received ACK/NACK");
                        if let Some(waiter) = pending.remove(&id) {
                            let _ = if ok { waiter.send(InboundResponse::Ack) } else { waiter.send(InboundResponse::Error("nack".into())) };
                        }
                    }
                    ClientMessage::Value { id, value } => {
                        trace!(%addr, %id, value = %value, "received VALUE");
                        if let Some(waiter) = pending.remove(&id) {
                            let _ = waiter.send(InboundResponse::Value(value));
                        }
                    }
                    ClientMessage::Error { id, message } => {
                        warn!(%addr, ?id, message = %message, "received ERROR from client");
                        if let Some(id) = id {
                            if let Some(waiter) = pending.remove(&id) {
                                let _ = waiter.send(InboundResponse::Error(message));
                            }
                        } else {
                            warn!(%addr, message = %message, "client error without id");
                        }
                    }
                }
            }
            maybe_req = rx.recv() => {
                let Some(req) = maybe_req else {
                    // channel closed
                    debug!(%addr, "outbound channel closed");
                    break;
                };
                if !state.registered {
                    match req {
                        OutboundRequest::SetValue { resp, .. } |
                        OutboundRequest::GetValue { resp } |
                        OutboundRequest::Calibrate { resp } => {
                            let _ = resp.send(InboundResponse::Error("not_registered".into()));
                        }
                    }
                    warn!(%addr, "dropping outbound request because client is not registered");
                    continue;
                }
                let id = next_id;
                next_id = next_id.wrapping_add(1).max(1);
                match req {
                    OutboundRequest::SetValue { value, resp } => {
                        pending.insert(id, resp);
                        trace!(%addr, %id, value = %value, "sending SET_VALUE");
                        send_json(&mut writer, &ServerMessage::SetValue { id, value }).await?;
                    }
                    OutboundRequest::GetValue { resp } => {
                        pending.insert(id, resp);
                        trace!(%addr, %id, "sending GET_VALUE");
                        send_json(&mut writer, &ServerMessage::GetValue { id }).await?;
                    }
                    OutboundRequest::Calibrate { resp } => {
                        pending.insert(id, resp);
                        trace!(%addr, %id, "sending CALIBRATE");
                        send_json(&mut writer, &ServerMessage::Calibrate { id }).await?;
                    }
                }
            }
        }
    }

    Ok(())
}

#[instrument(skip(writer), fields(message=?msg))]
async fn send_json(
    writer: &mut BufWriter<tokio::net::tcp::OwnedWriteHalf>,
    msg: &ServerMessage,
) -> Result<(), ServerError> {
    let line = serde_json::to_string(msg)?;
    trace!(payload = line.as_str(), "writing json line to socket");
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

// Helper to demonstrate how easy it is to add a new command:
// 1) Add a new variant to `ClientMessage`
// 2) Handle it in the `match` inside `handle_client`
// 3) If needed, add a new response variant to `ServerMessage`
