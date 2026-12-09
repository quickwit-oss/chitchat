use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Context;
use async_trait::async_trait;
use chitchat::transport::{Socket, Transport, UdpSocket};
use chitchat::{
    Chitchat, ChitchatConfig, ChitchatId, FailureDetectorConfig, ProtocolVersion, spawn_chitchat,
};
use chitchat_test::{ApiResponse, SetKeyValueResponse};
use cool_id_generator::Size;
use poem::listener::{Listener, TcpListener};
use poem::{Route, Server};
use poem_openapi::param::Query;
use poem_openapi::payload::{Json, PlainText};
use poem_openapi::{OpenApi, OpenApiService};
use structopt::StructOpt;
use tokio::sync::Mutex;

struct Api {
    chitchat: Arc<Mutex<Chitchat>>,
}

#[OpenApi]
impl Api {
    /// Chitchat state
    #[oai(path = "/", method = "get")]
    async fn index(&self) -> PlainText<String> {
        let chitchat_guard = self.chitchat.lock().await;
        let response = ApiResponse {
            cluster_id: chitchat_guard.cluster_id().to_string(),
            cluster_state: chitchat_guard.state_snapshot(),
            live_nodes: chitchat_guard.live_nodes().cloned().collect::<Vec<_>>(),
            dead_nodes: chitchat_guard.dead_nodes().cloned().collect::<Vec<_>>(),
        };
        PlainText(serde_json::to_string_pretty(&response).unwrap())
    }

    /// Sets a key-value pair on this node (without validation).
    #[oai(path = "/set_kv/", method = "get")]
    async fn set_kv(&self, key: Query<String>, value: Query<String>) -> Json<serde_json::Value> {
        let mut chitchat_guard = self.chitchat.lock().await;

        let cc_state = chitchat_guard.self_node_state();
        cc_state.set(key.as_str(), value.as_str());

        Json(serde_json::to_value(&SetKeyValueResponse { status: true }).unwrap())
    }

    /// Marks a key for deletion on this node (without validation).
    #[oai(path = "/mark_for_deletion/", method = "get")]
    async fn mark_for_deletion(&self, key: Query<String>) -> Json<serde_json::Value> {
        let mut chitchat_guard = self.chitchat.lock().await;

        let cc_state = chitchat_guard.self_node_state();
        cc_state.delete(key.as_str());
        Json(serde_json::to_value(&SetKeyValueResponse { status: true }).unwrap())
    }
}

#[derive(Debug, StructOpt)]
#[structopt(name = "chitchat", about = "Chitchat test server.")]
struct Opt {
    /// Defines the socket addr on which we should listen to.
    #[structopt(long = "listen_addr", default_value = "127.0.0.1:10000")]
    listen_addr: SocketAddr,
    /// Defines the socket address (host:port) other servers should use to
    /// reach this server.
    ///
    /// It defaults to the listen address, but this is only valid
    /// when all server are running on the same server.
    #[structopt(long = "public_addr")]
    public_addr: Option<SocketAddr>,

    /// Node ID. Must be unique. If None, the node ID will be generated from
    /// the public_addr and a random suffix.
    #[structopt(long = "node_id")]
    node_id: Option<String>,

    #[structopt(long = "seed")]
    seeds: Vec<String>,

    #[structopt(long = "interval_ms", default_value = "500")]
    interval: u64,
}

/// A transport that hands out the gossip socket bound by `main`.
///
/// Binding the socket before starting chitchat makes the port the OS picked
/// for `--listen_addr 127.0.0.1:0` known here, so that it can be advertised
/// to peers and printed for the test that started this process.
struct PreboundTransport(Mutex<Option<UdpSocket>>);

#[async_trait]
impl Transport for PreboundTransport {
    async fn open(&self, _listen_addr: SocketAddr) -> anyhow::Result<Box<dyn Socket>> {
        self.0
            .lock()
            .await
            .take()
            .context("the gossip socket has already been handed out")
            .map(|socket| Box::new(socket) as Box<dyn Socket>)
    }
}

fn generate_server_id(public_addr: SocketAddr) -> String {
    let cool_id = cool_id_generator::get_id(Size::Medium);
    format!("server:{public_addr}-{cool_id}")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let opt = Opt::from_args();
    let gossip_socket = UdpSocket::open(opt.listen_addr).await?;
    let listen_addr = gossip_socket.local_addr()?;
    let public_addr = opt.public_addr.unwrap_or(listen_addr);
    let node_id = opt
        .node_id
        .unwrap_or_else(|| generate_server_id(public_addr));
    let generation = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let chitchat_id = ChitchatId::new(node_id, generation, public_addr);
    let config = ChitchatConfig {
        cluster_id: "testing".to_string(),
        extra_cluster_ids: Default::default(),
        chitchat_id,
        gossip_interval: Duration::from_millis(opt.interval),
        listen_addr,
        seed_nodes: opt.seeds.clone(),
        failure_detector_config: FailureDetectorConfig {
            dead_node_grace_period: Duration::from_secs(10),
            ..FailureDetectorConfig::default()
        },
        marked_for_deletion_grace_period: Duration::from_secs(60),
        catchup_callback: None,
        extra_liveness_predicate: None,
        protocol_version: ProtocolVersion::V1,
    };
    let transport = PreboundTransport(Mutex::new(Some(gossip_socket)));
    let chitchat_handler = spawn_chitchat(config, Vec::new(), &transport).await?;
    let chitchat = chitchat_handler.chitchat();
    let api = Api { chitchat };
    let api_service =
        OpenApiService::new(api, "Hello World", "1.0").server(format!("http://{listen_addr}/"));
    let docs = api_service.swagger_ui();
    let app = Route::new().nest("/", api_service).nest("/docs", docs);
    let acceptor = TcpListener::bind(listen_addr).into_acceptor().await?;
    // Both sockets are bound at this point, so the address can be relied upon.
    println!("READY {listen_addr}");
    Server::new_with_acceptor(acceptor).run(app).await?;
    Ok(())
}
