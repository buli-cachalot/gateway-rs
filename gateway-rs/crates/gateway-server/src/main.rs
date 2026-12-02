use gateway_control::api::ControlState;
use gateway_control::{ConfigSyncManager, PgConfigRepository, serve_control_plane};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
use gateway_core::{GatewayConfigSnapshot, GatewayRuntime};
use gateway_proxy::{serve_data_plane, spawn_health_checker};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

struct AppConfig {
    instance_id: String,
    data_plane_addr: SocketAddr,
    control_plane_addr: SocketAddr,
    database_url: String,
    seed_demo_data: bool,
    demo_upstream_nodes: Vec<String>,
    json_logs: bool,
}

impl AppConfig {
    fn from_env() -> anyhow::Result<Self> {
        let instance_id = std::env::var("INSTANCE_ID")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::env::var("HOSTNAME")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| format!("gateway-{}", &Uuid::new_v4().simple().to_string()[..8]));

        let data_plane_addr: SocketAddr = std::env::var("DATA_PLANE_ADDR")
            .unwrap_or_else(|_| "0.0.0.0:8080".to_string())
            .parse()?;

        let control_plane_addr: SocketAddr = std::env::var("CONTROL_PLANE_ADDR")
            .unwrap_or_else(|_| "0.0.0.0:8081".to_string())
            .parse()?;

        let database_url = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://gateway:gateway@localhost:5432/gateway".to_string());

        let seed_demo_data = std::env::var("SEED_DEMO_DATA")
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(true);

        let demo_upstream_nodes = std::env::var("DEMO_UPSTREAM_NODES")
            .unwrap_or_else(|_| {
                "http://127.0.0.1:9001,http://127.0.0.1:9002,http://127.0.0.1:9003".to_string()
            })
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        let json_logs = std::env::var("LOG_FORMAT")
            .map(|v| v.eq_ignore_ascii_case("json"))
            .unwrap_or(false);

        Ok(Self {
            instance_id,
            data_plane_addr,
            control_plane_addr,
            database_url,
            seed_demo_data,
            demo_upstream_nodes,
            json_logs,
        })
    }
}

fn init_tracing(json_logs: bool) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if json_logs {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
}

async fn connect_with_retry(database_url: &str) -> anyhow::Result<PgConfigRepository> {
    let mut last_err = None;
    for attempt in 1..=15 {
        match PgConfigRepository::connect(database_url).await {
            Ok(repo) => return Ok(repo),
            Err(err) => {
                tracing::warn!(
                    attempt,
                    error = %err,
                    "PostgreSQL not ready yet, retrying in 2s"
                );
                last_err = Some(err);
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
    Err(anyhow::anyhow!(
        "failed to connect to PostgreSQL after 15 attempts: {:?}",
        last_err
    ))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = AppConfig::from_env()?;
    init_tracing(cfg.json_logs);

    tracing::info!(
        instance_id = %cfg.instance_id,
        data_plane = %cfg.data_plane_addr,
        control_plane = %cfg.control_plane_addr,
        "starting API gateway"
    );

    let repo = Arc::new(connect_with_retry(&cfg.database_url).await?);
    repo.run_migrations().await?;

    if cfg.seed_demo_data {
        repo.seed_demo_if_empty(&cfg.demo_upstream_nodes).await?;
    }

    let active_replicas = repo.upsert_heartbeat(&cfg.instance_id).await?;
    let initial_snapshot: GatewayConfigSnapshot = repo.load_snapshot(1, active_replicas).await?;

    let runtime = Arc::new(GatewayRuntime::new(&cfg.instance_id, initial_snapshot));
    let sync = Arc::new(ConfigSyncManager::new(repo.clone(), runtime.clone()));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let hc_handle = spawn_health_checker(runtime.clone(), shutdown_rx.clone());
    let sync_handles = sync.clone().spawn_sync_tasks(shutdown_rx.clone());

    let dp_runtime = runtime.clone();
    let dp_shutdown = shutdown_rx.clone();
    let dp_addr = cfg.data_plane_addr;
    let dp_handle =
        tokio::spawn(async move { serve_data_plane(dp_addr, dp_runtime, dp_shutdown).await });

    let cp_state = ControlState {
        runtime: runtime.clone(),
        repo,
        sync,
    };
    let cp_shutdown = shutdown_rx.clone();
    let cp_addr = cfg.control_plane_addr;
    let cp_handle =
        tokio::spawn(async move { serve_control_plane(cp_addr, cp_state, cp_shutdown).await });

    runtime.set_ready(true);
    tracing::info!("API gateway is ready");

    shutdown_signal().await;
    tracing::info!("shutdown signal received, draining connections");
    runtime.set_ready(false);
    let _ = shutdown_tx.send(true);

    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        let _ = dp_handle.await;
        let _ = cp_handle.await;
        let _ = hc_handle.await;
        for handle in sync_handles {
            let _ = handle.await;
        }
    })
    .await;

    tracing::info!("API gateway stopped cleanly");
    Ok(())
}
