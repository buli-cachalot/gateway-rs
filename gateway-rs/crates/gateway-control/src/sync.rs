use crate::db::PgConfigRepository;
use gateway_core::GatewayRuntime;
use sqlx::postgres::PgListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub struct ConfigSyncManager {
    repo: Arc<PgConfigRepository>,
    runtime: Arc<GatewayRuntime>,
    version_counter: AtomicU64,
}

impl ConfigSyncManager {
    pub fn new(repo: Arc<PgConfigRepository>, runtime: Arc<GatewayRuntime>) -> Self {
        Self {
            repo,
            runtime,
            version_counter: AtomicU64::new(0),
        }
    }

    pub async fn reload_now(&self) -> anyhow::Result<u64> {
        let active_replicas = self.runtime.snapshot.load().active_replicas;
        let version = self.version_counter.fetch_add(1, Ordering::AcqRel) + 1;
        let snapshot = self.repo.load_snapshot(version, active_replicas).await?;
        let route_count = snapshot.routes.len();
        let upstream_count = snapshot.upstreams.len();
        self.runtime.apply_snapshot(snapshot);
        tracing::info!(
            version,
            route_count,
            upstream_count,
            active_replicas,
            "applied gateway configuration snapshot"
        );
        Ok(version)
    }

    pub fn spawn_sync_tasks(
        self: Arc<Self>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Vec<JoinHandle<()>> {
        let listener_handle = self.clone().spawn_pg_listener(shutdown_rx.clone());
        let heartbeat_handle = self.spawn_heartbeat(shutdown_rx);
        vec![listener_handle, heartbeat_handle]
    }

    fn spawn_pg_listener(
        self: Arc<Self>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                if *shutdown_rx.borrow() {
                    break;
                }
                match PgListener::connect_with(self.repo.pool()).await {
                    Ok(mut listener) => {
                        if let Err(err) = listener.listen("gateway_config_changed").await {
                            tracing::error!(error = %err, "failed to LISTEN on gateway_config_changed");
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            continue;
                        }
                        tracing::info!("listening for PostgreSQL config notifications");

                        loop {
                            tokio::select! {
                                msg = listener.recv() => {
                                    match msg {
                                        Ok(notification) => {
                                            tracing::info!(
                                                payload = notification.payload(),
                                                "received config change notification"
                                            );
                                            if let Err(err) = self.reload_now().await {
                                                tracing::error!(error = %err, "failed reloading snapshot after notification");
                                            }
                                        }
                                        Err(err) => {
                                            tracing::warn!(error = %err, "PgListener disconnected, reconnecting");
                                            break;
                                        }
                                    }
                                }
                                _ = shutdown_rx.changed() => {
                                    if *shutdown_rx.borrow() {
                                        tracing::info!("config listener shutting down");
                                        return;
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to connect PgListener, retrying in 2s");
                    }
                }

                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        })
    }

    fn spawn_heartbeat(self: Arc<Self>, mut shutdown_rx: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut tick_count: u64 = 0;

            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            tracing::info!("heartbeat task shutting down");
                            break;
                        }
                    }
                }

                tick_count += 1;
                match self.repo.upsert_heartbeat(&self.runtime.instance_id).await {
                    Ok(active_replicas) => {
                        let current = self.runtime.snapshot.load_full();
                        if current.active_replicas != active_replicas {
                            tracing::info!(
                                old_replicas = current.active_replicas,
                                new_replicas = active_replicas,
                                "cluster replica count changed; updating rate limiter scaling"
                            );
                            self.runtime
                                .apply_snapshot(current.with_active_replicas(active_replicas));
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed updating gateway instance heartbeat");
                    }
                }

                if tick_count.is_multiple_of(6)
                    && let Err(err) = self.reload_now().await
                {
                    tracing::warn!(error = %err, "periodic safety config reload failed");
                }
            }
        })
    }
}
