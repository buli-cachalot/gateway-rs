use bytes::Bytes;
use gateway_core::GatewayRuntime;
use http::Request;
use http_body_util::Empty;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use uuid::Uuid;

pub fn spawn_health_checker(
    runtime: Arc<GatewayRuntime>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        let client: Client<HttpConnector, Empty<Bytes>> =
            Client::builder(TokioExecutor::new()).build(connector);

        let mut last_checked: HashMap<Uuid, Instant> = HashMap::new();
        let mut ticker = tokio::time::interval(Duration::from_millis(500));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        tracing::info!("health checker shutting down");
                        break;
                    }
                }
            }

            let snapshot = runtime.snapshot.load_full();
            let now = Instant::now();
            last_checked.retain(|id, _| snapshot.upstreams.contains_key(id));

            for (upstream_id, bundle) in &snapshot.upstreams {
                let interval = Duration::from_millis(bundle.upstream.health_check_interval_ms.max(200));
                let due = last_checked
                    .get(upstream_id)
                    .map(|prev| now.duration_since(*prev) >= interval)
                    .unwrap_or(true);
                if !due {
                    continue;
                }
                last_checked.insert(*upstream_id, now);

                let upstream = bundle.upstream.clone();
                let nodes = runtime.lb_registry.nodes_for_upstream(*upstream_id);
                for node in nodes {
                    let rt = runtime.clone();
                    let cl = client.clone();
                    let up = upstream.clone();
                    tokio::spawn(async move {
                        let url = format!(
                            "{}{}",
                            node.address.trim_end_matches('/'),
                            up.health_check_path
                        );
                        let timeout = Duration::from_millis(up.health_check_timeout_ms.max(100));
                        let ok = check_single_node(&cl, &url, timeout).await;

                        if let Some(new_health) = rt.lb_registry.record_health_result(
                            up.id,
                            node.node_id,
                            ok,
                            up.healthy_threshold,
                            up.unhealthy_threshold,
                        ) {
                            if new_health {
                                tracing::info!(
                                    upstream = %up.name,
                                    node = %node.address,
                                    "upstream node transitioned to HEALTHY"
                                );
                            } else {
                                tracing::warn!(
                                    upstream = %up.name,
                                    node = %node.address,
                                    "upstream node transitioned to UNHEALTHY"
                                );
                            }
                        }
                    });
                }
            }
        }
    })
}

async fn check_single_node(
    client: &Client<HttpConnector, Empty<Bytes>>,
    url: &str,
    timeout: Duration,
) -> bool {
    let Ok(req) = Request::get(url).body(Empty::<Bytes>::new()) else {
        return false;
    };
    match tokio::time::timeout(timeout, client.request(req)).await {
        Ok(Ok(resp)) => resp.status().is_success(),
        _ => false,
    }
}
