use crate::pipeline::{ObservabilityLayer, PeerAddr, RateLimitLayer, RoutingAuthLayer};
use crate::proxy::ProxyService;
use gateway_core::GatewayRuntime;
use hyper::Request;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ServerBuilder;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tower::{ServiceBuilder, ServiceExt};

pub async fn serve_data_plane(
    addr: SocketAddr,
    runtime: Arc<GatewayRuntime>,
    shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "data plane listening");
    serve_data_plane_listener(listener, runtime, shutdown_rx).await
}

pub async fn serve_data_plane_listener(
    listener: TcpListener,
    runtime: Arc<GatewayRuntime>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let pipeline = ServiceBuilder::new()
        .layer(ObservabilityLayer::new(runtime.clone()))
        .layer(RoutingAuthLayer::new(runtime.clone()))
        .layer(RateLimitLayer::new(runtime.clone()))
        .service(ProxyService::new(runtime));

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                let (stream, peer_addr) = match accept_res {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::error!(error = %err, "data plane accept error");
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let svc = pipeline.clone();
                let mut conn_shutdown = shutdown_rx.clone();

                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let hyper_svc = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                        req.extensions_mut().insert(PeerAddr(peer_addr));
                        let inner = svc.clone();
                        async move {
                            let resp = inner.oneshot(req).await?;
                            Ok::<_, Infallible>(resp)
                        }
                    });

                    let mut builder = ServerBuilder::new(TokioExecutor::new());
                    builder.http1().pipeline_flush(true);
                    let conn = builder.serve_connection(io, hyper_svc);
                    tokio::pin!(conn);

                    tokio::select! {
                        res = &mut conn => {
                            if let Err(err) = res {
                                tracing::debug!(error = %err, "data plane connection closed");
                            }
                        }
                        _ = conn_shutdown.changed() => {
                            if *conn_shutdown.borrow() {
                                conn.as_mut().graceful_shutdown();
                                let _ = conn.await;
                            }
                        }
                    }
                });
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    tracing::info!("data plane shutting down");
                    break;
                }
            }
        }
    }
    Ok(())
}
