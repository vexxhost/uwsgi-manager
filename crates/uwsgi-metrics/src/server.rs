// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::{debug, info, warn};
use uwsgi_stats_client::Client;

use crate::{MetricsState, CONTENT_TYPE_OPENMETRICS};

const MAX_CONCURRENT_CONNECTIONS: usize = 32;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(1);

#[derive(Clone)]
struct AppState {
    metrics: Arc<MetricsState>,
    stats_client: Client,
}

/// Errors returned when starting the metrics HTTP server.
#[derive(Debug, Error)]
pub enum Error {
    #[error("failed to bind metrics endpoint on {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to read local address of metrics listener: {0}")]
    LocalAddr(#[source] std::io::Error),
}

/// Handle to a running `OpenMetrics` / Prometheus `/metrics` HTTP server backed by `axum`.
#[derive(Debug)]
pub struct Server {
    local_addr: SocketAddr,
    state: Arc<MetricsState>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl Server {
    /// Bind `addr` and start serving `/metrics` via `axum` / `hyper` in a background Tokio task.
    ///
    /// Enforces a pre-parse concurrency limit and HTTP header read timeout to prevent slowloris
    /// file-descriptor exhaustion. Each scrape queries `stats_client` on demand without blocking
    /// the drain loop.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Bind`] if `addr` cannot be bound or [`Error::LocalAddr`] if
    /// the bound socket address cannot be queried.
    pub async fn start(addr: SocketAddr, stats_client: Client) -> Result<Self, Error> {
        Self::start_with_limits(
            addr,
            stats_client,
            MAX_CONCURRENT_CONNECTIONS,
            HEADER_READ_TIMEOUT,
        )
        .await
    }

    async fn start_with_limits(
        addr: SocketAddr,
        stats_client: Client,
        max_connections: usize,
        header_read_timeout: Duration,
    ) -> Result<Self, Error> {
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|source| Error::Bind { addr, source })?;
        let local_addr = listener.local_addr().map_err(Error::LocalAddr)?;
        let state = Arc::new(MetricsState::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let app = Router::new()
            .route("/metrics", get(metrics_handler))
            .with_state(AppState {
                metrics: Arc::clone(&state),
                stats_client,
            });
        let permits = Arc::new(Semaphore::new(max_connections));

        info!(addr = %local_addr, "started Prometheus /metrics exporter");

        let task = tokio::spawn(run_server(
            listener,
            app,
            permits,
            header_read_timeout,
            shutdown_rx,
        ));

        Ok(Self {
            local_addr,
            state,
            shutdown_tx,
            task: Some(task),
        })
    }

    /// Return the actual bound socket address (useful when binding port `0`).
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Return a shared reference to the underlying [`MetricsState`].
    #[must_use]
    pub fn state(&self) -> Arc<MetricsState> {
        Arc::clone(&self.state)
    }

    /// Update the `uwsgi_draining` gauge (`1` while draining, `0` otherwise).
    pub fn set_draining(&self, draining: bool) {
        self.state.set_draining(draining);
    }

    /// Signal the server to stop accepting new connections and exit cleanly.
    ///
    /// Bounds waiting on in-flight scrapes so a stalled stats socket cannot delay
    /// supervisor exit after the supervised child terminates.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(mut task) = self.task.take() {
            if timeout(SHUTDOWN_GRACE, &mut task).await.is_err() {
                task.abort();
                debug!("metrics server graceful shutdown timed out; aborted remaining scrapes");
            }
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn run_server(
    listener: TcpListener,
    app: Router,
    permits: Arc<Semaphore>,
    header_read_timeout: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(header_read_timeout);

    loop {
        let accept = tokio::select! {
            _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
            res = listener.accept() => res,
        };

        let (stream, peer) = match accept {
            Ok(pair) => pair,
            Err(err) => {
                warn!(error = %err, "Prometheus /metrics accept failed");
                continue;
            }
        };

        let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
            debug!(%peer, "metrics server at connection limit; dropping connection");
            drop(stream);
            continue;
        };

        let service = TowerToHyperService::new(app.clone());
        let builder = builder.clone();
        let mut conn_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let conn = builder.serve_connection(TokioIo::new(stream), service);
            tokio::pin!(conn);
            let shutdown = async {
                let _ = conn_shutdown.wait_for(|&stopped| stopped).await;
            };
            tokio::select! {
                res = conn.as_mut() => {
                    if let Err(err) = res {
                        debug!(%peer, error = %err, "Prometheus /metrics connection closed with error");
                    }
                }
                () = shutdown => {
                    conn.as_mut().graceful_shutdown();
                    if let Err(err) = conn.await {
                        debug!(%peer, error = %err, "Prometheus /metrics connection closed during shutdown");
                    }
                }
            }
        });
    }

    debug!("Prometheus /metrics listener stopped");
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    let body = match state.stats_client.fetch().await {
        Ok(snapshot) => state.metrics.record_success_and_render(&snapshot),
        Err(err) => {
            debug!(error = %err, "uWSGI stats scrape failed for /metrics");
            state.metrics.record_error_and_render()
        }
    };

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, CONTENT_TYPE_OPENMETRICS)],
        body,
    )
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use uwsgi_stats_client::Endpoint;

    use super::*;

    async fn raw_http(addr: SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut out = String::new();
        stream.read_to_string(&mut out).await.unwrap();
        out
    }

    #[tokio::test]
    async fn serves_metrics_head_404_and_405() {
        let stats_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stats_addr = stats_listener.local_addr().unwrap();

        let stats_task = tokio::spawn(async move {
            loop {
                let Ok((mut conn, _)) = stats_listener.accept().await else {
                    break;
                };
                let json = r#"{"listen_queue":1,"listen_queue_errors":2,"workers":[{"id":1,"pid":5,"status":"busy","requests":10},{"id":2,"pid":6,"status":"idle","requests":5}]}"#;
                let _ = conn.write_all(json.as_bytes()).await;
            }
        });

        let endpoint: Endpoint = format!("tcp://{stats_addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(1)).unwrap();
        let server = Server::start("127.0.0.1:0".parse().unwrap(), client)
            .await
            .unwrap();
        let addr = server.local_addr();

        let get = raw_http(
            addr,
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(get.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(get.contains(
            "content-type: application/openmetrics-text; version=1.0.0; charset=utf-8\r\n"
        ));
        assert!(get.contains("uwsgi_worker_utilization_ratio 0.5\n"));
        assert!(get.contains("uwsgi_requests_total 15\n"));
        assert!(get.ends_with("# EOF\n"));

        let query = raw_http(
            addr,
            "GET /metrics?foo=1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(query.starts_with("HTTP/1.1 200 OK\r\n"));

        let head = raw_http(
            addr,
            "HEAD /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(head.ends_with("\r\n\r\n"));

        let not_found = raw_http(
            addr,
            "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(not_found.starts_with("HTTP/1.1 404 Not Found\r\n"));

        let not_allowed = raw_http(
            addr,
            "POST /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(not_allowed.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
        assert!(not_allowed.contains("allow: GET,HEAD\r\n"));

        server.shutdown().await;
        stats_task.abort();
    }

    #[tokio::test]
    async fn closes_idle_and_slowloris_connections_after_header_timeout() {
        let endpoint: Endpoint = "tcp://127.0.0.1:1".parse().unwrap();
        let client = Client::new(endpoint, Duration::from_millis(200)).unwrap();
        let server = Server::start_with_limits(
            "127.0.0.1:0".parse().unwrap(),
            client,
            MAX_CONCURRENT_CONNECTIONS,
            Duration::from_millis(150),
        )
        .await
        .unwrap();
        let addr = server.local_addr();

        // Idle TCP connection sends nothing at all.
        let mut idle = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 64];
        let n = timeout(Duration::from_secs(2), idle.read(&mut buf))
            .await
            .expect("idle connection should close on header read timeout")
            .unwrap();
        assert_eq!(n, 0);

        // Partial header connection stalls mid-request.
        let mut slow = TcpStream::connect(addr).await.unwrap();
        slow.write_all(b"GET /metrics HTTP/1.1\r\nHost: loc")
            .await
            .unwrap();
        let n = timeout(Duration::from_secs(2), slow.read(&mut buf))
            .await
            .expect("slowloris connection should close on header read timeout")
            .unwrap();
        assert_eq!(n, 0);

        server.shutdown().await;
    }

    #[tokio::test]
    async fn drops_connections_beyond_max_concurrency_and_recovers() {
        let endpoint: Endpoint = "tcp://127.0.0.1:1".parse().unwrap();
        let client = Client::new(endpoint, Duration::from_millis(200)).unwrap();
        let server = Server::start_with_limits(
            "127.0.0.1:0".parse().unwrap(),
            client,
            2,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let addr = server.local_addr();

        let held1 = TcpStream::connect(addr).await.unwrap();
        let held2 = TcpStream::connect(addr).await.unwrap();
        // Allow the accept loop to acquire both permits before sending the 3rd connection.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut rejected = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 64];
        let n = timeout(Duration::from_secs(1), rejected.read(&mut buf))
            .await
            .expect("connection beyond max_connections should be closed immediately")
            .unwrap();
        assert_eq!(n, 0);

        drop(held1);
        drop(held2);
        tokio::time::sleep(Duration::from_millis(50)).await;

        let resp = raw_http(
            addr,
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));

        server.shutdown().await;
    }
}
