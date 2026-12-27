// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::{debug, info, warn};
use uwsgi_stats_client::Client;

use crate::MetricsState;

const MAX_REQUEST_BYTES: usize = 8 * 1024;
const MAX_CONCURRENT_CONNECTIONS: usize = 32;
const IO_TIMEOUT: Duration = Duration::from_secs(2);
const CONTENT_TYPE_PROMETHEUS: &str = "text/plain; version=0.0.4; charset=utf-8";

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

/// Handle to a running Prometheus `/metrics` HTTP/1.1 server.
#[derive(Debug)]
pub struct Server {
    local_addr: SocketAddr,
    state: Arc<MetricsState>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl Server {
    /// Bind `addr` and start serving Prometheus `/metrics` in a background Tokio task.
    ///
    /// Each scrape queries `stats_client` on demand without blocking the drain loop.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Bind`] if `addr` cannot be bound or [`Error::LocalAddr`] if
    /// the bound socket address cannot be queried.
    pub async fn start(addr: SocketAddr, stats_client: Client) -> Result<Self, Error> {
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|source| Error::Bind { addr, source })?;
        let local_addr = listener.local_addr().map_err(Error::LocalAddr)?;
        let state = Arc::new(MetricsState::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        info!(addr = %local_addr, "started Prometheus /metrics exporter");

        let task_state = Arc::clone(&state);
        let task = tokio::spawn(accept_loop(listener, task_state, stats_client, shutdown_rx));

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

    /// Signal the accept loop to stop accepting new connections and wait for it to exit.
    ///
    /// In-flight scrape tasks run independently and do not block supervisor shutdown.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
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

async fn accept_loop(
    listener: TcpListener,
    state: Arc<MetricsState>,
    stats_client: Client,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));

    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        warn!(error = %err, "metrics listener accept failed");
                        continue;
                    }
                };

                let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                    debug!(%peer, "dropping metrics connection: concurrency limit reached");
                    tokio::spawn(async move {
                        let _ = write_response(
                            stream,
                            "503 Service Unavailable",
                            "text/plain; charset=utf-8",
                            &[],
                            b"busy\n",
                            false,
                        )
                        .await;
                    });
                    continue;
                };

                let conn_state = Arc::clone(&state);
                let conn_client = stats_client.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    handle_connection(stream, &conn_state, &conn_client).await;
                });
            }
        }
    }

    debug!("Prometheus /metrics listener stopped");
}

async fn handle_connection(mut stream: TcpStream, state: &MetricsState, stats_client: &Client) {
    let Ok(Ok(Some((method, path)))) = timeout(IO_TIMEOUT, read_request_line(&mut stream)).await
    else {
        return;
    };

    if path != "/metrics" {
        let _ = write_response(
            stream,
            "404 Not Found",
            "text/plain; charset=utf-8",
            &[],
            b"not found\n",
            method != "HEAD",
        )
        .await;
        return;
    }

    if method != "GET" && method != "HEAD" {
        let _ = write_response(
            stream,
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            &[("Allow", "GET, HEAD")],
            b"method not allowed\n",
            true,
        )
        .await;
        return;
    }

    let body = match stats_client.fetch().await {
        Ok(snapshot) => state.record_success_and_render(&snapshot),
        Err(err) => {
            debug!(error = %err, "uWSGI stats scrape failed for /metrics");
            state.record_error_and_render()
        }
    };

    let _ = write_response(
        stream,
        "200 OK",
        CONTENT_TYPE_PROMETHEUS,
        &[],
        body.as_bytes(),
        method == "GET",
    )
    .await;
}

async fn read_request_line(stream: &mut TcpStream) -> std::io::Result<Option<(String, String)>> {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];

    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        let remaining = MAX_REQUEST_BYTES.saturating_sub(buf.len());
        buf.extend_from_slice(&chunk[..n.min(remaining)]);
        if contains_header_end(&buf) || buf.len() >= MAX_REQUEST_BYTES {
            break;
        }
    }

    let Some(line_end) = buf.windows(1).position(|w| w == b"\n") else {
        return Ok(None);
    };
    let line = std::str::from_utf8(&buf[..line_end])
        .ok()
        .map(|s| s.trim_end_matches('\r'));
    let Some(line) = line else {
        return Ok(None);
    };

    let mut parts = line.split_whitespace();
    let (Some(method), Some(target), Some(_version)) = (parts.next(), parts.next(), parts.next())
    else {
        return Ok(None);
    };
    let path = target.split('?').next().unwrap_or(target);
    Ok(Some((method.to_owned(), path.to_owned())))
}

fn contains_header_end(buf: &[u8]) -> bool {
    buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.windows(2).any(|w| w == b"\n\n")
}

async fn write_response(
    mut stream: TcpStream,
    status: &str,
    content_type: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
    send_body: bool,
) -> std::io::Result<()> {
    let mut header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in extra_headers {
        header.push_str(name);
        header.push_str(": ");
        header.push_str(value);
        header.push_str("\r\n");
    }
    header.push_str("\r\n");

    timeout(IO_TIMEOUT, async {
        stream.write_all(header.as_bytes()).await?;
        if send_body {
            stream.write_all(body).await?;
        }
        stream.flush().await
    })
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "metrics write timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use uwsgi_stats_client::Endpoint;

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

        let get = raw_http(addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(get.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(get.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"));
        assert!(get.contains("uwsgi_worker_utilization_ratio 0.5\n"));
        assert!(get.contains("uwsgi_requests_total 15\n"));

        let query = raw_http(
            addr,
            "GET /metrics?foo=1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await;
        assert!(query.starts_with("HTTP/1.1 200 OK\r\n"));

        let head = raw_http(addr, "HEAD /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(head.ends_with("\r\n\r\n"));

        let not_found = raw_http(addr, "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(not_found.starts_with("HTTP/1.1 404 Not Found\r\n"));

        let not_allowed = raw_http(addr, "POST /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(not_allowed.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
        assert!(not_allowed.contains("Allow: GET, HEAD\r\n"));

        server.shutdown().await;
        stats_task.abort();
    }
}
