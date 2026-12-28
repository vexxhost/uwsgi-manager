// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::net::{TcpStream, UnixStream};
use tokio::time::timeout;
use uwsgi_stats_protocol::Snapshot;

use crate::Endpoint;

/// Maximum uWSGI stats JSON payload size accepted from HTTP, TCP, or Unix socket endpoints.
const MAX_STATS_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Errors returned while querying a uWSGI stats endpoint.
#[derive(Debug, Error)]
pub enum Error {
    #[error("failed to initialize HTTP client: {0}")]
    HttpClientInit(#[source] reqwest::Error),
    #[error("HTTP request to {endpoint} failed: {source}")]
    Http {
        endpoint: Endpoint,
        #[source]
        source: reqwest::Error,
    },
    #[error("timed out after {timeout:?} querying {endpoint}")]
    Timeout {
        endpoint: Endpoint,
        timeout: Duration,
    },
    #[error("I/O error querying {endpoint}: {source}")]
    Io {
        endpoint: Endpoint,
        #[source]
        source: std::io::Error,
    },
    #[error("uWSGI stats response from {endpoint} exceeded {limit} bytes")]
    ResponseTooLarge { endpoint: Endpoint, limit: usize },
    #[error("failed to decode uWSGI stats JSON from {endpoint}: {source}")]
    Decode {
        endpoint: Endpoint,
        #[source]
        source: serde_json::Error,
    },
}

/// Async client for fetching uWSGI [`Snapshot`]s over HTTP, raw TCP, or Unix sockets.
#[derive(Debug, Clone)]
pub struct Client {
    endpoint: Endpoint,
    timeout: Duration,
    http: reqwest::Client,
}

impl Client {
    /// Create a new client targeting `endpoint` with per-request `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::HttpClientInit`] if the underlying `reqwest::Client` cannot be constructed.
    pub fn new(endpoint: Endpoint, timeout: Duration) -> Result<Self, Error> {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .no_proxy()
            .pool_max_idle_per_host(0)
            .build()
            .map_err(Error::HttpClientInit)?;
        Ok(Self {
            endpoint,
            timeout,
            http,
        })
    }

    /// Return the configured stats [`Endpoint`].
    #[must_use]
    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// Fetch and deserialize the current uWSGI [`Snapshot`].
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] on connection, timeout, HTTP status, I/O, oversized payload,
    /// or JSON decode failure.
    pub async fn fetch(&self) -> Result<Snapshot, Error> {
        match &self.endpoint {
            Endpoint::Http(url) => self.fetch_http(url).await,
            Endpoint::Tcp(addr) => self.fetch_raw(TcpStream::connect(addr)).await,
            Endpoint::Unix(path) => self.fetch_raw(UnixStream::connect(path)).await,
        }
    }

    async fn fetch_http(&self, url: &url::Url) -> Result<Snapshot, Error> {
        let mut resp = self
            .http
            .get(url.clone())
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|source| Error::Http {
                endpoint: self.endpoint.clone(),
                source,
            })?;

        if resp
            .content_length()
            .is_some_and(|len| len > MAX_STATS_RESPONSE_BYTES as u64)
        {
            return Err(Error::ResponseTooLarge {
                endpoint: self.endpoint.clone(),
                limit: MAX_STATS_RESPONSE_BYTES,
            });
        }

        let mut buf = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|source| Error::Http {
            endpoint: self.endpoint.clone(),
            source,
        })? {
            if buf.len().saturating_add(chunk.len()) > MAX_STATS_RESPONSE_BYTES {
                return Err(Error::ResponseTooLarge {
                    endpoint: self.endpoint.clone(),
                    limit: MAX_STATS_RESPONSE_BYTES,
                });
            }
            buf.extend_from_slice(&chunk);
        }

        Snapshot::from_json_slice(&buf).map_err(|source| Error::Decode {
            endpoint: self.endpoint.clone(),
            source,
        })
    }

    async fn fetch_raw<R, F>(&self, connect: F) -> Result<Snapshot, Error>
    where
        R: AsyncRead + Unpin,
        F: Future<Output = std::io::Result<R>>,
    {
        let read_limit = (MAX_STATS_RESPONSE_BYTES as u64).saturating_add(1);
        let bytes = timeout(self.timeout, async {
            let mut stream = connect.await.map_err(|source| Error::Io {
                endpoint: self.endpoint.clone(),
                source,
            })?;
            let mut buf = Vec::new();
            (&mut stream)
                .take(read_limit)
                .read_to_end(&mut buf)
                .await
                .map_err(|source| Error::Io {
                    endpoint: self.endpoint.clone(),
                    source,
                })?;
            if buf.len() > MAX_STATS_RESPONSE_BYTES {
                return Err(Error::ResponseTooLarge {
                    endpoint: self.endpoint.clone(),
                    limit: MAX_STATS_RESPONSE_BYTES,
                });
            }
            Ok(buf)
        })
        .await
        .map_err(|_| Error::Timeout {
            endpoint: self.endpoint.clone(),
            timeout: self.timeout,
        })??;

        Snapshot::from_json_slice(&bytes).map_err(|source| Error::Decode {
            endpoint: self.endpoint.clone(),
            source,
        })
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, UnixListener};

    use super::*;

    const SAMPLE_JSON: &str = r#"{
        "version": "2.0.31",
        "listen_queue": 0,
        "workers": [{"id": 1, "status": "idle", "requests": 42}]
    }"#;

    #[tokio::test]
    async fn fetches_stats_over_http_with_reqwest() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 512];
            let _ = conn.read(&mut req).await.unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{SAMPLE_JSON}",
                SAMPLE_JSON.len()
            );
            conn.write_all(resp.as_bytes()).await.unwrap();
        });

        let endpoint: Endpoint = format!("http://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let snap = client.fetch().await.unwrap();
        server.await.unwrap();

        assert_eq!(snap.version, "2.0.31");
        assert_eq!(snap.total_requests(), 42);
        assert!(snap.is_idle());
    }

    #[tokio::test]
    async fn fetches_raw_stats_over_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            conn.write_all(SAMPLE_JSON.as_bytes()).await.unwrap();
        });

        let endpoint: Endpoint = format!("tcp://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let snap = client.fetch().await.unwrap();
        server.await.unwrap();

        assert_eq!(snap.total_requests(), 42);
    }

    #[tokio::test]
    async fn fetches_raw_stats_over_unix_socket() {
        let sock_path = std::env::temp_dir().join(format!(
            "uwsgi-stats-client-test-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            conn.write_all(SAMPLE_JSON.as_bytes()).await.unwrap();
        });

        let endpoint = Endpoint::Unix(sock_path.clone());
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let snap = client.fetch().await.unwrap();
        server.await.unwrap();
        let _ = std::fs::remove_file(&sock_path);

        assert_eq!(snap.total_requests(), 42);
    }

    #[tokio::test]
    async fn reports_non_2xx_http_status() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 512];
            let _ = conn.read(&mut req).await;
            conn.write_all(
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy",
            )
            .await
            .unwrap();
        });

        let endpoint: Endpoint = format!("http://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let err = client.fetch().await.unwrap_err();
        server.await.unwrap();

        assert!(matches!(
            err,
            Error::Http { source, .. } if source.status() == Some(reqwest::StatusCode::SERVICE_UNAVAILABLE)
        ));
    }

    #[tokio::test]
    async fn reports_malformed_json() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            conn.write_all(b"{not-json").await.unwrap();
        });

        let endpoint: Endpoint = format!("tcp://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let err = client.fetch().await.unwrap_err();
        server.await.unwrap();

        assert!(matches!(err, Error::Decode { .. }));
    }

    #[tokio::test]
    async fn rejects_oversized_raw_tcp_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let payload = vec![b' '; MAX_STATS_RESPONSE_BYTES + 1];
            let _ = conn.write_all(&payload).await;
        });

        let endpoint: Endpoint = format!("tcp://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let err = client.fetch().await.unwrap_err();
        server.await.unwrap();

        assert!(matches!(
            err,
            Error::ResponseTooLarge {
                limit: MAX_STATS_RESPONSE_BYTES,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn rejects_oversized_unix_socket_response() {
        let sock_path = std::env::temp_dir().join(format!(
            "uwsgi-stats-client-oversized-{}.sock",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let payload = vec![b' '; MAX_STATS_RESPONSE_BYTES + 1];
            let _ = conn.write_all(&payload).await;
        });

        let endpoint = Endpoint::Unix(sock_path.clone());
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let err = client.fetch().await.unwrap_err();
        server.await.unwrap();
        let _ = std::fs::remove_file(&sock_path);

        assert!(matches!(
            err,
            Error::ResponseTooLarge {
                limit: MAX_STATS_RESPONSE_BYTES,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn rejects_oversized_http_response_by_content_length() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 512];
            let _ = conn.read(&mut req).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                MAX_STATS_RESPONSE_BYTES + 1
            );
            let _ = conn.write_all(resp.as_bytes()).await;
        });

        let endpoint: Endpoint = format!("http://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let err = client.fetch().await.unwrap_err();
        server.await.unwrap();

        assert!(matches!(
            err,
            Error::ResponseTooLarge {
                limit: MAX_STATS_RESPONSE_BYTES,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn rejects_oversized_http_chunked_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 512];
            let _ = conn.read(&mut req).await;
            let header = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
            let _ = conn.write_all(header.as_bytes()).await;
            let chunk = vec![b' '; 64 * 1024];
            let chunk_header = format!("{:x}\r\n", chunk.len());
            let chunks = (MAX_STATS_RESPONSE_BYTES / chunk.len()) + 1;
            for _ in 0..chunks {
                if conn.write_all(chunk_header.as_bytes()).await.is_err()
                    || conn.write_all(&chunk).await.is_err()
                    || conn.write_all(b"\r\n").await.is_err()
                {
                    break;
                }
            }
            let _ = conn.write_all(b"0\r\n\r\n").await;
        });

        let endpoint: Endpoint = format!("http://{addr}").parse().unwrap();
        let client = Client::new(endpoint, Duration::from_secs(2)).unwrap();
        let err = client.fetch().await.unwrap_err();
        server.await.unwrap();

        assert!(matches!(
            err,
            Error::ResponseTooLarge {
                limit: MAX_STATS_RESPONSE_BYTES,
                ..
            }
        ));
    }
}
