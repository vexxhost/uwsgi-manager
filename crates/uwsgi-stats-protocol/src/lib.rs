// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Pure data structures and JSON deserialization for the uWSGI stats protocol.
//!
//! This crate has zero networking or runtime dependencies so it can be reused
//! across synchronous, async, and offline analysis tools.

use serde::Deserialize;

/// Snapshot returned by the uWSGI JSON stats server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Snapshot {
    pub version: String,
    pub listen_queue: u64,
    pub listen_queue_errors: u64,
    pub signal_queue: u64,
    pub load: u64,
    pub pid: u32,
    pub sockets: Vec<Socket>,
    pub workers: Vec<Worker>,
}

/// Per-socket metrics from uWSGI stats.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Socket {
    pub name: String,
    pub proto: String,
    pub queue: u64,
    pub max_queue: u64,
}

/// Per-worker metrics from uWSGI stats.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Worker {
    pub id: u32,
    pub pid: u32,
    pub accepting: u8,
    pub requests: u64,
    pub delta_requests: u64,
    pub exceptions: u64,
    pub status: String,
    pub respawn_count: u64,
    pub cores: Vec<Core>,
}

/// Per-core (thread/async core) metrics inside a uWSGI worker.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Core {
    pub id: u32,
    pub requests: u64,
    pub in_request: u8,
}

impl Worker {
    /// Returns `true` if this worker is actively serving a request.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.status == "busy" || self.cores.iter().any(|core| core.in_request != 0)
    }

    /// Returns `true` if this worker is idle and ready to accept requests.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.status == "idle" && !self.is_busy()
    }
}

impl Snapshot {
    /// Parse a uWSGI stats JSON byte slice into a [`Snapshot`].
    ///
    /// # Errors
    ///
    /// Returns a [`serde_json::Error`] if `bytes` is not valid uWSGI stats JSON.
    pub fn from_json_slice(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }

    /// Sum of requests handled across all workers.
    #[must_use]
    pub fn total_requests(&self) -> u64 {
        self.workers
            .iter()
            .fold(0u64, |acc, worker| acc.saturating_add(worker.requests))
    }

    /// Number of workers currently busy handling a request.
    #[must_use]
    pub fn busy_workers(&self) -> usize {
        self.workers
            .iter()
            .filter(|worker| worker.is_busy())
            .count()
    }

    /// Number of workers currently idle and ready to serve requests.
    #[must_use]
    pub fn idle_workers(&self) -> usize {
        self.workers
            .iter()
            .filter(|worker| worker.is_idle())
            .count()
    }

    /// Ratio of busy workers to total reported workers in `[0.0, 1.0]`.
    ///
    /// Returns `0.0` when no workers are reported.
    #[must_use]
    pub fn worker_utilization_ratio(&self) -> f64 {
        let total = self.workers.len();
        if total == 0 {
            return 0.0;
        }
        let busy = u32::try_from(self.busy_workers()).unwrap_or(u32::MAX);
        let total = u32::try_from(total).unwrap_or(u32::MAX);
        (f64::from(busy) / f64::from(total)).clamp(0.0, 1.0)
    }

    /// Maximum queued connection count across the global listen queue and all sockets.
    #[must_use]
    pub fn pending_queue(&self) -> u64 {
        let max_socket_queue = self.sockets.iter().map(|s| s.queue).max().unwrap_or(0);
        self.listen_queue.max(max_socket_queue)
    }

    /// Returns `true` when no workers are busy and no connections are queued.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.busy_workers() == 0 && self.pending_queue() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Real fixture captured from OpenStack-Helm uWSGI 2.0.31 (`nova-api-osapi`).
    const REAL_UWSGI_2_0_31_JSON: &[u8] = br#"{
        "version":"2.0.31",
        "listen_queue":0,
        "listen_queue_errors":0,
        "signal_queue":0,
        "load":0,
        "pid":1,
        "sockets":[
            {"name":"0.0.0.0:8774","proto":"http","queue":0,"max_queue":1024}
        ],
        "workers":[
            {"id":1,"pid":7,"accepting":1,"requests":1062,"delta_requests":1062,"status":"idle","respawn_count":1,"cores":[{"id":0,"requests":1062,"in_request":0}]},
            {"id":2,"pid":8,"accepting":1,"requests":938,"delta_requests":938,"status":"idle","respawn_count":1,"cores":[{"id":0,"requests":938,"in_request":0}]}
        ]
    }"#;

    #[test]
    fn parses_real_uwsgi_snapshot_idle() {
        let snap = Snapshot::from_json_slice(REAL_UWSGI_2_0_31_JSON).unwrap();
        assert_eq!(snap.version, "2.0.31");
        assert_eq!(snap.total_requests(), 2000);
        assert_eq!(snap.busy_workers(), 0);
        assert_eq!(snap.idle_workers(), 2);
        assert!((snap.worker_utilization_ratio() - 0.0).abs() < f64::EPSILON);
        assert_eq!(snap.pending_queue(), 0);
        assert!(snap.is_idle());
    }

    #[test]
    fn detects_busy_worker_via_status_or_core_in_request() {
        let raw = br#"{
            "listen_queue": 0,
            "workers": [
                {"id": 1, "status": "busy", "requests": 10, "cores": [{"id": 0, "in_request": 0}]},
                {"id": 2, "status": "idle", "requests": 20, "cores": [{"id": 0, "in_request": 1}]}
            ]
        }"#;
        let snap = Snapshot::from_json_slice(raw).unwrap();
        assert_eq!(snap.busy_workers(), 2);
        assert_eq!(snap.idle_workers(), 0);
        assert!((snap.worker_utilization_ratio() - 1.0).abs() < f64::EPSILON);
        assert!(!snap.is_idle());
    }

    #[test]
    fn detects_pending_queue_on_socket_or_global() {
        let raw = br#"{
            "listen_queue": 0,
            "sockets": [{"name": "0.0.0.0:8774", "queue": 3}],
            "workers": [{"id": 1, "status": "idle", "requests": 5}]
        }"#;
        let snap = Snapshot::from_json_slice(raw).unwrap();
        assert_eq!(snap.pending_queue(), 3);
        assert!(!snap.is_idle());
    }

    #[test]
    fn handles_zero_workers_and_partial_json() {
        let snap = Snapshot::from_json_slice(b"{}").unwrap();
        assert_eq!(snap.workers.len(), 0);
        assert_eq!(snap.busy_workers(), 0);
        assert_eq!(snap.idle_workers(), 0);
        assert!((snap.worker_utilization_ratio() - 0.0).abs() < f64::EPSILON);
        assert_eq!(snap.pending_queue(), 0);
        assert_eq!(snap.total_requests(), 0);
        assert!(snap.is_idle());
    }

    #[test]
    fn classifies_all_uwsgi_worker_statuses() {
        let raw = br#"{
            "workers": [
                {"id": 1, "status": "busy"},
                {"id": 2, "status": "idle"},
                {"id": 3, "status": "pause"},
                {"id": 4, "status": "cheap"},
                {"id": 5, "status": "sig"},
                {"id": 6, "status": "idle", "cores": [{"id": 0, "in_request": 1}]}
            ]
        }"#;
        let snap = Snapshot::from_json_slice(raw).unwrap();
        assert_eq!(snap.workers.len(), 6);
        assert_eq!(snap.busy_workers(), 2);
        assert_eq!(snap.idle_workers(), 1);
        assert!((snap.worker_utilization_ratio() - (2.0 / 6.0)).abs() < 1e-12);
    }

    #[test]
    fn handles_multiple_sockets_and_large_queue_counters() {
        let raw = format!(
            r#"{{
                "listen_queue": 2,
                "listen_queue_errors": {},
                "sockets": [
                    {{"name": "127.0.0.1:8774", "queue": 5}},
                    {{"name": "[::1]:8775", "queue": {}}}
                ],
                "workers": [
                    {{"id": 1, "status": "idle", "requests": {}}},
                    {{"id": 2, "status": "busy", "requests": {}}}
                ]
            }}"#,
            u64::from(u32::MAX) + 10,
            u64::from(u32::MAX) + 50,
            u64::MAX - 5,
            100,
        );
        let snap = Snapshot::from_json_slice(raw.as_bytes()).unwrap();
        assert_eq!(snap.pending_queue(), u64::from(u32::MAX) + 50);
        assert_eq!(snap.listen_queue_errors, u64::from(u32::MAX) + 10);
        assert_eq!(snap.total_requests(), u64::MAX);
        assert!((snap.worker_utilization_ratio() - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn rejects_malformed_json() {
        assert!(Snapshot::from_json_slice(b"{not-json").is_err());
    }
}
