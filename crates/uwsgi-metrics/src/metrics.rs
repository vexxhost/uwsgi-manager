// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;

use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;
use uwsgi_stats_protocol::Snapshot;

/// `OpenMetrics` text exposition `Content-Type` emitted by `prometheus-client`.
pub const CONTENT_TYPE_OPENMETRICS: &str =
    "application/openmetrics-text; version=1.0.0; charset=utf-8";

#[derive(Debug, Clone, Copy)]
struct WorkerBaseline {
    pid: u32,
    respawn_count: u64,
    requests: u64,
}

#[derive(Debug, Default)]
struct CounterState {
    observed: bool,
    requests_total: u64,
    listen_queue_errors_total: u64,
    prev_listen_queue_errors: Option<u64>,
    prev_workers: HashMap<u32, WorkerBaseline>,
}

impl CounterState {
    fn update(&mut self, snapshot: &Snapshot) {
        self.observed = true;

        let errors_delta = match self.prev_listen_queue_errors {
            Some(prev) if snapshot.listen_queue_errors >= prev => {
                snapshot.listen_queue_errors - prev
            }
            _ => snapshot.listen_queue_errors,
        };
        self.prev_listen_queue_errors = Some(snapshot.listen_queue_errors);
        self.listen_queue_errors_total =
            self.listen_queue_errors_total.saturating_add(errors_delta);

        let mut current_workers = HashMap::with_capacity(snapshot.workers.len());
        let mut req_delta = 0u64;
        for worker in &snapshot.workers {
            let baseline = WorkerBaseline {
                pid: worker.pid,
                respawn_count: worker.respawn_count,
                requests: worker.requests,
            };
            let delta = match self.prev_workers.get(&worker.id) {
                Some(prev) => {
                    let pid_changed = prev.pid != 0 && worker.pid != 0 && worker.pid != prev.pid;
                    let respawned = worker.respawn_count != prev.respawn_count;
                    if !pid_changed && !respawned && worker.requests >= prev.requests {
                        worker.requests - prev.requests
                    } else {
                        worker.requests
                    }
                }
                None => worker.requests,
            };
            req_delta = req_delta.saturating_add(delta);
            current_workers.insert(worker.id, baseline);
        }
        self.prev_workers = current_workers;
        self.requests_total = self.requests_total.saturating_add(req_delta);
    }
}

/// Shared runtime state backing the Prometheus / `OpenMetrics` `/metrics` exporter.
///
/// Locks are never held across `.await` boundaries, so slow or stalled uWSGI
/// stats scrapes cannot block drain state updates or other readers.
#[derive(Debug, Default)]
pub struct MetricsState {
    draining: AtomicBool,
    scrape_errors_total: AtomicU64,
    counters: Mutex<CounterState>,
}

impl MetricsState {
    /// Create fresh metrics state with `draining` initialized to `false`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Mark whether graceful draining is currently active (`uwsgi_draining`).
    pub fn set_draining(&self, draining: bool) {
        self.draining.store(draining, Ordering::Release);
    }

    /// Returns whether graceful draining is currently active.
    #[must_use]
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    /// Record a successful stats scrape and render `OpenMetrics` exposition text.
    #[must_use]
    pub fn record_success_and_render(&self, snapshot: &Snapshot) -> String {
        let (requests_total, listen_queue_errors_total) = {
            let mut guard = self
                .counters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.update(snapshot);
            (guard.requests_total, guard.listen_queue_errors_total)
        };

        render_prometheus(
            Some(snapshot),
            Some(requests_total),
            Some(listen_queue_errors_total),
            self.is_draining(),
            true,
            self.scrape_errors_total.load(Ordering::Relaxed),
        )
    }

    /// Record a failed stats scrape and render `OpenMetrics` exposition text.
    ///
    /// Live saturation gauges are omitted when scraping fails so autoscalers
    /// never act on stale capacity values, while previously observed monotonic
    /// counters remain exported to prevent spurious `rate()` resets.
    #[must_use]
    pub fn record_error_and_render(&self) -> String {
        let scrape_errors_total = self.scrape_errors_total.fetch_add(1, Ordering::Relaxed) + 1;
        let (requests_total, listen_queue_errors_total) = {
            let guard = self
                .counters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.observed {
                (
                    Some(guard.requests_total),
                    Some(guard.listen_queue_errors_total),
                )
            } else {
                (None, None)
            }
        };

        render_prometheus(
            None,
            requests_total,
            listen_queue_errors_total,
            self.is_draining(),
            false,
            scrape_errors_total,
        )
    }
}

/// Render uWSGI metrics in `OpenMetrics` text format using `prometheus-client`.
///
/// `prometheus-client` appends `_total` automatically when encoding counters,
/// so counter descriptors are registered without the `_total` suffix to emit
/// `uwsgi_listen_queue_errors_total`, `uwsgi_requests_total`, and
/// `uwsgi_stats_scrape_errors_total`.
#[must_use]
pub fn render_prometheus(
    snapshot: Option<&Snapshot>,
    requests_total: Option<u64>,
    listen_queue_errors_total: Option<u64>,
    draining: bool,
    scrape_success: bool,
    scrape_errors_total: u64,
) -> String {
    let mut registry = Registry::default();

    if let Some(snap) = snapshot {
        let utilization = snap.worker_utilization_ratio();
        let utilization = if utilization.is_finite() {
            utilization
        } else {
            0.0
        };

        let workers_total = Gauge::<u64, AtomicU64>::default();
        workers_total.set(u64::try_from(snap.workers.len()).unwrap_or(u64::MAX));
        registry.register(
            "uwsgi_workers_total",
            "Total number of reported uWSGI workers",
            workers_total,
        );

        let workers_busy = Gauge::<u64, AtomicU64>::default();
        workers_busy.set(u64::try_from(snap.busy_workers()).unwrap_or(u64::MAX));
        registry.register(
            "uwsgi_workers_busy",
            "Number of uWSGI workers currently serving a request",
            workers_busy,
        );

        let workers_idle = Gauge::<u64, AtomicU64>::default();
        workers_idle.set(u64::try_from(snap.idle_workers()).unwrap_or(u64::MAX));
        registry.register(
            "uwsgi_workers_idle",
            "Number of idle uWSGI workers available to accept requests",
            workers_idle,
        );

        let util_gauge = Gauge::<f64, AtomicU64>::default();
        util_gauge.set(utilization);
        registry.register(
            "uwsgi_worker_utilization_ratio",
            "Ratio of busy uWSGI workers to total reported workers (0 to 1)",
            util_gauge,
        );

        let queue_gauge = Gauge::<u64, AtomicU64>::default();
        queue_gauge.set(snap.pending_queue());
        registry.register(
            "uwsgi_listen_queue",
            "Maximum current listen queue depth across uWSGI sockets",
            queue_gauge,
        );
    }

    if let Some(errors) = listen_queue_errors_total {
        registry.register(
            "uwsgi_listen_queue_errors",
            "Monotonic total of uWSGI listen queue errors",
            ConstCounter::new(errors),
        );
    }

    if let Some(requests) = requests_total {
        registry.register(
            "uwsgi_requests",
            "Monotonic total of requests served across uWSGI workers",
            ConstCounter::new(requests),
        );
    }

    let draining_gauge = Gauge::<u64, AtomicU64>::default();
    draining_gauge.set(u64::from(draining));
    registry.register(
        "uwsgi_draining",
        "Whether graceful shutdown draining is active (1 draining, 0 normal)",
        draining_gauge,
    );

    let scrape_success_gauge = Gauge::<u64, AtomicU64>::default();
    scrape_success_gauge.set(u64::from(scrape_success));
    registry.register(
        "uwsgi_stats_scrape_success",
        "Whether the most recent scrape of the uWSGI stats endpoint succeeded (1 success, 0 error)",
        scrape_success_gauge,
    );

    registry.register(
        "uwsgi_stats_scrape_errors",
        "Total number of failed scrapes of the uWSGI stats endpoint",
        ConstCounter::new(scrape_errors_total),
    );

    let mut out = String::with_capacity(1024);
    let _ = encode(&mut out, &registry);
    out
}

#[cfg(test)]
mod tests {
    use uwsgi_stats_protocol::{Socket, Worker};

    use super::*;

    fn sample_snapshot(
        workers: Vec<Worker>,
        listen_queue: u64,
        listen_queue_errors: u64,
    ) -> Snapshot {
        Snapshot {
            listen_queue,
            listen_queue_errors,
            sockets: vec![Socket {
                name: "0.0.0.0:8774".into(),
                queue: listen_queue,
                ..Socket::default()
            }],
            workers,
            ..Snapshot::default()
        }
    }

    #[test]
    fn renders_all_metrics_with_valid_openmetrics_format() {
        let state = MetricsState::new();
        let snap = sample_snapshot(
            vec![
                Worker {
                    id: 1,
                    pid: 10,
                    status: "busy".into(),
                    requests: 120,
                    ..Worker::default()
                },
                Worker {
                    id: 2,
                    pid: 11,
                    status: "idle".into(),
                    requests: 80,
                    ..Worker::default()
                },
            ],
            3,
            7,
        );

        let body = state.record_success_and_render(&snap);
        assert!(body.ends_with("# EOF\n"));
        assert!(body.contains("# TYPE uwsgi_workers_total gauge\nuwsgi_workers_total 2\n"));
        assert!(body.contains("# TYPE uwsgi_workers_busy gauge\nuwsgi_workers_busy 1\n"));
        assert!(body.contains("# TYPE uwsgi_workers_idle gauge\nuwsgi_workers_idle 1\n"));
        assert!(body.contains(
            "# TYPE uwsgi_worker_utilization_ratio gauge\nuwsgi_worker_utilization_ratio 0.5\n"
        ));
        assert!(body.contains("# TYPE uwsgi_listen_queue gauge\nuwsgi_listen_queue 3\n"));
        assert!(body.contains(
            "# TYPE uwsgi_listen_queue_errors counter\nuwsgi_listen_queue_errors_total 7\n"
        ));
        assert!(body.contains("# TYPE uwsgi_requests counter\nuwsgi_requests_total 200\n"));
        assert!(body.contains("# TYPE uwsgi_draining gauge\nuwsgi_draining 0\n"));
        assert!(body
            .contains("# TYPE uwsgi_stats_scrape_success gauge\nuwsgi_stats_scrape_success 1\n"));
        assert!(body.contains(
            "# TYPE uwsgi_stats_scrape_errors counter\nuwsgi_stats_scrape_errors_total 0\n"
        ));
        assert!(!body.contains("_total_total"));
    }

    #[test]
    fn keeps_requests_and_errors_monotonic_across_worker_respawn_and_master_restart() {
        let state = MetricsState::new();

        let s1 = sample_snapshot(
            vec![
                Worker {
                    id: 1,
                    pid: 100,
                    respawn_count: 1,
                    requests: 500,
                    status: "idle".into(),
                    ..Worker::default()
                },
                Worker {
                    id: 2,
                    pid: 101,
                    respawn_count: 1,
                    requests: 400,
                    status: "idle".into(),
                    ..Worker::default()
                },
            ],
            0,
            5,
        );
        let b1 = state.record_success_and_render(&s1);
        assert!(b1.contains("uwsgi_requests_total 900\n"));
        assert!(b1.contains("uwsgi_listen_queue_errors_total 5\n"));

        // Worker 1 respawns (pid changes, requests restart from 0 -> 12).
        // Worker 2 advances by 20. Master listen_queue_errors restarts from 5 -> 2.
        let s2 = sample_snapshot(
            vec![
                Worker {
                    id: 1,
                    pid: 200,
                    respawn_count: 2,
                    requests: 12,
                    status: "busy".into(),
                    ..Worker::default()
                },
                Worker {
                    id: 2,
                    pid: 101,
                    respawn_count: 1,
                    requests: 420,
                    status: "idle".into(),
                    ..Worker::default()
                },
            ],
            1,
            2,
        );
        let b2 = state.record_success_and_render(&s2);
        assert!(b2.contains("uwsgi_requests_total 932\n"));
        assert!(b2.contains("uwsgi_listen_queue_errors_total 7\n"));

        // Same pid and respawn_count, but worker 2 counter dropped below 420 -> reset handled.
        let s3 = sample_snapshot(
            vec![
                Worker {
                    id: 1,
                    pid: 200,
                    respawn_count: 2,
                    requests: 15,
                    status: "idle".into(),
                    ..Worker::default()
                },
                Worker {
                    id: 2,
                    pid: 101,
                    respawn_count: 1,
                    requests: 3,
                    status: "idle".into(),
                    ..Worker::default()
                },
            ],
            0,
            2,
        );
        let b3 = state.record_success_and_render(&s3);
        assert!(b3.contains("uwsgi_requests_total 938\n"));
        assert!(b3.contains("uwsgi_listen_queue_errors_total 7\n"));
    }

    #[test]
    fn detects_respawn_when_new_worker_already_exceeds_previous_requests() {
        let state = MetricsState::new();
        let s1 = sample_snapshot(
            vec![Worker {
                id: 1,
                pid: 10,
                respawn_count: 1,
                requests: 5,
                status: "idle".into(),
                ..Worker::default()
            }],
            0,
            0,
        );
        let _ = state.record_success_and_render(&s1);

        let s2 = sample_snapshot(
            vec![Worker {
                id: 1,
                pid: 11,
                respawn_count: 2,
                requests: 8,
                status: "idle".into(),
                ..Worker::default()
            }],
            0,
            0,
        );
        let b2 = state.record_success_and_render(&s2);
        assert!(b2.contains("uwsgi_requests_total 13\n"));
    }

    #[test]
    fn omits_stale_gauges_on_scrape_error_and_preserves_counters_and_draining() {
        let state = MetricsState::new();
        let before = state.record_error_and_render();
        assert!(!before.contains("uwsgi_workers_total"));
        assert!(!before.contains("uwsgi_requests_total"));
        assert!(before.contains("uwsgi_draining 0\n"));
        assert!(before.contains("uwsgi_stats_scrape_success 0\n"));
        assert!(before.contains("uwsgi_stats_scrape_errors_total 1\n"));

        let snap = sample_snapshot(
            vec![Worker {
                id: 1,
                pid: 10,
                requests: 42,
                status: "busy".into(),
                ..Worker::default()
            }],
            2,
            3,
        );
        let _ = state.record_success_and_render(&snap);

        state.set_draining(true);
        let after = state.record_error_and_render();
        assert!(!after.contains("uwsgi_workers_total"));
        assert!(!after.contains("uwsgi_worker_utilization_ratio"));
        assert!(!after.contains("uwsgi_listen_queue "));
        assert!(after.contains("uwsgi_requests_total 42\n"));
        assert!(after.contains("uwsgi_listen_queue_errors_total 3\n"));
        assert!(after.contains("uwsgi_draining 1\n"));
        assert!(after.contains("uwsgi_stats_scrape_success 0\n"));
        assert!(after.contains("uwsgi_stats_scrape_errors_total 2\n"));
    }
}
