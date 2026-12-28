// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Prometheus / `OpenMetrics` `/metrics` HTTP exporter for uWSGI stats and drain state.
//!
//! Built on `prometheus-client` and `axum`, reusing [`uwsgi_stats_client::Client`]
//! and [`uwsgi_stats_protocol::Snapshot`] directly.

mod metrics;
mod server;

pub use metrics::{render_prometheus, MetricsState, CONTENT_TYPE_OPENMETRICS};
pub use server::{Error, Server};
