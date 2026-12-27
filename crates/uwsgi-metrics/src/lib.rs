// Copyright (c) 2026 VEXXHOST, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Minimal Prometheus `/metrics` HTTP/1.1 exporter for uWSGI stats and drain state.
//!
//! Reuses [`uwsgi_stats_client::Client`] and [`uwsgi_stats_protocol::Snapshot`]
//! directly with no extra web framework or metrics crate dependencies.

mod metrics;
mod server;

pub use metrics::{render_prometheus, MetricsState};
pub use server::{Error, Server};
