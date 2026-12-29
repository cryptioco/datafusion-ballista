// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Hooks for recording metrics about the Flight SQL frontend.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tonic::Status;

/// Receives events from the frontend. Calls are made inline, so they must not block.
pub trait FlightSqlMetrics: Send + Sync + 'static {
    /// A handshake created a session.
    fn session_opened(&self) {}

    /// A session created by a handshake expired.
    fn session_closed(&self) {}

    /// A request was refused because it had no valid session.
    fn session_rejected(&self, _reason: SessionRejection) {}

    /// A query succeeded, failed or was cancelled.
    fn query_finished(&self, _query: &QueryStats) {}
}

/// Records nothing.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopMetrics;

impl FlightSqlMetrics for NoopMetrics {}

/// Why a request had no valid session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionRejection {
    /// The request carried no bearer token.
    Missing,
    /// The token is unknown or has expired.
    Unknown,
}

/// How a query ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryOutcome {
    /// It ran on the cluster.
    Distributed,
    /// It ran on the scheduler.
    Local,
    /// It could not be planned or run.
    Failed,
    /// The client went away before it finished.
    Cancelled,
}

/// What is known about a query once it has ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryStats {
    /// How the query ended.
    pub outcome: QueryOutcome,
    /// Whether the client asked for, and is allowed, direct fetch.
    pub direct: bool,
    /// Time to plan the query and make its result ready to fetch.
    pub duration: Duration,
    /// Rows in the result, if known.
    pub rows: Option<u64>,
    /// Bytes in the stored result, if known.
    pub bytes: Option<u64>,
}

pub(crate) struct QueryGuard {
    metrics: Arc<dyn FlightSqlMetrics>,
    session_id: String,
    started: Instant,
    stats: QueryStats,
}

impl QueryGuard {
    pub(crate) fn new(
        metrics: Arc<dyn FlightSqlMetrics>,
        session_id: &str,
        direct: bool,
    ) -> Self {
        Self {
            metrics,
            session_id: session_id.to_string(),
            started: Instant::now(),
            stats: QueryStats {
                outcome: QueryOutcome::Cancelled,
                direct,
                duration: Duration::ZERO,
                rows: None,
                bytes: None,
            },
        }
    }

    pub(crate) fn succeeded(
        mut self,
        job_id: Option<&str>,
        rows: Option<u64>,
        bytes: Option<u64>,
    ) {
        self.stats.outcome = match job_id {
            Some(_) => QueryOutcome::Distributed,
            None => QueryOutcome::Local,
        };
        self.stats.rows = rows;
        self.stats.bytes = bytes;
        log::info!(
            "flight-sql: query finished: session={}, job={}, duration={:?}, rows={}, \
             bytes={}, fetch={}",
            self.session_id,
            job_id.unwrap_or("none"),
            self.started.elapsed(),
            or_unknown(rows),
            or_unknown(bytes),
            if self.stats.direct { "direct" } else { "proxy" },
        );
    }

    pub(crate) fn failed(mut self, status: &Status) {
        self.stats.outcome = QueryOutcome::Failed;
        log::warn!(
            "flight-sql: query failed: session={}, duration={:?}, code={:?}: {}",
            self.session_id,
            self.started.elapsed(),
            status.code(),
            status.message(),
        );
    }
}

impl Drop for QueryGuard {
    fn drop(&mut self) {
        self.stats.duration = self.started.elapsed();
        if self.stats.outcome == QueryOutcome::Cancelled {
            log::info!(
                "flight-sql: query cancelled: session={}, duration={:?}",
                self.session_id,
                self.stats.duration,
            );
        }
        self.metrics.query_finished(&self.stats);
    }
}

pub(crate) fn log_failure(request: &str, session_id: Option<&str>, status: &Status) {
    log::warn!(
        "flight-sql: {request} failed: session={}, code={:?}: {}",
        session_id.unwrap_or("none"),
        status.code(),
        status.message(),
    );
}

fn or_unknown(value: Option<u64>) -> String {
    value.map_or_else(|| "unknown".to_string(), |value| value.to_string())
}
