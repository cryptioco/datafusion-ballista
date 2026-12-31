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

//! The Arrow Flight SQL frontend itself.

use std::pin::Pin;
use std::sync::{Arc, Once};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::{Schema, SchemaRef};
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, Any, CommandGetCatalogs, CommandGetDbSchemas,
    CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables, CommandGetXdbcTypeInfo,
    CommandPreparedStatementQuery, CommandStatementQuery, CommandStatementUpdate,
    ProstMessageExt, SqlInfo, TicketStatementQuery,
    metadata::{SqlInfoData, XdbcTypeInfoData},
    server::PeekableFlightDataStream,
};
use arrow_flight::{
    Action, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
    HandshakeResponse, IpcMessage, SchemaAsIpc, Ticket,
};
use ballista_core::error::BallistaError;
use ballista_core::flight_proxy_service::BallistaFlightProxyService;
use ballista_core::planner::scans_only_information_schema;
use ballista_core::serde::protobuf;
use ballista_core::serde::protobuf::{PartitionLocation, PartitionStats};
use ballista_core::serde::scheduler::{Action as BallistaAction, ShuffleFileKind};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::logical_expr::{DdlStatement, LogicalPlan, Statement};
use datafusion::prelude::SessionContext;
use futures::{Stream, TryStreamExt};
use prost::Message;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::auth::{AnonymousAuthenticator, Authenticator};
use crate::backend::{PipelinedOutput, QueryBackend};
use crate::metadata;
use crate::metrics::{
    FlightSqlMetrics, NoopMetrics, QueryGuard, SessionRejection, log_failure,
};
use crate::session::{LocalResult, Prepared, SessionStore};
use crate::ticket::StatementHandle;

/// Session shared by every client that connects without authenticating.
///
/// Anonymous clients cannot be told apart, so they necessarily share catalog
/// state. Configure an [`Authenticator`] to get a session per connection.
pub const ANONYMOUS_SESSION: &str = "flight-sql-anonymous";

/// Request header that selects how a client fetches a query's results.
pub const RESULT_FETCH_HEADER: &str = "x-ballista-result-fetch";

/// Value of [`RESULT_FETCH_HEADER`] that asks for endpoints on the executors.
pub const RESULT_FETCH_DIRECT: &str = "direct";

/// Default idle time after which a session, prepared statement, or unredeemed
/// local result is discarded.
pub const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(30 * 60);

/// How often expired handles are swept.
const REAP_INTERVAL: Duration = Duration::from_secs(60);

type DoGetStream =
    Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;

/// Serves Arrow Flight SQL on behalf of a Ballista cluster.
///
/// Clients send SQL text; the frontend plans it against the session's catalog,
/// submits the plan through a [`QueryBackend`], and hands back one
/// `FlightEndpoint` per output partition. `DoGet` on those tickets is proxied
/// to the executor holding the partition, so clients never need to reach
/// executors themselves, which keeps the frontend usable behind NAT, Docker,
/// and Kubernetes. [`with_direct_fetch`](Self::with_direct_fetch) lets clients
/// that can reach the executors skip the proxy.
pub struct BallistaFlightSqlService<B: QueryBackend> {
    backend: Arc<B>,
    proxy: BallistaFlightProxyService,
    auth: Arc<dyn Authenticator>,
    metrics: Arc<dyn FlightSqlMetrics>,
    store: Arc<SessionStore>,
    direct_fetch: bool,
    allow_copy: bool,
    /// Starts the task that expires idle sessions. It is started on the first
    /// request rather than in [`new`](Self::new), so the service can be built
    /// outside a Tokio runtime.
    reaper: Once,
    sql_info: SqlInfoData,
    xdbc_info: XdbcTypeInfoData,
}

impl<B: QueryBackend> BallistaFlightSqlService<B> {
    /// Builds a frontend over `backend`, using `proxy` to stream partition
    /// data back from executors.
    ///
    /// The service authenticates nobody until an [`Authenticator`] is supplied
    /// via [`with_authenticator`](Self::with_authenticator).
    pub fn new(backend: Arc<B>, proxy: BallistaFlightProxyService) -> Self {
        Self {
            backend,
            proxy,
            auth: Arc::new(AnonymousAuthenticator),
            metrics: Arc::new(NoopMetrics),
            store: Arc::new(SessionStore::new(DEFAULT_SESSION_TTL)),
            direct_fetch: false,
            allow_copy: false,
            reaper: Once::new(),
            sql_info: metadata::sql_info(),
            xdbc_info: metadata::xdbc_type_info(),
        }
    }

    /// Starts the reaper if it is not running yet. Every request passes through
    /// here, and every request is served on a Tokio runtime.
    fn ensure_reaper(&self) {
        self.reaper.call_once(|| {
            let backend = self.backend.clone();
            let metrics = self.metrics.clone();
            self.store.spawn_reaper(REAP_INTERVAL, move |session_id| {
                metrics.session_closed();
                let backend = backend.clone();
                async move {
                    if let Err(e) = backend.close_session(&session_id).await {
                        log::warn!(
                            "flight-sql: failed to close session {session_id}: {e}"
                        );
                    }
                }
            });
        });
    }

    /// Installs an authenticator. Without one, every handshake is accepted and
    /// unauthenticated clients share a single session.
    pub fn with_authenticator(mut self, auth: Arc<dyn Authenticator>) -> Self {
        self.auth = auth;
        self
    }

    /// Installs a receiver for metrics. Call it before serving requests.
    pub fn with_metrics(mut self, metrics: Arc<dyn FlightSqlMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Sets how long a session may sit idle. Call it before serving requests.
    pub fn with_session_ttl(mut self, ttl: Duration) -> Self {
        self.store = Arc::new(SessionStore::new(ttl));
        self
    }

    /// Lets clients that send [`RESULT_FETCH_HEADER`] fetch from executors.
    pub fn with_direct_fetch(mut self, enable: bool) -> Self {
        self.direct_fetch = enable;
        self
    }

    /// Lets clients run `COPY ... TO`, which is refused by default.
    ///
    /// Executors write the files, and a failed `COPY` can leave some behind.
    pub fn with_copy(mut self, enable: bool) -> Self {
        self.allow_copy = enable;
        self
    }

    fn wants_direct_fetch(&self, metadata: &MetadataMap) -> bool {
        self.direct_fetch
            && metadata
                .get(RESULT_FETCH_HEADER)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| {
                    value.trim().eq_ignore_ascii_case(RESULT_FETCH_DIRECT)
                })
    }

    /// True when the service will accept unauthenticated clients, which the
    /// scheduler logs at startup.
    pub fn allows_anonymous(&self) -> bool {
        self.auth.allows_anonymous()
    }

    /// Resolves the Ballista session for a request from its bearer token.
    ///
    /// Every handler calls this, including those that only return static
    /// metadata, so a client without a valid token gets nothing from the
    /// Flight SQL surface. `do_get_fallback` is the one exception; see there.
    fn session_id(&self, metadata: &MetadataMap) -> Result<String, Status> {
        self.ensure_reaper();
        match bearer_token(metadata) {
            Some(token) => self.store.session(&token).ok_or_else(|| {
                self.reject_session(
                    SessionRejection::Unknown,
                    "unknown or expired session token; re-run the Flight handshake",
                )
            }),
            None if self.auth.allows_anonymous() => Ok(ANONYMOUS_SESSION.to_string()),
            None => Err(self.reject_session(
                SessionRejection::Missing,
                "missing bearer token; authenticate with the Flight handshake first",
            )),
        }
    }

    fn reject_session(&self, reason: SessionRejection, message: &str) -> Status {
        let status = Status::unauthenticated(message);
        log_failure("request", None, &status);
        self.metrics.session_rejected(reason);
        status
    }

    fn start_query(&self, session_id: &str, direct: bool) -> QueryGuard {
        QueryGuard::new(self.metrics.clone(), session_id, direct)
    }

    /// Returns the context for `session_id`, building it on first use.
    ///
    /// The cache is what makes a session a session: [`QueryBackend::session`]
    /// may build a fresh `SessionContext` every call, so without it a table
    /// created by one request would be invisible to the next, and every
    /// request would pay for a full DataFusion session to be constructed.
    async fn open_session(
        &self,
        session_id: &str,
    ) -> Result<Arc<SessionContext>, Status> {
        if let Some(ctx) = self.store.context(session_id) {
            return Ok(ctx);
        }

        let ctx = self
            .backend
            .session(session_id)
            .await
            .map_err(|e| Status::internal(format!("failed to open session: {e}")))?;

        Ok(self.store.insert_context(session_id.to_string(), ctx))
    }

    /// Resolves a request to the context it should be planned against.
    async fn context(
        &self,
        metadata: &MetadataMap,
    ) -> Result<Arc<SessionContext>, Status> {
        let session_id = self.session_id(metadata)?;
        self.open_session(&session_id)
            .await
            .inspect_err(|e| log_failure("request", Some(&session_id), e))
    }

    /// Plans `sql` against the session's catalog.
    async fn plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan, Status> {
        ctx.state()
            .create_logical_plan(sql)
            .await
            .map_err(|e| Status::invalid_argument(format!("failed to plan query: {e}")))
    }

    /// Runs a planned statement and describes where to collect its results,
    /// along with the id of the job that produced them, if there was one.
    async fn flight_info_for(
        &self,
        session_id: &str,
        direct: bool,
        ctx: Arc<SessionContext>,
        plan: LogicalPlan,
        descriptor: FlightDescriptor,
        job_name: &str,
    ) -> Result<(FlightInfo, Option<String>), Status> {
        match disposition(&plan, self.allow_copy)? {
            Disposition::Unsupported(reason) => {
                return Err(Status::unimplemented(reason));
            }
            Disposition::RunOnScheduler => {
                let (schema, batches) = execute_locally(&ctx, plan).await?;
                let rows = batches.iter().map(|batch| batch.num_rows() as i64).sum();
                let handle = Uuid::new_v4().to_string();
                self.store.insert_result(
                    handle.clone(),
                    LocalResult {
                        session_id: session_id.to_string(),
                        schema: schema.clone(),
                        batches,
                    },
                );

                let endpoint = Self::endpoint(StatementHandle::Local(handle));
                return build_flight_info(&schema, vec![endpoint], descriptor)
                    .map(|info| (info.with_total_records(rows), None));
            }
            Disposition::Distribute => {}
        }

        let result = self
            .backend
            .execute(job_name, ctx, plan)
            .await
            .map_err(query_failed)?;

        if let Some(pipelined) = &result.pipelined {
            let handle = pipelined_handle(&result.schema, pipelined).map_err(|e| {
                Status::internal(format!("invalid pipelined partition location: {e}"))
            })?;
            log::debug!(
                "flight-sql: pipelined job {} streams {} partition(s) through one endpoint",
                result.job_id,
                pipelined.partitions.len()
            );
            return build_flight_info(
                &result.schema,
                vec![Self::endpoint(handle)],
                descriptor,
            )
            .map(|info| (info, Some(result.job_id)));
        }

        let total_records = total(&result.partitions, |stats| stats.num_rows);
        let total_bytes = total(&result.partitions, |stats| stats.num_bytes);
        let endpoints = result
            .partitions
            .into_iter()
            .map(|location| {
                let mut endpoint = if direct {
                    direct_endpoint(location, self.proxy.use_tls())?
                } else {
                    Self::endpoint(StatementHandle::Partition(partition_ticket(
                        location,
                    )?))
                };
                endpoint.expiration_time =
                    result.expires_at.map(prost_types::Timestamp::from);
                Ok::<_, BallistaError>(endpoint)
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| Status::internal(format!("invalid partition location: {e}")))?;

        log::debug!(
            "flight-sql: job {} produced {} endpoint(s)",
            result.job_id,
            endpoints.len()
        );

        build_flight_info(&result.schema, endpoints, descriptor).map(|info| {
            let info = info
                .with_total_records(total_records)
                .with_total_bytes(total_bytes);
            (info, Some(result.job_id))
        })
    }

    async fn run_update(&self, session_id: &str, sql: &str) -> Result<i64, Status> {
        let ctx = self.open_session(session_id).await?;
        let plan = Self::plan(&ctx, sql).await?;

        match disposition(&plan, self.allow_copy)? {
            Disposition::RunOnScheduler => {}
            Disposition::Unsupported(reason) => {
                return Err(Status::unimplemented(reason));
            }
            Disposition::Distribute => {
                return Err(Status::unimplemented(
                    "Ballista Flight SQL supports DDL and session statements on this \
                     path; the distributed write path is not implemented",
                ));
            }
        }

        execute_locally(&ctx, plan).await?;
        // Only DDL and session statements reach here, and neither reports an
        // affected-row count.
        Ok(0)
    }

    /// Builds the endpoint a client redeems for one slice of the result.
    ///
    /// Endpoints carry no location, which Flight defines as "fetch from the
    /// server that gave you this FlightInfo". That keeps every cluster-internal
    /// address off the wire and lets the frontend work unchanged behind NAT, a
    /// load balancer, or an ingress.
    fn endpoint(handle: StatementHandle) -> FlightEndpoint {
        let ticket = TicketStatementQuery {
            statement_handle: handle.encode().into(),
        };
        FlightEndpoint::new().with_ticket(Ticket {
            ticket: ticket.as_any().encode_to_vec().into(),
        })
    }

    /// Serves a metadata command by round-tripping the command itself as the
    /// ticket, so `DoGet` lands back on the matching handler.
    fn metadata_info<C: ProstMessageExt>(
        command: C,
        schema: SchemaRef,
        descriptor: FlightDescriptor,
    ) -> Result<Response<FlightInfo>, Status> {
        let endpoint = FlightEndpoint::new().with_ticket(Ticket {
            ticket: command.as_any().encode_to_vec().into(),
        });
        build_flight_info(&schema, vec![endpoint], descriptor).map(Response::new)
    }
}

/// What the frontend should do with a planned statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Disposition {
    /// Execute on the scheduler: it mutates session state and produces no data
    /// worth distributing.
    RunOnScheduler,
    /// Submit to the cluster.
    Distribute,
    /// Refuse, with an explanation for the client.
    Unsupported(&'static str),
}

/// Classifies a plan.
///
/// One function rather than two predicates, because the interesting cases are
/// the ones where the answers overlap: `CREATE TABLE AS SELECT` is DDL, and
/// DDL runs on the scheduler, so a caller that asked "is this DDL?" before
/// asking "is this supported?" would silently execute its query on one node.
/// Returning a single verdict makes that ordering impossible to get wrong.
fn disposition(plan: &LogicalPlan, allow_copy: bool) -> Result<Disposition, Status> {
    if let Some(reason) = refusal(plan, allow_copy) {
        return Ok(Disposition::Unsupported(reason));
    }

    Ok(match plan {
        // Other DDL only edits the session catalog, and `SET`-style statements
        // only edit session config; neither has anything to distribute.
        LogicalPlan::Ddl(_) | LogicalPlan::Statement(_) => Disposition::RunOnScheduler,
        // `SHOW ...` and `DESCRIBE` describe the catalog and config held here.
        // There is nothing to distribute, and their physical form cannot be
        // serialized for an executor, so distributing one would hand the
        // client a job that never runs.
        LogicalPlan::Show(_) => Disposition::RunOnScheduler,
        // Anything reading `information_schema` is the same story.
        _ if scans_only_information_schema(plan)
            .map_err(|error| Status::unimplemented(error.to_string()))? =>
        {
            Disposition::RunOnScheduler
        }
        _ => Disposition::Distribute,
    })
}

/// Finds a statement the frontend refuses anywhere in `plan`, subqueries
/// included, so that wrapping one (`EXPLAIN ANALYZE INSERT ...`) does not get
/// it past the check.
fn refusal(plan: &LogicalPlan, allow_copy: bool) -> Option<&'static str> {
    let mut reason = None;
    let _ = plan.apply_with_subqueries(|node| {
        reason = match node {
            LogicalPlan::Dml(_) => Some(
                "Ballista Flight SQL does not support INSERT/UPDATE/DELETE; \
                 the distributed write path is not implemented",
            ),
            LogicalPlan::Copy(_) if !allow_copy => Some(
                "Ballista Flight SQL does not support COPY; \
                 the distributed write path is not implemented",
            ),
            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(_)) => Some(
                "Ballista Flight SQL does not support CREATE TABLE AS SELECT, \
                 because it would execute on the scheduler rather than the cluster; \
                 use CREATE EXTERNAL TABLE over data the executors can read",
            ),
            // DataFusion runs the statement an `EXECUTE` names in place, which
            // here would be on the scheduler.
            LogicalPlan::Statement(Statement::Execute(_)) => Some(
                "Ballista Flight SQL does not support EXECUTE, \
                 because it would execute on the scheduler rather than the cluster; \
                 use a Flight SQL prepared statement instead",
            ),
            _ => None,
        };
        Ok(if reason.is_some() {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    reason
}

async fn execute_locally(
    ctx: &SessionContext,
    plan: LogicalPlan,
) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
    let df = ctx
        .execute_logical_plan(plan)
        .await
        .map_err(|e| Status::internal(format!("failed to execute statement: {e}")))?;
    let planned_schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
    let batches = df
        .collect()
        .await
        .map_err(|e| Status::internal(format!("failed to execute statement: {e}")))?;

    // Prefer the schema the data actually carries; DataFusion's DDL results
    // are empty and their frame schema is not always the same object.
    let schema = batches
        .first()
        .map(|batch| batch.schema())
        .unwrap_or(planned_schema);

    Ok((schema, batches))
}

fn total(partitions: &[PartitionLocation], value: fn(&PartitionStats) -> i64) -> i64 {
    partitions
        .iter()
        .map(|location| {
            location
                .partition_stats
                .as_ref()
                .map(value)
                .filter(|value| *value >= 0)
        })
        .sum::<Option<i64>>()
        .unwrap_or(-1)
}

fn direct_endpoint(
    location: PartitionLocation,
    use_tls: bool,
) -> Result<FlightEndpoint, BallistaError> {
    let scheme = if use_tls { "grpc+tls" } else { "grpc" };
    let uri = location
        .executor_meta
        .as_ref()
        .map(|executor| format!("{scheme}://{}:{}", executor.host, executor.port))
        .ok_or_else(|| {
            BallistaError::Internal(
                "partition location has no executor metadata".to_string(),
            )
        })?;
    Ok(FlightEndpoint::new()
        .with_ticket(Ticket {
            ticket: partition_ticket(location)?.into(),
        })
        .with_location(uri))
}

/// Turns a shuffle partition into the ticket payload the Flight proxy already
/// knows how to redeem.
fn partition_ticket(location: PartitionLocation) -> Result<Vec<u8>, BallistaError> {
    let layout = location.layout();
    let partition_id = location.partition_id.ok_or_else(|| {
        BallistaError::Internal("partition location has no partition id".to_string())
    })?;
    let executor = location.executor_meta.ok_or_else(|| {
        BallistaError::Internal("partition location has no executor metadata".to_string())
    })?;

    let action = BallistaAction::FetchPartition {
        job_id: partition_id.job_id.into(),
        stage_id: partition_id.stage_id as usize,
        partition_id: partition_id.partition_id as usize,
        host: executor.host,
        port: executor.port as u16,
        file_id: location.file_id,
        layout,
        // A Flight client wants the whole partition: the data file, in full.
        file_kind: ShuffleFileKind::Data,
        byte_ranges: vec![],
    };

    let encoded: protobuf::Action = action.try_into()?;
    Ok(encoded.encode_to_vec())
}

/// Turns a pipelined job's final-stage partitions into one handle, which
/// `DoGet` redeems by streaming every partition at once.
fn pipelined_handle(
    schema: &Schema,
    pipelined: &PipelinedOutput,
) -> Result<StatementHandle, BallistaError> {
    let IpcMessage(schema) =
        SchemaAsIpc::new(schema, &IpcWriteOptions::default()).try_into()?;
    let registration_timeout_ms = pipelined.registration_timeout.as_millis() as u64;
    let actions = pipelined
        .partitions
        .iter()
        .map(|location| {
            let partition_id = location.partition_id.as_ref().ok_or_else(|| {
                BallistaError::Internal(
                    "pipelined partition location has no partition id".to_string(),
                )
            })?;
            let executor = location.executor_meta.as_ref().ok_or_else(|| {
                BallistaError::Internal(
                    "pipelined partition location has no executor metadata".to_string(),
                )
            })?;
            let action = BallistaAction::FetchPipelinedPartition {
                job_id: partition_id.job_id.clone().into(),
                stage_id: partition_id.stage_id as usize,
                task_id: location.task_id as usize,
                partition_id: partition_id.partition_id as usize,
                host: executor.host.clone(),
                port: executor.port as u16,
                registration_timeout_ms,
            };
            let encoded: protobuf::Action = action.try_into()?;
            Ok(encoded.encode_to_vec())
        })
        .collect::<Result<Vec<_>, BallistaError>>()?;
    Ok(StatementHandle::Pipelined {
        schema: schema.to_vec(),
        actions,
    })
}

fn build_flight_info(
    schema: &Schema,
    endpoints: Vec<FlightEndpoint>,
    descriptor: FlightDescriptor,
) -> Result<FlightInfo, Status> {
    FlightInfo::new()
        .try_with_schema(schema)
        .map_err(|e| Status::internal(format!("failed to encode result schema: {e}")))
        .map(|info| info.with_descriptor(descriptor).with_endpoints(endpoints))
}

/// Streams a single metadata batch back to the client.
fn one_batch_response(batch: RecordBatch) -> Response<DoGetStream> {
    batch_response(batch.schema(), vec![batch])
}

fn batch_response(schema: SchemaRef, batches: Vec<RecordBatch>) -> Response<DoGetStream> {
    let stream = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(futures::stream::iter(batches.into_iter().map(Ok)))
        .map_err(|e| Status::internal(format!("failed to encode results: {e}")));

    Response::new(Box::pin(stream) as DoGetStream)
}

fn bearer_token(metadata: &MetadataMap) -> Option<String> {
    let value = metadata.get("authorization")?.to_str().ok()?;
    value
        .strip_prefix("Bearer ")
        .or_else(|| value.strip_prefix("bearer "))
        .map(str::to_string)
}

fn invalid_ticket(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(format!("invalid ticket: {e}"))
}

fn query_failed(e: BallistaError) -> Status {
    // Keep the job's error in the message, so the client sees why it failed.
    match e {
        // A refusal that is already a status, such as `Unavailable` from a
        // scheduler that is shutting down, keeps its code.
        BallistaError::GrpcError(status) => Status::new(
            status.code(),
            format!("query execution failed: {}", status.message()),
        ),
        e => Status::internal(format!("query execution failed: {e}")),
    }
}

fn encode_schema(schema: &Schema) -> Result<Vec<u8>, Status> {
    let message: IpcMessage = SchemaAsIpc::new(schema, &IpcWriteOptions::default())
        .try_into()
        .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?;
    Ok(message.0.to_vec())
}

#[tonic::async_trait]
impl<B: QueryBackend> FlightSqlService for BallistaFlightSqlService<B> {
    type FlightService = BallistaFlightSqlService<B>;

    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        self.ensure_reaper();
        let identity = self
            .auth
            .authenticate(request.metadata())
            .await
            .inspect_err(|e| log_failure("handshake", None, e))?;

        let token = Uuid::new_v4().to_string();
        let session_id = format!("flight-sql-{}", Uuid::new_v4());

        // The session's context is built on first use rather than here, so a
        // client that only handshakes costs a map entry, not a whole session.
        self.store.insert_session(token.clone(), session_id.clone());
        self.metrics.session_opened();

        log::debug!(
            "flight-sql: handshake for {:?} bound to session {session_id}",
            identity.user
        );

        let result = HandshakeResponse {
            protocol_version: 0,
            payload: token.clone().into(),
        };
        let stream = futures::stream::once(async move { Ok(result) });

        let mut response = Response::new(Box::pin(stream) as _);
        response.metadata_mut().insert(
            "authorization",
            format!("Bearer {token}")
                .parse()
                .map_err(|_| Status::internal("failed to encode session token"))?,
        );
        Ok(response)
    }

    /// Redeems tickets that are not Flight SQL commands.
    ///
    /// Ballista's own Rust client fetches shuffle output with a
    /// `ballista.protobuf.Action` ticket. When the Flight SQL frontend is
    /// mounted it replaces the standalone proxy on the scheduler's port, so it
    /// has to keep serving those tickets.
    ///
    /// Those clients do not take part in the Flight SQL handshake, so this is
    /// the one path that checks no token: anyone who can reach the port can
    /// fetch any partition they can name, exactly as with the standalone proxy.
    /// That is why the authenticator isolates sessions rather than securing
    /// the cluster.
    async fn do_get_fallback(
        &self,
        request: Request<Ticket>,
        _message: Any,
    ) -> Result<Response<DoGetStream>, Status> {
        self.proxy
            .do_get(request)
            .await
            .inspect_err(|e| log_failure("partition fetch", None, e))
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let session_id = self.session_id(request.metadata())?;
        let direct = self.wants_direct_fetch(request.metadata());
        let descriptor = request.into_inner();

        let guard = self.start_query(&session_id, direct);
        let result = async {
            let ctx = self.open_session(&session_id).await?;
            let plan = Self::plan(&ctx, &query.query).await?;
            self.flight_info_for(
                &session_id,
                direct,
                ctx,
                plan,
                descriptor,
                &job_name(&query.query),
            )
            .await
        }
        .await;
        finish_query(guard, result)
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let session_id = self.session_id(request.metadata())?;
        let direct = self.wants_direct_fetch(request.metadata());
        let descriptor = request.into_inner();

        let guard = self.start_query(&session_id, direct);
        let result = async {
            let handle = prepared_handle(&query.prepared_statement_handle)?;
            let prepared =
                self.store.prepared(&handle, &session_id).ok_or_else(|| {
                    Status::not_found("unknown or expired prepared statement handle")
                })?;
            let ctx = self.open_session(&session_id).await?;
            self.flight_info_for(
                &session_id,
                direct,
                ctx,
                prepared.plan,
                descriptor,
                "flight-sql prepared",
            )
            .await
        }
        .await;
        finish_query(guard, result)
    }

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.session_id(request.metadata())?;
        let schema = query.into_builder().schema();
        Self::metadata_info(query, schema, request.into_inner())
    }

    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.session_id(request.metadata())?;
        let schema = query.clone().into_builder().schema();
        Self::metadata_info(query, schema, request.into_inner())
    }

    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.session_id(request.metadata())?;
        let schema = query.clone().into_builder().schema();
        Self::metadata_info(query, schema, request.into_inner())
    }

    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.session_id(request.metadata())?;
        let schema = query.into_builder().schema();
        Self::metadata_info(query, schema, request.into_inner())
    }

    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.session_id(request.metadata())?;
        let schema = query.clone().into_builder(&self.sql_info).schema();
        Self::metadata_info(query, schema, request.into_inner())
    }

    async fn get_flight_info_xdbc_type_info(
        &self,
        query: CommandGetXdbcTypeInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.session_id(request.metadata())?;
        let schema = query.into_builder(&self.xdbc_info).schema();
        Self::metadata_info(query, schema, request.into_inner())
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let session_id = self.session_id(request.metadata())?;
        let log_failed = |e: &Status| log_failure("result fetch", Some(&session_id), e);
        let handle = StatementHandle::decode(&ticket.statement_handle)
            .map_err(invalid_ticket)
            .inspect_err(log_failed)?;

        match handle {
            StatementHandle::Partition(action) => {
                // Unwrap back to the executor-facing ticket and let the proxy
                // redeem it. The proxy dials the executor with a fresh request,
                // so the client's credentials are not forwarded onwards.
                //
                // The ticket is not bound to the session: `do_get_fallback`
                // serves the same action to any caller, so binding it here
                // would protect nothing.
                self.proxy
                    .do_get(Request::new(Ticket {
                        ticket: action.into(),
                    }))
                    .await
                    .inspect_err(log_failed)
            }
            StatementHandle::Local(handle) => {
                let result = self
                    .store
                    .take_result(&handle, &session_id)
                    .ok_or_else(|| {
                        Status::not_found("result already consumed or expired")
                    })
                    .inspect_err(log_failed)?;
                Ok(batch_response(result.schema, result.batches))
            }
            StatementHandle::Pipelined { schema, actions } => {
                let schema = Arc::new(
                    Schema::try_from(IpcMessage(schema.into()))
                        .map_err(invalid_ticket)
                        .inspect_err(log_failed)?,
                );
                // Open every partition before reading any: the job cannot
                // finish one partition until the others are being read.
                let partitions =
                    futures::future::try_join_all(actions.into_iter().map(|action| {
                        self.proxy.do_get(Request::new(Ticket {
                            ticket: action.into(),
                        }))
                    }))
                    .await
                    .inspect_err(log_failed)?;
                let batches = futures::stream::select_all(partitions.into_iter().map(
                    |partition| {
                        FlightRecordBatchStream::new_from_flight_data(
                            partition.into_inner().map_err(FlightError::from),
                        )
                    },
                ));
                // Dictionary columns stay dictionary-encoded, as the schema
                // the client was promised declares them.
                let stream = FlightDataEncoderBuilder::new()
                    .with_schema(schema)
                    .with_dictionary_handling(DictionaryHandling::Resend)
                    .build(batches)
                    .map_err(Status::from);
                Ok(Response::new(Box::pin(stream) as DoGetStream))
            }
        }
    }

    async fn do_get_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let ctx = self.context(request.metadata()).await?;
        metadata::catalogs(&ctx, query)
            .map(one_batch_response)
            .inspect_err(|e| log_failure("metadata request", None, e))
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let ctx = self.context(request.metadata()).await?;
        metadata::db_schemas(&ctx, query)
            .map(one_batch_response)
            .inspect_err(|e| log_failure("metadata request", None, e))
    }

    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        let ctx = self.context(request.metadata()).await?;
        metadata::tables(&ctx, query)
            .await
            .map(one_batch_response)
            .inspect_err(|e| log_failure("metadata request", None, e))
    }

    async fn do_get_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        self.session_id(request.metadata())?;
        Ok(one_batch_response(metadata::table_types(query)?))
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        self.session_id(request.metadata())?;
        let batch = query
            .into_builder(&self.sql_info)
            .build()
            .map_err(|e| Status::internal(format!("failed to build SqlInfo: {e}")))?;
        Ok(one_batch_response(batch))
    }

    async fn do_get_xdbc_type_info(
        &self,
        query: CommandGetXdbcTypeInfo,
        request: Request<Ticket>,
    ) -> Result<Response<DoGetStream>, Status> {
        self.session_id(request.metadata())?;
        let batch = query
            .into_builder(&self.xdbc_info)
            .build()
            .map_err(|e| Status::internal(format!("failed to build type info: {e}")))?;
        Ok(one_batch_response(batch))
    }

    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let session_id = self.session_id(request.metadata())?;
        let guard = self.start_query(&session_id, false);
        let result = self.run_update(&session_id, &ticket.query).await;
        match &result {
            Ok(_) => guard.succeeded(None, None, None),
            Err(status) => guard.failed(status),
        }
        result
    }

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let session_id = self.session_id(request.metadata())?;
        let plan = async {
            let ctx = self.open_session(&session_id).await?;
            Self::plan(&ctx, &query.query).await
        }
        .await
        .inspect_err(|e| log_failure("prepare", Some(&session_id), e))?;
        let schema = plan.schema().as_arrow().clone();

        let handle = Uuid::new_v4().to_string();
        self.store
            .insert_prepared(handle.clone(), Prepared { session_id, plan });

        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: handle.into_bytes().into(),
            dataset_schema: encode_schema(&schema)?.into(),
            // Bound parameters are not supported yet, so the parameter schema
            // is empty rather than absent: clients read "no parameters".
            parameter_schema: encode_schema(&Schema::empty())?.into(),
        })
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<(), Status> {
        let session_id = self.session_id(request.metadata())?;
        let handle = prepared_handle(&query.prepared_statement_handle)?;
        self.store.remove_prepared(&handle, &session_id);
        Ok(())
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {
        // The frontend serves a fixed capability set built at construction, so
        // there is nothing to register at runtime.
    }
}

fn finish_query(
    guard: QueryGuard,
    result: Result<(FlightInfo, Option<String>), Status>,
) -> Result<Response<FlightInfo>, Status> {
    match result {
        Ok((info, job_id)) => {
            guard.succeeded(
                job_id.as_deref(),
                u64::try_from(info.total_records).ok(),
                u64::try_from(info.total_bytes).ok(),
            );
            Ok(Response::new(info))
        }
        Err(status) => {
            guard.failed(&status);
            Err(status)
        }
    }
}

fn job_name(sql: &str) -> String {
    const MAX: usize = 120;
    let trimmed = sql.trim();
    match trimmed.char_indices().nth(MAX) {
        Some((end, _)) => format!("{}…", &trimmed[..end]),
        None => trimmed.to_string(),
    }
}

fn prepared_handle(bytes: &[u8]) -> Result<String, Status> {
    std::str::from_utf8(bytes).map(str::to_string).map_err(|_| {
        Status::invalid_argument("prepared statement handle is not valid UTF-8")
    })
}

#[cfg(test)]
mod test {
    use super::*;
    use datafusion::prelude::SessionConfig;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// A session holding one table, `tt`. `SHOW` needs `information_schema`.
    async fn context_with_table() -> Result<SessionContext, Box<dyn std::error::Error>> {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_information_schema(true),
        );
        ctx.sql("CREATE TABLE tt (c0 INT, c1 INT)")
            .await?
            .collect()
            .await?;
        Ok(ctx)
    }

    /// `SHOW` and `DESCRIBE` plan to a streaming table that reads the session's
    /// catalog and that the physical codec cannot serialize, so distributing one
    /// fails the job on the cluster. They must run where the catalog is.
    #[tokio::test]
    async fn catalog_statements_run_on_the_scheduler() -> TestResult {
        let ctx = context_with_table().await?;

        for sql in [
            "SHOW TABLES",
            "SHOW COLUMNS FROM tt",
            "SHOW CREATE TABLE tt",
            "SHOW ALL",
            "DESCRIBE tt",
            "SELECT table_name FROM information_schema.tables",
        ] {
            let plan = ctx.state().create_logical_plan(sql).await?;
            assert_eq!(
                disposition(&plan, false)?,
                Disposition::RunOnScheduler,
                "{sql}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn queries_over_user_tables_are_distributed() -> TestResult {
        let ctx = context_with_table().await?;

        let plan = ctx.state().create_logical_plan("SELECT c0 FROM tt").await?;
        assert_eq!(disposition(&plan, false)?, Disposition::Distribute);
        Ok(())
    }

    /// Running a catalog statement on the scheduler has to answer from the
    /// session's catalog, not just be routed there.
    #[tokio::test]
    async fn show_tables_lists_the_session_catalog() -> TestResult {
        let ctx = context_with_table().await?;

        let plan = ctx.state().create_logical_plan("SHOW TABLES").await?;
        let (_, batches) = execute_locally(&ctx, plan).await?;

        let listing = arrow::util::pretty::pretty_format_batches(&batches)?.to_string();
        assert!(listing.contains(" tt "), "{listing}");
        Ok(())
    }

    #[test]
    fn a_refusal_that_is_a_status_keeps_its_code() {
        let refusal = BallistaError::GrpcError(Box::new(Status::unavailable(
            "the scheduler is shutting down",
        )));
        let status = query_failed(refusal);
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert!(
            status.message().contains("the scheduler is shutting down"),
            "{}",
            status.message()
        );
    }

    #[test]
    fn other_failures_are_internal() {
        let status = query_failed(BallistaError::General("boom".to_string()));
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(status.message().contains("boom"), "{}", status.message());
    }

    #[test]
    fn bearer_token_is_read_case_insensitively() {
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", "Bearer abc".parse().unwrap());
        assert_eq!(bearer_token(&metadata), Some("abc".to_string()));

        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", "bearer abc".parse().unwrap());
        assert_eq!(bearer_token(&metadata), Some("abc".to_string()));

        assert_eq!(bearer_token(&MetadataMap::new()), None);

        // Basic credentials are not mistaken for a token.
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", "Basic dXNlcjpwYXNz".parse().unwrap());
        assert_eq!(bearer_token(&metadata), None);
    }

    #[test]
    fn job_names_are_bounded() {
        let name = job_name(&"x".repeat(1000));
        assert!(name.chars().count() <= 121, "{name}");
    }
}
