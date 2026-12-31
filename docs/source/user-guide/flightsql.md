<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Arrow Flight SQL

Ballista can serve [Arrow Flight SQL] directly from the scheduler, so any
Flight SQL client can run distributed queries without linking against Ballista:
Python's [ADBC] driver, the Arrow Flight SQL JDBC driver, and BI tools that
speak either.

Clients send SQL text. The scheduler plans it, distributes execution across the
cluster, and returns one Flight endpoint per output partition. Results are
streamed back **through the scheduler**, so clients never need to reach
executors and the frontend works unchanged behind NAT, Docker, Kubernetes, and
load balancers. Clients that can reach the executors can ask to
[fetch from them directly](#fetching-directly-from-executors) instead.

## Enabling it

Flight SQL is a non-default compile-time feature and is also off at runtime, so
a scheduler never starts serving SQL by accident.

```bash
cargo build --release -p ballista-scheduler --features flight-sql
RUST_LOG=info ./target/release/ballista-scheduler --flight-sql
```

Start one or more executors as usual:

```bash
RUST_LOG=info ./target/release/ballista-executor -c 4 -p 50051
```

Flight SQL is served on the scheduler's existing gRPC port (50050 by default) —
there is no second port to expose.

```{warning}
**Ballista ships no authentication.** With `--flight-sql` and no authenticator,
any client that can reach the scheduler port can run queries, and all
unauthenticated clients share a single session (and therefore a single
catalog). The scheduler logs a warning at startup when this is the case.

There is a second reason not to expose the port: Flight tickets carry the
executor address the scheduler should fetch a partition from, and the scheduler
does not verify that the address belongs to the cluster. A client that forges a
ticket can make the scheduler open a gRPC connection to an arbitrary host and
relay the response. This is a property of the existing Flight result proxy
rather than of Flight SQL, but enabling Flight SQL is what makes the port
something you would otherwise consider exposing.

Do not expose the port outside a trusted network. See
[Authentication](#authentication) below.
```

## Querying from Python with ADBC

Install the driver:

```bash
pip install adbc-driver-flightsql pyarrow
```

Connect to the scheduler and run a query. There is no Ballista Python package
involved here — this is the plain ADBC driver talking to the cluster:

```python
import adbc_driver_flightsql.dbapi as flight_sql

with flight_sql.connect("grpc://localhost:50050") as conn:
    with conn.cursor() as cur:
        # Register a table. DDL runs on the scheduler and lands in the
        # session's catalog.
        cur.execute(
            """
            CREATE EXTERNAL TABLE trips
            STORED AS PARQUET
            LOCATION '/data/yellow_tripdata_2022-01.parquet'
            """
        )

        # This one is planned by the scheduler and executed across the cluster.
        cur.execute(
            """
            SELECT payment_type, COUNT(*) AS trips, AVG(total_amount) AS avg_fare
            FROM trips
            GROUP BY payment_type
            ORDER BY trips DESC
            """
        )
        table = cur.fetch_arrow_table()

print(table)
```

`fetch_arrow_table()` reads every partition the scheduler advertised, so the
result arrives as Arrow the whole way from the executors — no row-by-row
conversion.

A runnable version of this, including cluster setup, is in
[`examples/python/adbc_flight_sql.py`][example]. For something larger,
[`benchmarks/tpch_adbc.py`][tpch] runs all 22 TPC-H queries over the same
path.

### Introspection

The driver's metadata calls are answered from the scheduler's real DataFusion
catalog, so what you see is what you can query:

```python
with flight_sql.connect("grpc://localhost:50050") as conn:
    print(conn.adbc_get_table_types())
    print(conn.adbc_get_objects(depth="tables").read_all())

    with conn.cursor() as cur:
        cur.execute("SELECT 1")
        print(cur.description)
```

### Streaming large results

`fetch_arrow_table()` materializes everything. For results that do not fit in
memory, take the record batch reader instead and consume it incrementally:

```python
with conn.cursor() as cur:
    cur.execute("SELECT * FROM trips")
    reader = cur.fetch_record_batch()
    for batch in reader:
        ...  # one Arrow RecordBatch at a time
```

### Result size and expiry

`FlightInfo` reports the result's `total_records` and `total_bytes` when the
executors recorded them, and `-1` otherwise. `total_bytes` is the size of the
stored result, not of the data once decoded. Each endpoint of a distributed
query also carries an `expiration_time`, after which its data may have been
cleaned up. It follows from
`--finished-job-data-clean-up-interval-seconds`, and is not set when that is `0`.

## Fetching directly from executors

Sending results through the scheduler costs an extra network hop and puts all
result traffic on one process. Start the scheduler with
`--flight-sql-direct-fetch` (or
`SchedulerConfig::with_flight_sql_direct_fetch(true)`) to let clients that can
reach the executors skip it. A client opts in with a header on `GetFlightInfo`:

```text
x-ballista-result-fetch: direct
```

Each endpoint then has the executor's address as its location, and a ticket that
the executor redeems. Any other value, or no header, keeps results going through
the scheduler, as does sending the header to a scheduler without the option.
Check whether an endpoint has a location to see which one you got.

With ADBC, set the header on the connection:

```python
conn = flight_sql.connect(
    "grpc://localhost:50050",
    db_kwargs={
        "adbc.flight.sql.rpc.call_header.x-ballista-result-fetch": "direct",
    },
)
```

- The option is off by default because it gives clients the executors' addresses.
- The address is the one the executor registered with, so clients must be able to
  resolve and reach it.
- Executors do not check the Flight SQL session token.
- Results the scheduler produces itself, such as DDL and `SHOW TABLES`, and those
  of pipelined queries always go through the scheduler.

## Connecting with JDBC

Download the [Arrow Flight SQL JDBC driver] from Maven Central and point your
tool at the scheduler:

| Setting          | Value                                                |
| ---------------- | ---------------------------------------------------- |
| Driver class     | `org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver` |
| URL              | `jdbc:arrow-flight-sql://localhost:50050`            |
| Advanced options | `useEncryption=false`                                |

`useEncryption=false` is required because Ballista serves Flight SQL over plain
gRPC; put a TLS-terminating proxy in front of it if you need encryption.

## Authentication

The frontend has no built-in credentials. Ballista's default authenticator
accepts every handshake, which is why the startup warning exists.

To require authentication, implement `ballista_flight_sql::Authenticator` and
pass it to the scheduler through `SchedulerConfig`. Because the trait sees the
request metadata, HTTP Basic credentials (the Flight convention) and bearer
tokens both work:

```rust
use std::sync::Arc;
use ballista_flight_sql::{Authenticator, Identity};
use ballista_scheduler::config::SchedulerConfig;
use tonic::{Status, metadata::MetadataMap};

struct MyAuth;

#[async_trait::async_trait]
impl Authenticator for MyAuth {
    async fn authenticate(&self, headers: &MetadataMap) -> Result<Identity, Status> {
        // Validate `headers["authorization"]` however your deployment requires.
        Ok(Identity::user("alice"))
    }
}

let config = SchedulerConfig::default()
    .with_flight_sql(true)
    .with_flight_sql_authenticator(Arc::new(MyAuth));
```

With an authenticator installed, clients must complete the Flight handshake and
send the returned bearer token on every Flight SQL request; each handshake gets
its own Ballista session, so catalogs, prepared statements, and result tickets
are no longer shared.

An authenticator gives each client a session of its own. It is not a security
boundary for the cluster: the same port also serves the scheduler's gRPC API,
the REST API (with the `rest-api` feature), and Ballista's own partition-fetch
tickets, none of which check a token. Keep the port on a trusted network even
with an authenticator installed.

Alternatively, terminate authentication in a Tonic interceptor or a proxy in
front of the scheduler and leave the frontend as-is.

## Sessions and the catalog

- A client that completes a handshake gets a **private session**. Tables it
  creates with DDL are visible only to that connection.
- Clients that do not authenticate share **one anonymous session**.
- Sessions, prepared statements, and unredeemed results held by the scheduler
  expire after 30 minutes idle. Change this with
  `--flight-sql-session-ttl-seconds`.
- A client that disconnects or times out while `GetFlightInfo` is running cancels
  its query, including while the query is still being planned.
- Embedders can pre-populate the catalog for every session through the
  scheduler's `SessionBuilder`, so users do not have to re-run
  `CREATE EXTERNAL TABLE` on each connection. See
  [Extending Ballista components](extending-components.md), and
  [Apache Iceberg](iceberg.md#sql-clients) for mounting Iceberg catalogs.

## Logs and metrics

The frontend logs one line per query at `info`, with the session, job, duration,
result size and fetch mode, and one line per failed request at `warn`. Set the
level with `RUST_LOG=ballista_flight_sql=info`. Session tokens are never logged,
and neither is the query text, although an error message can quote part of it.

A service that mounts `BallistaFlightSqlService` itself can record metrics by
implementing `ballista_flight_sql::FlightSqlMetrics`. Every method does nothing by
default, so implement only the ones you need:

```rust
use ballista_flight_sql::{FlightSqlMetrics, QueryStats};

struct MyMetrics;

impl FlightSqlMetrics for MyMetrics {
    fn query_finished(&self, query: &QueryStats) {
        println!("{:?} in {:?}", query.outcome, query.duration);
    }
}

let service = BallistaFlightSqlService::new(scheduler, proxy)
    .with_metrics(Arc::new(MyMetrics));
```

The calls are made while serving requests, so they must not block. The duration
covers planning the query and running it, not fetching the result.

## Limitations

These are known gaps, tracked in [#2298]:

- **`GetFlightInfo` blocks until the query finishes.** `PollFlightInfo` is not
  implemented, so a long query can hit a client-side deadline. Raise your
  client's timeout for TPC-H-scale queries.
- **No bound parameters.** Prepared statements are supported, but
  `DoPutPreparedStatementQuery` parameter binding is not, so
  `cur.execute(sql, parameters=...)` will fail.
- **No explicit query cancellation.** `CancelFlightInfo` is not implemented. A
  client cancels a running query by dropping its `GetFlightInfo` call.
- **No write path.** `INSERT`, `UPDATE`, `DELETE`, and `COPY` are rejected with
  a clear error rather than silently executing on the scheduler, including
  when wrapped in `EXPLAIN ANALYZE`. So are `CREATE TABLE AS SELECT` and SQL
  `EXECUTE`, which would otherwise run their query on the scheduler rather
  than the cluster; use a Flight SQL prepared statement instead of `EXECUTE`.
  Other DDL is supported, including `CREATE EXTERNAL TABLE` and `CREATE VIEW`.
  A scheduler that embeds the service can allow `COPY` with `with_copy(true)`.
  An interrupted write fails the job instead of being retried, and can leave
  files behind, so clear the target before running it again.
- **No transactions or savepoints.**
- **No Substrait.** `CommandStatementSubstraitPlan` is not implemented, even
  when the scheduler's `substrait` feature is enabled.
- **Primary/foreign key metadata is not implemented**, so tools that browse
  relationships will show none.

[arrow flight sql]: https://arrow.apache.org/docs/format/FlightSql.html
[adbc]: https://arrow.apache.org/adbc/
[arrow flight sql jdbc driver]: https://central.sonatype.com/artifact/org.apache.arrow/flight-sql-jdbc-driver
[#2298]: https://github.com/apache/datafusion-ballista/issues/2298
[example]: https://github.com/apache/datafusion-ballista/blob/main/examples/python/adbc_flight_sql.py
[tpch]: https://github.com/apache/datafusion-ballista/blob/main/benchmarks/tpch_adbc.py
