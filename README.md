# queue-db

The `-db` twin of `queue` (ADR-1617, ADR-1705). queue-db is the only writer
of the queue store: the write intake, where an accepted asynchronous write
waits as a job until `write` applies it, and the pending notices that report
a refused write (ADR-1701, ADR-1704). Only `queue` calls it (ADR-0610,
ADR-0613).

Decisions in [`yadgarhq/docs`](https://github.com/yadgarhq/docs): stage QU2 of
`plans/the-queue-module.md`; ADR-1701 to ADR-1704 (the rulings), ADR-1705
(the ADR-0574 confirmation), ADR-1616 (deadlock retry); D4 (the twin as
connection concentrator), D5 (one call, one transaction), D7 (capabilities,
not SQL dialects), D69 (the probe), D70 (how the protos get here).

## The service

`yadgar.queue.v1.QueueDbService`, vendored from `yadgarhq/proto` at the tag in
`PROTO_VERSION`. It declares seven RPCs: `ClaimNotices`, `AckNotices`,
`PublishNotice`, `EnqueueWrite`, `ClaimWrites`, `SettleWrites` and
`DeliverNotices`.

**Stage QU3 serves the intake.** `EnqueueWrite` stores a job (a replay of
its key answers the stored id; a different fingerprint is refused).
`ClaimWrites` turns jobs past their attempts into `GAVE_UP` notices, claims a
suspect alone, or else claims a batch. `SettleWrites` deletes, retries or
defers each job, and writes a refusal's notice in the same transaction,
collapsing at `notices.perProjectCap`. Every transaction runs at READ
COMMITTED; 1213 runs it again up to three times, then `UNAVAILABLE`; 1205 is
`UNAVAILABLE` (ADR-1616).

**Stage QU4 serves `DeliverNotices`.** It returns at most `max` (1-20)
notices of the caller's `(user, project)`, oldest first, and deletes them in
the same transaction: a notice is delivered at most once (ADR-1701). A notice
is in `ORIGIN` stage, deliverable only to its origin instance, for
`notices.originWindowSeconds`; then it is in `PROJECT` stage, deliverable to
any instance. A call whose deadline passes before it commits rolls back and
deletes nothing. `ClaimNotices`, `AckNotices` and `PublishNotice` stay
`UNIMPLEMENTED` in slice 1 (ADR-1701).

**Metrics.** Each replica exports, with no label,
`yadgar_queue_notices_delivered_total` and four gauges, updated on each claim
and every 15 s: `yadgar_queue_jobs_ready`, `yadgar_queue_jobs_total`,
`yadgar_queue_oldest_ready_age_seconds` and `yadgar_queue_notices_pending`.

**Only `queue` is admitted.** Every RPC reads the common name on the client
certificate the listener verified, and answers `PERMISSION_DENIED` unless it
is `queue-caller`. A call with no client-certificate name (cleartext, or a
TLS client that presented no certificate) is refused too.

## The schema

Two tables, one migration each, appended and never edited
(`src/schema.rs`; `tests/migrations_frozen.rs` holds each digest):

| table       | holds                                                                                           |
| ----------- | ----------------------------------------------------------------------------------------------- |
| `write_job` | one row per accepted write; `(target, project_id, user_id, idem_key)` is the intake's claim     |
| `notice`    | one row per pending notice; no delivery or lease column, because delivery deletes it (ADR-1701) |

## Boot order is a decision, not wiring

Probe → migrate → serve, and the process does not listen until all three succeed.

A capability gap is a boot failure (D7), and the probe runs before the pool is
declared ready (D69) so a failure is a crash-loop rather than a pod that accepts
traffic and fails queries. Under D68 the second shape is worse than useless: a pod
that starts and then errors is one the autoscaler adds replicas around.

This module requires `transactions` and `row-locking` — **not** vector or
full-text. It is an addressed module (D10); requiring either would make it refuse
to boot on an engine that serves it perfectly well.

## Installing

Install queue-db from the published OCI chart: `helm install queue-db oci://ghcr.io/yadgarhq/charts/queue-db --version <version>`. The release pins that chart to the image digest.

A checkout of `chart/` renders `image.tag: latest`, a moving tag. Use a checkout for development only.

## Local development

```bash
podman run -d --name td -e MARIADB_ROOT_PASSWORD=probe -e MARIADB_DATABASE=probe \
  -p 3306:3306 mariadb:11.8
export YADGAR_TEST_DSN='mysql://root:probe@127.0.0.1:3306/probe'
cargo test
```

`protoc` must be on `PATH` — types are generated from the contract, never
hand-written (D16). The `rust-build` base image carries it; on NixOS,
`nix-shell -p protobuf`.

The tests **panic** rather than skip without `YADGAR_TEST_DSN`. A contract suite
that quietly passes with no engine behind it proves nothing, which is the state
this repository's dependency was in before D69.

## Configuration

| variable                                                        | required? — and what the chart renders                                                        |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| --------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `DB_HOST` / `DB_PORT` / `DB_NAME` / `DB_USER`                   | required — from `database.host` / `.port` / `.name` / `.user`                                 |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `DB_PASSWORD_FILE`                                              | required — `/var/run/secrets/queue-db/password`                                               | a mounted Secret the operator issued (D58) — never an env var                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `DB_MAX_CONNECTIONS` / `REPLICAS` / `DB_ENGINE_MAX_CONNECTIONS` | required — from `database.maxConnections`, the replica count, `database.engineMaxConnections` | the product is checked at boot and refused if it would exhaust the engine (D4)                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `DB_MIGRATION_LOCK_TIMEOUT_SECONDS`                             | required — from `database.migrationLockTimeoutSeconds`                                        | seconds a replica waits for another replica's migration lock; range 1..590 (`chart/values.schema.json`). Absent, empty, not a whole number or below 1 refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                           |
| `DB_ACQUIRE_TIMEOUT_SECONDS`                                    | required — from `database.acquireTimeoutSeconds`                                              | seconds the pool waits for a free connection; range 1..13, kept below the caller's 14s request timeout (ADR-1006). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                          |
| `DB_IDLE_TIMEOUT_SECONDS`                                       | required — from `database.idleTimeoutSeconds`                                                 | seconds an idle connection is kept before the pool closes it; minimum 1 (`chart/values.schema.json`). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                                       |
| `DB_MAX_LIFETIME_SECONDS`                                       | required — from `database.maxLifetimeSeconds`                                                 | seconds before the pool retires a connection however busy it is; minimum 1 (`chart/values.schema.json`). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                                    |
| `DB_ENGINE_OPERATOR_RESERVE`                                    | required — from `database.engineOperatorReserve`                                              | connections kept back for an operator in the headroom check of D4; minimum 1, and `store` refuses zero at boot (ADR-0849). Absent, empty or not a whole number refuses the boot, naming the variable and the chart key (ADR-0569, ADR-0837)                                                                                                                                                                                                                                                                  |
| `INTAKE_MAX_JOBS`                                               | required — from `intake.maxJobs` (100000)                                                     | jobs the whole table may hold; minimum 1. Absent, empty, not a whole number or 0 refuses the boot, naming the variable and the chart key                                                                                                                                                                                                                                                                                                                                                                     |
| `INTAKE_PER_PROJECT_MAX_JOBS`                                   | required — from `intake.perProjectMaxJobs` (1000)                                             | jobs one project may hold; minimum 1, refused like `INTAKE_MAX_JOBS`                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `INTAKE_PER_PROJECT_MAX_BYTES`                                  | required — from `intake.perProjectMaxBytes` (67108864)                                        | payload bytes one project's jobs may hold; minimum 1, refused like `INTAKE_MAX_JOBS`                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `NOTICES_PER_PROJECT_CAP`                                       | required — from `notices.perProjectCap` (100)                                                 | pending notices one project may hold before similar refusals collapse (D47); minimum 1, refused like `INTAKE_MAX_JOBS`                                                                                                                                                                                                                                                                                                                                                                                       |
| `NOTICES_ORIGIN_WINDOW_SECONDS`                                 | required — from `notices.originWindowSeconds` (600)                                           | seconds a notice is deliverable only to its origin instance; minimum 1, refused like `INTAKE_MAX_JOBS`                                                                                                                                                                                                                                                                                                                                                                                                       |
| `DB_SSL_CA_FILE`                                                | optional — rendered only when `database.sslCaSecret` names a Secret                           | the certificate authority `verify_identity` checks the engine's certificate against. Unset means sqlx's own trust store — the PUBLIC web roots, which sign no operator-issued, RDS or Aurora certificate — so `verify_identity` against a privately-signed engine is refused without this. Setting it WIDENS the trust set rather than replacing it: sqlx seeds the public roots first and appends this file, which is why a CA alone never made `verify_ca` safe. Inert under the three non-verifying modes |
| `DB_SSL_MODE`                                                   | required — from `database.sslMode`                                                            | how TLS is negotiated to the engine, for BOTH D7's boot probe and the serving pool: `disabled`, `preferred`, `required`, `verify_identity`. An unrecognised value refuses the boot, and so does a `DB_REQUIRE_TLS` left over from before this key replaced it. `verify_ca` still PARSES — the refusal above lists it — but no connection can be built with it: it named a check sqlx does not perform, so `store` refuses it at boot and the process exits naming `verify_identity`                          |
| `LISTEN`                                                        | required — `0.0.0.0:50051`, matching the chart's `containerPort`                              |                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `LISTEN_MAX_CONCURRENT_STREAMS`                                 | required — `server.limits.maxConcurrentStreams` (256)                                         | HTTP/2 streams per connection; range 1..10000 (ADR-1006)                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `LISTEN_KEEPALIVE_INTERVAL_SECS`                                | required — `server.limits.keepaliveIntervalSeconds` (30)                                      | range 2..3600                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `LISTEN_KEEPALIVE_TIMEOUT_SECS`                                 | required — `server.limits.keepaliveTimeoutSeconds` (10)                                       | range 1..600, and below the interval; the chart refuses a pair that is not                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `LISTEN_MAX_HEADER_LIST_BYTES`                                  | required — `server.limits.maxHeaderListBytes` (16384)                                         | range 1024..1048576                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `LISTEN_MAX_CONNECTION_AGE_SECS`                                | required — `server.limits.maxConnectionAgeSeconds` (1800)                                     | range 1..86400; seconds a connection lives before GOAWAY. Read by yadgar-lifecycle from v0.4.0 on, ignored by older releases                                                                                                                                                                                                                                                                                                                                                                                 |

## The Service is headless, deliberately

A normal Service balances at L4, and a gRPC client holds one long-lived HTTP/2
connection — so it would pin to a single pod and leave the rest idle.
`clusterIP: None` publishes every pod address and the client balances across them
(D23).
