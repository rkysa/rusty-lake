# Embedding the server

[`controller`](../../crates/controller/Cargo.toml) is the reusable Flight SQL library. The [`server`](../../crates/server/Cargo.toml) executable reads environment and command-line settings and delegates serving and offline operator actions to `controller`. A separate Rust application can depend on the library directly without invoking or copying the executable.

## Use it from another Cargo package

During development, use a path dependency on `crates/controller`. For a reproducible Git dependency, pin a revision containing the library:

```toml
[dependencies]
controller = { git = "https://github.com/bejorock/rusty-lake.git", rev = "<repository-commit>" }
anyhow = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal"] }

# Match the workspace's debug/test profile setting. Cargo uses only
# the root project's profile settings, not the settings of dependencies.
[profile.dev.package.datafusion-proto]
opt-level = 1
```

The host owns its entry point, startup configuration, and shutdown:

```rust,no_run
use controller::{FrontendConfig, FrontendServer};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut config = FrontendConfig::new("/path/to/local/warehouse");
    config.state_dir = "/path/to/local/control-state".into();
    config.scheduler = "df://127.0.0.1:51050".into();

    let server = FrontendServer::start(config).await?;
    println!("Flight SQL is listening on {}", server.local_addr()?);
    server.serve(async {
        let _ = tokio::signal::ctrl_c().await;
    }).await
}
```

Start a matching scheduler and executor as usual. The default listener is loopback and does not require a password. For managed accounts, set `config.auth` to `FrontendAuth::Managed`, supply `config.control_database`, the PostgreSQL connection settings, and `config.tls`. A password-verifier file is also supported. Configure storage access for the frontend and executors as described in [Setup](../SETUP.md).

For downstream SQL functions, catalogs, and read-only connectors, see [the query extension contract](QUERY_EXTENSIONS.md) and its standalone Cargo demo.

The standard startup APIs serve **one configured warehouse** and retain the server's authentication and write-control checks. For custom worker and scheduler startup, use [`query-runtime`](QUERY_EXTENSIONS.md) from the same revision.

## Bind a session to a warehouse

`FrontendServer::start_scoped_reads(config, execution, select, recheck)` is an experimental alternative using `ScopedReadConfig` with TLS. There is no default warehouse, and writes are disabled unless explicitly enabled below. After credential verification, the server passes the verified caller and requested warehouse ID to the host's async `select` callback. It must authorize that pair and return `Ok(Some((catalog, principal_id)))`, where `catalog` is an `Arc<LanceCatalog>` opened with `LanceCatalog::open_scoped` and `principal_id` is a stable account UUID. Return `Ok(None)` to deny login.

If warehouse membership can be withdrawn and restored, `config.with_admission_revisions()` pins an opaque host-provided UUID at login. `recheck` must return `ScopedReadAccess::with_admission_revision` derived from the same admission record as its current privileges. Change the revision on each withdrawal and re-admission; never reuse it after deleting a membership. Existing sessions, prepared handles and tickets cannot regain authority when the host admits that principal again. This is independent of account-wide password revisions.

Use `ScopedReadConfig::new(passwords, tls)` for a password-verifier file, or `ScopedReadConfig::new_with_identity_provider(tls, provider)` to delegate Basic credential verification to the host without a password file or managed-account database. The latter runs the provider only at login; use `recheck` to deny subsequent requests if the account or its warehouse access is revoked.

To revoke sessions when a credential changes, use `ScopedReadConfig::new_with_versioned_identity_provider(tls, provider)`. Implement `VersionedIdentityProvider` to return a `VerifiedIdentity` containing the stable UUID and the positive revision **from the same credential record that was verified**. Increase revisions on credential changes, never reuse a revision for a principal, and check currentness from authoritative state. Neither provider grants warehouse access: both callbacks still receive `account:<uuid>`, and `select` must return the same UUID.

The versioned provider checks the original revision before token issuance and at each authenticated request, for warehouse and catalog-free sessions. A superseded revision rejects even an idle bearer trying to redeem an unused ticket. New sessions cannot reuse old tickets or prepared handles. Provider errors and five-second timeouts return `UNAVAILABLE` without closing a session or falling back to login-only verification. Requests that already passed their final check may finish. At session capacity, a current login may reclaim strictly older sessions of the same principal. The revision stays server-side; client tokens and worker plans are unchanged.

Clients send one `x-rusty-lake-warehouse` header (`controller::WAREHOUSE_HEADER`) on the Basic handshake. IDs are 1–128 ASCII letters, digits, hyphens, or underscores. Use a stable ID for each warehouse. Later headers cannot change the catalog: start a new authenticated session to select another.

```sh
./target/debug/client-cli --uri https://localhost:50060 --user alice \
  --ca-cert /path/to/ca.pem --password-file /path/to/password \
  --handshake-header x-rusty-lake-warehouse=west 'SELECT 1 AS value'
```

Before each authenticated RPC, the server calls `recheck` with the verified caller and warehouse ID saved at login. Return `Ok(Some(ScopedReadAccess))` with the same account UUID and current effective grants and roles for that warehouse. `Ok(None)` or a changed UUID invalidates the session; renewed access requires a new login. An error or five-second timeout returns `UNAVAILABLE` without invalidating the session. This check does not cancel already admitted requests or streams.

### Share sessions across frontends

By default, each frontend keeps its login sessions in memory, so a client must reconnect to the same frontend. To let several frontends behind one load balancer accept the same token, pass a `controller::SessionStore` to `config.with_shared_sessions(store)`. The store saves an opaque, non-secret record under the SHA-256 hash of each token. It never sees the token itself.

- Each authenticated RPC reads the record. After a logout on any frontend, the token stops working on all of them.
- A frontend that has not seen the token rebuilds the session from the record. It calls `select` for the saved warehouse ID and requires the same account UUID, then runs the usual `recheck` and credential checks.
- Store errors and five-second timeouts return `UNAVAILABLE`. The frontend never falls back to its own copy.
- The store may delete a record once its expiry has passed.

Prepared statements, result tickets, and the session limit stay per frontend. `CloseSession` drops only the handles on the frontend that receives it; the others reject their handles at the next request.

SQL and metadata use the same native ownership rules: each ancestor namespace requires ownership or `USAGE`, and the table requires ownership or `SELECT`. The host supplies role membership and effective grants keyed by native resource UUIDs. Unowned legacy resources are not exposed. Prepared reads and issued tickets are checked again; a catalog change or loss of previously visible access requires resubmitting the query.

`config.with_prepared_updates()` opts in to parameter-free prepared `INSERT` and filtered `DELETE`. Enable the corresponding direct write separately. Preparation checks the current warehouse, journal, destination privileges, and any native SELECT sources without issuing a write. Only SQL is retained in the session-owned handle. Execution repeats normal direct-write admission, including source privileges and request-ID replay checks. Keep the original request UUID when retrying. This does not enable prepared DDL, placeholders, or nonempty Arrow parameter bindings.

`fts_search`, `fts_indexes`, `vector_indexes`, exact `vector_search`, and indexed `vector_search_ann` use the same table permissions and bound catalog as `SELECT`. Prepared reads and result tickets are rechecked. `fts_indexes('table')` returns [inverted-index coverage](../SEARCH.md#check-and-maintain-coverage) on the pinned dataset version without a write flag or journal. Fuzzy full-text search needs an inverted index covering the queried snapshot; approximate vector search needs a vector index matching the column and metric. Use literal query vectors: this mode does not configure `embed(...)`.

Existing saved views can be queried and discovered only when the caller can read both the view and every base table it references. Definitions and ownership come from the same warehouse catalog snapshot. The server checks the view's actual dependencies against the saved list, hides its SQL text from metadata, and rechecks permissions on prepared reads and result tickets.

[Creating](#opt-in-to-view-creation) and [dropping](#opt-in-to-view-deletion) views require separate opt-ins. Index operations and table maintenance also require separate opt-ins; see [scoped maintenance](../scoped-storage-maintenance.md). Built-in managed accounts are not available in this mode. Configure [worker storage scoping](QUERY_EXTENSIONS.md#scope-lance-storage-on-workers) for each returned catalog and keep the scheduler and workers private. The stock startup APIs and clients do not need this header.

### Choose a scoped write journal

Choose one backend before serving writes. Both are optional. Neither turns on a write feature, grants privileges, nor migrates existing history. Never switch an existing warehouse to an empty journal.

**Local files.** `config.with_local_write_journal(id, catalog.clone(), state_dir)` prepares a local journal at startup. To enroll warehouses added after startup, use `config.with_local_write_journal_resolver(|id, catalog| ...)`. The resolver runs after authorized catalog selection for an ID with no journal. It must return promptly with a stable, absolute, private directory for that ID, or `Ok(None)` to leave the session read-only. An error, an occupied directory, or an incompatible journal fails login instead of falling back. Neither option enables writes by itself.

Give each warehouse a separate directory and have `select` return a clone of the same `Arc<LanceCatalog>` for an enrolled ID while the frontend is running. Across restarts the journal must reopen with the same warehouse ID, catalog root, and manifest generation. Stock startup cannot use a scoped journal. The directory lock protects against another process opening the same directory, not against owners on separate hosts.

**PostgreSQL.** For a new installation without persistent frontend storage, install [`controller::SCOPED_JOURNAL_SQL`](../../crates/controller/src/control/scoped_journal.sql) once in a transaction using a migration role. Grant the serving role only `USAGE` on `warehouse_journal`, `SELECT` on its three tables, `INSERT` on `bindings` and `operations`, `UPDATE (epoch)` on `owner`, and `UPDATE (payload)` on `operations`. With [write forwarding](#forward-writes-from-standby-frontends), also grant `UPDATE (address)` on `owner`. Protect database access and backups: the journal retains exact SQL and request identities. This is separate from the stock server's `--control-database`.

Call `config.with_postgres_write_journals(client, resolve)` instead of the local methods. Supply a dedicated, direct `tokio_postgres::Client` to a durable primary, verify TLS over the network and drive the connection future. `resolve(&str, &LanceCatalog)` must promptly return the stable, non-nil `uuid::Uuid` for the **authorized** warehouse and catalog, or an error. Reuse the same catalog `Arc` while running. The first selection binds the UUID, warehouse ID, catalog root and creation generation; a mismatch fails login. Request IDs are unique within a warehouse, not across warehouses.

Without write forwarding, use one frontend per journal database; a second frontend fails at startup. The owner holds a session advisory lock, checks that lock and its ownership epoch in every journal transaction, and stops serving if its ownership probe fails. Do not use transaction pooling, reconnect the session, or promote a replica that may have lost acknowledged commits. A new owner does not stop old workers; it only [settles](#settle-writes-whose-writer-is-gone) unpublished appends and deletes by claiming their version. Stop old processes and verify quiescence before replacement. An unacknowledged admission never permits dispatch, but can leave a pending record. Database commits and object publication are separate; never clear a barrier by deleting records or rerunning SQL.

When opened, a journal can confirm a pending append, filtered `DELETE`, or a table, namespace, or view creation or drop by reading its exact tagged Lance commit with the bound catalog’s storage credentials. Only matching operation kind, destination, and commit evidence can mark an operation committed. A drop also binds the original object's identity. Missing or unreadable evidence leaves the barrier in place; scoped recovery never resubmits SQL or falls back to ambient credentials. With the [fencing upgrade](#settle-writes-whose-writer-is-gone), the owner can also settle an append or filtered `DELETE` that provably never published.

### Forward writes from standby frontends

To run several frontends against one journal database, enable PostgreSQL journals and [shared sessions](#share-sessions-across-frontends), then call `config.with_write_forwarding(address, ca_pem)` on each frontend. `address` is that frontend's own `https://` Flight endpoint as the other frontends reach it, and its certificate must be valid for that host. `ca_pem` verifies the other frontends' certificates. Startup fails if either requirement is missing or the owner table has no `address` column.

- The first frontend to take the session lock owns the journals and records its address and a new epoch. The others start as standbys, serve reads, and check the lock every two seconds.
- A standby forwards warehouse `StatementUpdate`, prepared updates and ingestion uploads to the owner with the caller's token and `erica-request-id`. The owner rebuilds the session from the shared store and applies its usual authorization, journal and request-identity checks, so retrying with the same request ID runs the write once. Results and errors return unchanged.
- A forwarded update is retried for up to 30 seconds only when nothing ran: no owner is recorded, the owner cannot be reached, or the request reached another standby. An upload is never replayed; a client stream error cancels the forwarded call. Catalog-free SQL and reads are never forwarded.
- When the owner's database session ends, the owner stops serving and a standby takes over. Its existing sessions gain the journal on their next request, and a write that was waiting for an owner there runs locally after a fresh permission check. Takeover follows the rules above: stop old processes and their workers before relying on a new owner.
- Recovery statements are updates, so standbys forward them. `SHOW WRITE OPERATIONS` is a query and runs only on the owner; on a standby it fails because the session has no journal.

To upgrade an existing journal database, run this as the migration role before enabling forwarding. Frontends without forwarding ignore the column.

```sql
ALTER TABLE warehouse_journal.owner ADD COLUMN address text;
GRANT UPDATE (address) ON warehouse_journal.owner TO serving_role;
```

### Settle writes whose writer is gone

A running write holds its journal record as pending until its outcome is recorded. If the frontend that ran it dies first, the record stays pending and blocks namespace changes and writes to that destination. To let the journal owner settle such records, install [`controller::SCOPED_JOURNAL_FENCING_SQL`](../../crates/controller/src/control/scoped_journal_fencing.sql) once as the migration role, in a transaction. It keeps every existing record and only allows a pending record to become `fenced` as well as `committed`. Frontends check for it at startup; restart them after the upgrade.

When the owner opens a warehouse, before a namespace change, and when a request ID is retried, it settles each pending append or filtered `DELETE` that no write on this owner is still running:

- If the operation's tagged commit exists, it is recorded as committed and a retry returns its row count.
- Otherwise the owner claims the only version that write could publish (`read_version + 1`) with an empty marker commit. If the claim succeeds, the old writer can never publish, and the record becomes `fenced`. A retry with the same request ID gets `ABORTED` ("fenced without publication"); nothing was written. Send a new request ID to write the row again.
- If that version already belongs to another commit, or storage cannot be read, the barrier stays.

Catalog changes, drops, index and maintenance operations, and table ownership transfers keep the existing rule: only commit evidence settles them.

### Shut down a frontend

With PostgreSQL journals, `FrontendServer::serve(shutdown)` drains writes when `shutdown` resolves (the OSS server listens for Ctrl-C and SIGTERM). The journal owner and standbys behave alike:

1. The frontend refuses new updates and uploads with a retryable `UNAVAILABLE`. A forwarding standby retries a refused update against the next owner. A stopping standby no longer takes over ownership.
2. It keeps serving until every write it already accepted is answered, for at most the execution timeout plus 20 seconds. This includes writes still being prepared, waiting for a table, or forwarded to the owner.
3. It stops serving, waits at most five more seconds for open requests, and returns, which releases journal ownership.

A write that has started runs to completion even when its client or forwarding frontend disconnects; a retry with the same request ID waits for it and returns the result. A client that connects or signs in to a frontend while it stops can still lose its connection and should reconnect.

Allow the execution timeout plus 30 seconds for termination, for example `terminationGracePeriodSeconds: 90` with the default 60-second timeout. If the process is killed earlier, the next owner settles its writes as described above.

### Opt in to write-journal inspection

Enable `config.with_write_operation_inspection()` with either journal backend. The host must independently return `ScopedReadAccess::with_inspect_write_operations()` for the current principal and bound warehouse. Table ownership, role management, and a catalog-free session do not grant this permission. A session without a bound journal cannot inspect another journal. The server checks the current grant when issuing and redeeming result tickets, including prepared queries.

```sql
SHOW WRITE OPERATIONS;
```

Run this as a Flight SQL query on the same connection as warehouse reads. No warehouse argument is accepted. It returns up to 100 unresolved operations, ordered by operation UUID (not time), with `operation_id`, `state` (`pending`), `write_scope` (`warehouse` or `destination`), and `more_pending` to indicate omitted rows. `destination` limits the data-write barrier; unresolved records can still block catalog changes. No SQL, table names, storage locations, request IDs, owners, or recovery evidence are returned. The query uses only the bound journal's recorded state; it neither verifies commit evidence nor clears barriers. If the journal is busy, submit a new inspection query later.

### Opt in to write-operation recovery

Enable `config.with_write_operation_recovery()` with either journal backend. The host must return `ScopedReadAccess::with_recover_write_operations()` for the current principal and bound warehouse. This permission is independent of data access, write-journal inspection, ownership, and role management. It is rechecked before reading evidence and again before recording an outcome.

```sql
RECOVER WRITE OPERATION '01234567-89ab-4cde-8fab-0123456789ab';
```

Send this as a Flight SQL statement update (CLI `--update`), without a transaction ID, `erica-request-id`, or warehouse argument. Use the **operation UUID**, not the original client request UUID. The frontend checks only that operation in the journal selected at login. It records a matching Lance commit without running SQL or changing catalog or table data. Success reports zero rows affected; an already recorded commit also succeeds without changing the journal. Missing, unreadable, or inconclusive evidence leaves the barrier intact. This option does not enable SQL data writes or destructive recovery.

### Opt in to inserts

After registering a journal, enable either or both Flight SQL statement update forms:

- `config.with_insert_values()` allows literal inserts such as `INSERT INTO erica.public.orders (value) VALUES (42)`.
- `config.with_insert_select()` allows `INSERT INTO erica.public.orders SELECT value FROM erica.public.staging_orders`. Sources must be ordinary Lance tables in the same warehouse; views, search functions, and system tables are not supported.

A session without a matching journal stays read-only. Each ancestor requires ownership or `USAGE`. The destination requires ownership or `INSERT` (`ScopedReadAccess::with_insert`); each source requires ownership or `SELECT`, including tables referenced in CTEs and subqueries. `INSERT` alone does not let the caller read the destination. Workers must authorize each scan with the scoped resolver and the destination separately with `resolve_append`. Use the same Rusty Lake revision on the frontend, scheduler, and workers.

Matching `erica-request-id` retries by the same authorized principal return the recorded row count without appending again. `INSERT … SELECT` retries check current source access without running the query again. Request IDs are independent across warehouse journals. Use only one active writer frontend per warehouse and do not mutate its catalog or data out of band while serving writes. Nonliteral `VALUES` are not supported. Prepared DML requires the separate `with_prepared_updates()` option. These insert options do not enable bulk ingestion.

### Opt in to filtered row deletion

`config.with_delete()` enables statement updates such as `DELETE FROM erica.public.orders WHERE id = 42`. It is off by default and requires a bound journal. The caller needs ownership or `DELETE` (`ScopedReadAccess::with_delete`) on that table and ownership or `USAGE` on each ancestor. `DELETE` does not grant `SELECT`. Each worker must independently authorize the scope and dataset with `ScanStorageResolver::resolve_delete`; allowing reads or appends does not authorize deletion. Use the same revision on the frontend, scheduler, and workers.

Filter one native table using unqualified columns, comparisons with numeric, string, or boolean literals, and `IS [NOT] NULL`. Combine filters with `AND`, `OR`, `NOT`, and parentheses. Views, missing `WHERE`, aliases, joins, subqueries, SQL functions, parameters, and `RETURNING` are not supported in this scoped mode.

Supply an `erica-request-id` UUID on the first attempt and reuse it with the exact statement on retry. The current authorized caller gets the recorded count, including zero, without running the predicate again. The worker deletes against one pinned dataset version and publishes only its next version. This is logical row deletion, not physical data erasure. Use one active writer frontend per warehouse and do not mutate its catalog or data out of band. Keep a frontend that understands scoped `DELETE` records when reopening that journal.

### Opt in to full-text index creation

`config.with_create_fts_index()` enables `CREATE INDEX orders_body ON erica.public.orders USING INVERTED (body)` as a Flight SQL statement update. It is off by default and requires a bound journal, direct or role ownership of the native table, and ownership or `USAGE` on each ancestor. Supply one named text column, without options or `IF NOT EXISTS`. Inspection is separately available through the read-only `fts_indexes` function. This option does not enable optimization, replacement, deletion, or vector index creation.

Use the same Rusty Lake revision on the frontend, scheduler, and workers. Each worker must approve the exact scope and dataset through `ScanStorageResolver::resolve_fts_index_create`; reads, appends, and deletes do not authorize index creation. The worker builds a native inverted index and commits only the next version of that table. A fresh `fts_search` can use fuzzy matching once every queried fragment is covered.

Send an `erica-request-id` UUID on the first attempt (CLI `--update --request-id <uuid>`). Retry with the same principal, warehouse, UUID, and exact SQL. The frontend checks current table ownership before returning a recorded or proven outcome. Retry never rebuilds the index. If proof is missing, the journal retains the write barrier. Use one active writer frontend per warehouse; do not change the catalog or dataset out of band while serving writes. Reopen the journal with a frontend that understands the scoped index records.

### Opt in to full-text index optimization

`config.with_optimize_fts_index()` enables `CALL optimize_fts_index('erica.public.orders', 'orders_body')` as a Flight SQL statement update. It is off by default and independent of creation. It requires a bound journal, direct or role ownership of the native table, and ownership or `USAGE` on each ancestor. Only a named inverted index on one text column is supported. Views, table-wide maintenance, vector indexes, and datasets with external base paths or fragment reuse history are not supported.

Each worker must independently approve the scope and dataset with `ScanStorageResolver::resolve_fts_index_optimize`. Use the same revision on the frontend, scheduler, and workers. The worker brings the named index up to date in the next version of that dataset without changing rows, other indexes or automatic cleanup settings. For an already covered index it records a zero-row receipt without rebuilding. Check coverage with a fresh `fts_indexes` query.

Supply an `erica-request-id` UUID and retry only with the same UUID, exact statement, authorized principal, and warehouse. A retry only returns the original outcome; later appends require a new request. If publication cannot be proven, the journal retains its barrier. Use one active writer frontend per warehouse and do not mutate its catalog or data out of band while serving writes. Reopen the journal using a frontend that understands scoped optimization records.

### Opt in to full-text index deletion

`config.with_drop_fts_index()` enables `CALL drop_fts_index('erica.public.orders', 'orders_body')` as a Flight SQL statement update. It is off by default and independent of creation and optimization. It requires the bound journal, current direct or role ownership of the native table, and ownership or `USAGE` on each ancestor. Use one existing named inverted index on a text column. This does not support vector indexes, external base paths, or fragment reuse history.

Use the same revision on the frontend, scheduler, and workers. Each worker must authorize the scope and dataset independently through `ScanStorageResolver::resolve_fts_index_drop`. The worker removes the original index entries from the next manifest only. It does not delete rows, index files, or other indexes, or run cleanup. Inspect the new snapshot with `fts_indexes`. Exact text search can still read the rows; fuzzy search needs full coverage from an inverted index.

Supply an `erica-request-id` UUID on the first attempt and use the same UUID, exact statement, principal, and warehouse for retries. With current ownership, a retry returns only the original receipt, even if the index name was reused. Absence alone never proves publication; missing evidence retains the write barrier. Use one active writer frontend per warehouse, avoid out-of-band mutations, and reopen the journal with a frontend that understands scoped index drop records.

## Opt in to namespace creation

`config.with_create_namespace()` enables native `CREATE NAMESPACE inventory` and `CREATE NAMESPACE inventory.analytics` through Flight SQL statement updates. Each session needs a bound journal. For a root-level namespace, the host must include `ScopedReadAccess::with_create_root_namespace()` in the caller's current grants. This does not grant access to other namespaces. For a child namespace, ownership or `USAGE` is required along the parent path and ownership or `CREATE` is required on the immediate parent. The caller owns the new namespace. `IF NOT EXISTS` also requires ownership if the namespace exists.

The frontend writes only the bound warehouse's manifest; there is no table or worker job to stage. A matching `erica-request-id` retry checks current creation permissions before replay. `DROP NAMESPACE`, `CREATE SCHEMA`, `CREATE DATABASE`, table creation, and ingestion are not enabled by this option.

### Opt in to namespace deletion

`config.with_drop_namespace()` enables plain `DROP NAMESPACE inventory.archive` as a Flight SQL statement update. It requires a bound journal, direct or role ownership of the namespace, and ownership or `USAGE` on every ancestor. A namespace must be completely empty: tables, saved views, or child namespaces block the drop, even if the caller cannot see them. The frontend removes only the namespace entry in the bound warehouse's manifest. It does not cascade, delete data files, or submit a worker job.

Supply an `erica-request-id` UUID on the first attempt (CLI `--update --request-id <uuid>`). To retry, use the same UUID, exact SQL, principal, and warehouse. The frontend checks current ancestor access and ownership of the original namespace before returning the recorded or proven outcome. A retry never deletes a same-name replacement. Inconclusive evidence leaves the write barrier in place. `IF EXISTS` requires the separate [conditional drop opt-in](#opt-in-to-conditional-drops). Multiple targets, `CASCADE`, `RESTRICT`, and prepared DDL are not supported; this option does not enable other DDL.

### Opt in to table creation

`config.with_create_table()` enables schema-only `CREATE TABLE erica.public.orders (value INTEGER)` through Flight SQL statement updates. The schema must already exist. The caller needs ownership or `USAGE` on each ancestor and ownership or `CREATE` (`ScopedReadAccess::with_create`) on the containing schema. New tables are owned by the caller. A bound journal is required; a matching request ID replays only after checking current creation permissions.

The frontend stages the empty Lance table and publishes it to the bound catalog using that catalog’s explicit storage credentials. Publication is serialized with inserts within the warehouse. Unconfirmed publication retains its journal barrier. `CREATE TABLE AS SELECT`, drop/alter operations, schema creation, and bulk ingestion are not enabled by this option.

### Opt in to view creation

`config.with_create_view()` enables plain `CREATE VIEW erica.public.order_values AS SELECT value FROM erica.public.orders` through Flight SQL statement updates. The session needs a bound journal and an existing containing namespace. The caller needs ownership or `USAGE` on every ancestor, ownership or `CREATE` on the containing namespace, and ownership or `SELECT` on every referenced base table, including tables in subqueries. The new view is owned by the caller. Reading the view still requires access to both the view and its base tables.

The frontend plans the definition against authorized native base tables in the bound warehouse and journals the change before publishing it. Creation writes only the warehouse manifest; it does not run the query or stage a table. A matching `erica-request-id` retry rechecks current creation and source permissions before returning the recorded result. Other saved views, external sources, search functions, `CREATE OR REPLACE VIEW`, and `DROP VIEW` are not supported by this option.

### Opt in to view deletion

`config.with_drop_view()` enables plain `DROP VIEW erica.public.order_values` as a Flight SQL statement update. It requires a bound journal, ownership of the view (directly or through a role), and ownership or `USAGE` on every ancestor namespace. Owning the namespace alone does not suffice. `SELECT` on the view or its base tables is not required. The frontend removes only the view definition from the bound warehouse's manifest; it does not modify source tables or submit a worker job.

Supply an `erica-request-id` UUID on the first attempt (CLI `--update --request-id <uuid>`). To retry, use the same UUID, exact SQL, principal, and warehouse. The frontend rechecks ancestor access and ownership of the original view before reporting the recorded or proven outcome. Retry never drops a same-name replacement, even one owned by the same principal. If the original commit cannot be proven, the journal keeps its write barrier. `IF EXISTS` requires the separate [conditional drop opt-in](#opt-in-to-conditional-drops). Multiple targets, `CASCADE`, `RESTRICT`, root-level views, and prepared DDL are not supported.

### Opt in to table deletion

`config.with_drop_table()` enables plain `DROP TABLE erica.public.orders` as a Flight SQL statement update. It requires a bound journal, direct or role ownership of the table, and ownership or `USAGE` on every ancestor namespace. An existing saved view dependency blocks the operation, even if the caller cannot see the view. The frontend only unregisters the table in the bound warehouse’s manifest; it neither removes dataset files nor submits a worker job.

Supply an `erica-request-id` UUID on the first attempt (CLI `--update --request-id <uuid>`). Retry with the same UUID, exact SQL, principal, and warehouse. The frontend rechecks current ancestor access and ownership of the original table before returning the recorded or proven outcome. It never deletes a same-name replacement. Inconclusive evidence leaves the journal barrier in place. `IF EXISTS` requires the separate [conditional drop opt-in](#opt-in-to-conditional-drops). Multiple targets, `CASCADE`, `RESTRICT`, root-level tables, and prepared DDL are not supported. This option does not enable table creation, view deletion, or physical cleanup.

### Opt in to conditional drops

`config.with_conditional_drops()` separately admits `IF EXISTS` for each already-enabled namespace, table, or view drop. A present object follows that kind's ownership, dependency and journal rules. For an absent name, the caller must own the parent namespace (or have the explicit root namespace creation grant for a root target), with ancestor access; the caller must also own all immediate children of that parent so the receipt cannot probe hidden siblings. A bound journal and request UUID are required. Unresolved writes prevent recording absence.

An absent target produces a durable zero-row receipt, not a catalog mutation. Retry with the same principal, warehouse, UUID and SQL checks the original parent authority and returns the receipt without acting on a later same-name object. Present-object retries likewise refer to the original identity, never a replacement. Neither path physically deletes scoped data.

### Opt in to table ownership transfer

`config.with_table_owner_transfer(resolve)` enables plain `ALTER TABLE erica.public.orders OWNER TO USER bob` as a Flight SQL statement update. The caller must currently own the native table and have `USAGE` (or ownership) on every ancestor. After checking ownership, the frontend asks the host to resolve the login in the warehouse bound to the session. Return the stable UUID of another active member or deny the transfer. A bound journal is required. This changes only the owner in the manifest: the table ID, data, and explicit grants remain unchanged. The new owner still needs ancestor access to use the table. Transfers to roles are not supported. Alternatively, `config.with_owner_transfers(kinds, resolve)` enables the explicitly listed `OwnedObjectKind` values, including table, view and namespace, with the same bound-warehouse recipient resolution and journaled ownership checks.

Supply an `erica-request-id` UUID on the first attempt (CLI `--update --request-id <uuid>`). The same original principal, warehouse, UUID, and exact SQL can only retrieve a receipt for the original transfer, subject to current ancestor access and, if applicable, original owning-role membership. Retry neither resolves the login again nor changes a later owner. If the original commit cannot be proven, the journal keeps its write barrier.

### Opt in to Arrow bulk ingestion

`config.with_create_ingest(max_upload_bytes)` enables the standard Flight SQL Arrow upload command with a positive per-upload byte limit. It requires a bound journal and the same namespace permissions as `CREATE TABLE`, but does not require `with_create_table()`. Use `if_exists=FAIL` and `if_not_exist=CREATE`; uploading into an existing table, temporary tables, and transaction IDs are unsupported.

The server spools the upload before taking the warehouse write lock. Failed decoding or a canceled RPC before upload completion publishes nothing. After receiving the complete upload, the server checks current permissions and journals the operation before staging and publishing the table. A matching `erica-request-id` retry with the same target, options, and Arrow payload returns the recorded row count. Reusing the ID with different data is rejected.

### Opt in to warehouse role SQL

`config.with_warehouse_access_admin(handler)` accepts `CREATE ROLE`, `DROP ROLE`, `GRANT/REVOKE ROLE … TO/FROM USER`, and `GRANT/REVOKE USAGE ON NAMESPACE` or `SELECT ON TABLE/VIEW` to or from a role. Send these as statement updates without a transaction or `erica-request-id`. Only warehouse sessions dispatch to this handler. It does not enable prepared updates, data writes, user management, or ownership transfer.

Implement `WarehouseAccessAdmin` to store changes in the host registry. Each call receives the verified principal, the warehouse ID saved at login, and ownership from that catalog only. The host must check current role-management authority and target membership before persisting role changes. For read grants, pass the actor's current `ScopedReadAccess` to `WarehouseAccessContext::authorize_read_grant` and persist the returned native resource UUID, not the SQL name. This enforces ownership and ancestor `USAGE` using the same policy as the native frontend. `require_unowned_role` can guard against deleting or delegating roles that own resources. The host should persist changes transactionally and return their effects through `recheck` on subsequent requests.

To additionally accept `GRANT INSERT ON TABLE inventory.orders TO ROLE writers` and `REVOKE INSERT ON TABLE inventory.orders FROM ROLE writers`, opt in with `with_warehouse_insert_grants()` and implement `WarehouseAccessAdmin::apply_insert_grant`. Use `WarehouseAccessContext::authorize_insert_grant` with the actor's current access from the writing transaction. Only a table owner with ancestor `USAGE` can change this grant. Persist it under the bound warehouse and table UUID, and return it through `ScopedReadAccess::with_insert` only while the role and grant are current. This does not grant SELECT, DELETE, grant delegation, or data-write configuration. Enabled `INSERT … SELECT` still needs SELECT on the sources; both insert forms check current privileges before a journal replay.

Independently opt in to `GRANT DELETE ON TABLE inventory.orders TO ROLE cleaners` and `REVOKE DELETE ON TABLE inventory.orders FROM ROLE cleaners` with `with_warehouse_delete_grants()` and `WarehouseAccessAdmin::apply_delete_grant`. Call `WarehouseAccessContext::authorize_delete_grant` with the actor's current access in the registry transaction; the same native ownership and ancestor `USAGE` rules apply. Persist the returned table UUID only in the bound warehouse and project current grants through `ScopedReadAccess::with_delete`. This grants no read, insert, or delegation authority and does not enable the filtered `DELETE` data path. When that path is independently enabled, it checks current privileges before a new delete or replay.

## Handle host-owned SQL on the same listener

With delegated identity, `config.with_catalog_free_sql(handler)` registers a `controller::CatalogFreeSql` handler. Clients send one `x-rusty-lake-session: catalog-free` header (`controller::SESSION_HEADER`) on the Basic handshake **without** a warehouse header. With `client-cli`, replace the warehouse option in the example above with `--handshake-header x-rusty-lake-session=catalog-free` and send the host command with `--update`. This selects a different session type on the same TLS address, not a fallback for missing or denied warehouse access. Request headers cannot switch session types after login.

The handler authorizes the verified UUID at login, before each RPC, and again before dispatching a statement after receiving its complete request. A denial invalidates an existing session; an authorization error or timeout returns `UNAVAILABLE`. Catalog-free sessions support Flight SQL statement updates and session close only. They cannot query, discover a catalog, use prepared statements, upload data, or redeem tickets. Warehouse sessions do not dispatch to this handler.

The controller passes the SQL, verified UUID, and optional `erica-request-id` without planning the statement or sending it to workers. The host must authorize each operation and own its time limits, idempotency, and recovery.
