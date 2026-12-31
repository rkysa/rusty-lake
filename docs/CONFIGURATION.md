# Configuration reference

Start with [Setup](SETUP.md) to run the binaries directly, or [Docker Compose](DOCKER.md) for a container deployment. Keep all rusty-lake binaries on the same revision. `--help` on each binary lists the complete set of options, including the underlying Ballista tuning knobs.

## Process settings

| Process | Needs access to | Does not need in a standard deployment |
|---|---|---|
| `server` | Scheduler and executor results, warehouse storage, control PostgreSQL if configured, TLS key and account settings if enabled | Embedding provider API key |
| `scheduler` | Executors' advertised services and its own private listener | Warehouse storage credentials, user account database, embedding provider |
| `executor` | Scheduler, peers' advertised services, warehouse storage, writable local scratch; embedding cache and provider if used | Control database credentials unless reused for the embedding cache; TLS server private key |
| `client-cli` or Flight SQL application | Flight SQL server, and a trusted CA and login when configured | Direct access to the scheduler, warehouse storage, or PostgreSQL |

The server loads the nearest `.env` from its working directory or an ancestor, without overriding exported variables. The embedding runtime separately loads its configuration. Instead of a `.env`, you can inject the same variables with a secrets runner such as `dopbase run -- <command>`; injected variables take precedence, and a `.env` that is still present fills in only the missing ones. **Export S3 variables for both the server and each worker**; do not rely on the embedding runtime to load storage settings. `PG_*` names below are rusty-lake's settings, not the standard `PGHOST`/`PGUSER` names used by `psql`.

### Flight SQL server

| Setting | Default | What to set |
|---|---|---|
| `--catalog-root` or `LANCE_CATALOG_ROOT` | Required | An absolute local path or `s3://bucket/prefix` |
| `--scheduler` or `BALLISTA_SCHEDULER` | `df://127.0.0.1:51050` | The private Ballista scheduler endpoint |
| `--flight-bind` | `127.0.0.1:50060` | The client-facing bind address; non-loopback requires authentication |
| `--control-database` or `ERICA_CONTROL_DATABASE` | Not set | Name of the pre-created PostgreSQL control database; when absent use a local journal |
| `--state-dir` | `.erica-state` | Persistent local journal path; not the warehouse data path |
| `--execution-timeout-seconds` | `60` | Limits write execution, read startup, and each wait for the next batch; not a total wall-clock limit for streaming reads. A timed-out write may already be committed. |
| `--max-upload-bytes` | `4294967296` (4 GiB) | Cumulative Flight payload limit per ingestion, separate from per-message and client limits |

See [Users and access](ACCESS.md) for login, TLS and session flags. See [Operations](OPERATIONS.md) for offline flags. Uploads use the server's temporary filesystem for an Arrow spool; budget disk for concurrent uploads as well as warehouse storage. The server accepts up to 64 MiB per incoming Flight message; a client's own limit can be lower. Use smaller Arrow batches if a message is too large. Raising the cumulative upload limit does not change the per-message limit.

### Scheduler and executors

The setup guide explicitly assigns ports rather than using Ballista's raw defaults. Configure these as a set:

| Purpose | Settings | Setup guide example |
|---|---|---|
| Scheduler listener | `scheduler --bind-host`, `--bind-port`, `--external-host` | Loopback, port `51050` |
| Worker connects to scheduler | `executor --scheduler-host`, `--scheduler-port` | `127.0.0.1` and `51050` |
| Worker task and result services | `executor --bind-host`, `--external-host`, `--bind-port`, `--bind-grpc-port` | Loopback, Flight `51051`, gRPC `51052`; executor health defaults to gRPC port + 1 |
| Scheduling policy | Scheduler `--scheduler-policy` and worker `--task-scheduling-policy` | Match them on all processes; default `push-staged` |
| Worker capacity | `--concurrent-tasks`, optional `--memory-pool-size` | Start with one task slot per worker; tune with measurements. This pool is not a cap on total process memory. |
| Worker scratch | `--work-dir` | If supplied, create a distinct, writable directory for each worker before starting. Do not use the warehouse prefix as scratch. |

Use a private network and reachable advertised addresses for a multi-host deployment. Do not advertise loopback to a process on another host. Internal scheduler and executor endpoints are not protected by Flight SQL user login; this includes intermediate shuffle data and final output on workers. Restrict endpoint and scratch access to trusted cluster services and operators. Separate job directories are not tenant access controls. Use worker and scheduler logs and, if enabled, the **private** scheduler API (`/api/executors`, `/api/jobs`) for diagnosis. Treat job records as diagnostic state, not the durable write ledger.

## Storage and PostgreSQL

| Storage setting | Purpose |
|---|---|
| `S3_ENDPOINT`, `S3_REGION` | S3-compatible endpoint and signing region; include the scheme in a custom endpoint |
| `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | Storage identity's credentials; keep off the command line and out of checked-in files |
| `S3_SESSION_TOKEN` | Token when required by temporary credentials |
| `S3_ALLOW_HTTP` | Set `true` only for trusted development storage with an HTTP endpoint |

Provision the bucket and access first. The identity needs to list/read the warehouse prefix and write its data and metadata; destructive cleanup also needs deletion access. S3-compatible storage needs to honor the conditional writes used to publish a single Lance manifest version. Use a different prefix and control state for test warehouses.

| PostgreSQL setting | Default or requirement |
|---|---|
| `PG_HOST`, `PG_PORT` | `127.0.0.1` for control (`localhost` for the cache), `5432` |
| `PG_USER`, `PG_PASSWORD` | `postgres`, no nonempty password by default. Set the actual database role and credentials. |
| `ERICA_CONTROL_DATABASE` | Optional name for the server; use a dedicated database for protected mode |
| `EMBEDDING_CACHE_DATABASE` | Cache database name; falls back to `ERICA_CONTROL_DATABASE`, then `erica_control` |
| `EMBEDDING_CACHE_PG_HOST`, `EMBEDDING_CACHE_PG_PORT`, `EMBEDDING_CACHE_PG_USER`, `EMBEDDING_CACHE_PG_PASSWORD` | Override the matching `PG_*` settings for workers' cache connections |

Provision database access with rights to initialize the required schemas and use their tables. The control connection and optional embedding cache currently use PostgreSQL without TLS. Keep them on an appropriately trusted private connection. Using the same database for caching and control is optional; the cache does not own or replace the control ledger. See [embedding profile settings](SEARCH.md#generate-embeddings-in-sql) and [restart and recovery](OPERATIONS.md).
