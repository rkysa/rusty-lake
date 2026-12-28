# Set up rusty-lake

Choose [Docker Compose](DOCKER.md) for a single-host quickstart or a protected TLS deployment. The instructions below build and run the binaries directly.

Install Rust 1.98 or newer, a native compiler/linker, and `protoc` with the standard Protobuf `.proto` files. On Debian or Ubuntu, install `build-essential`, `protobuf-compiler`, and `libprotobuf-dev`. Check `rustc --version` and `protoc --version` before building:

```sh
git clone https://github.com/rkysa/rusty-lake.git
cd rusty-lake
cargo build --locked --workspace
```

To build a specific published release, check out its tag before running `cargo build` (for example, `git checkout v0.1.1`). The `server --version` and `client-cli --version` commands report the version of the binary you built.

No Docker, PostgreSQL, or object store is needed for the local quickstart. For package installation from a source checkout, `cargo install --locked --path crates/client-cli` installs just the CLI; the server side still needs all three matching binaries.

Use the `server`, `scheduler`, `executor`, and `client-cli` binaries from `target/debug/`. Use binaries from the same revision; a stock Ballista binary does not have rusty-lake's Lance codecs. Run each binary with `--help` for its configuration options.

## Run locally

Run these commands from the repository root in three terminals. If you already have PostgreSQL settings in exported variables or a `.env`, run the quickstart in a clean shell and directory with no inherited database setting or ancestor `.env`, and use absolute binary paths. A different working directory alone does not clear exported variables. Set dedicated data and journal paths when testing; the examples use `$HOME/.local/share/rusty-lake`.

**1. Scheduler**

```sh
./target/debug/scheduler \
  --bind-host 127.0.0.1 --external-host 127.0.0.1 --bind-port 51050
```

**2. Executor**

```sh
./target/debug/executor \
  --bind-host 127.0.0.1 --external-host 127.0.0.1 \
  --scheduler-host 127.0.0.1 --scheduler-port 51050 \
  --bind-port 51051 --bind-grpc-port 51052 --concurrent-tasks 1
```

**3. Flight SQL server**

```sh
mkdir -p "$HOME/.local/share/rusty-lake/warehouse"
./target/debug/server \
  --scheduler df://127.0.0.1:51050 \
  --catalog-root "$HOME/.local/share/rusty-lake/warehouse" \
  --state-dir "$HOME/.local/share/rusty-lake/control" \
  --flight-bind 127.0.0.1:50060
```

Verify the endpoint with `./target/debug/client-cli 'SELECT 1 AS value'`; it should return one row with `value = 1`. Then run the [table and query example](../README.md#examples) to verify a write and a read through a worker. If a query waits or fails, check that the executor registered with the same scheduler address and that the server and worker can read the same absolute path. Stop accepting work and drain requests before shutdown, then stop the server, executors, and scheduler in that order. Keep the catalog and control state across restarts. Without a PostgreSQL control database, `--state-dir` selects the local write journal (default `.erica-state`); preserve it on a durable volume if you use containers.

For a second local executor, use unused ports such as `--bind-port 51061 --bind-grpc-port 51062`. All processes that read the local warehouse must see the same filesystem path. A second executor is not a second warehouse.

## Use shared object storage

Create an S3-compatible bucket and use `--catalog-root s3://YOUR_BUCKET/warehouse`. The bucket must exist; the warehouse prefix may be new. For a local MinIO instance, export these settings in the server and **every executor** shell:

```sh
export S3_ENDPOINT=http://localhost:9000
export S3_REGION=us-east-1
export S3_ACCESS_KEY_ID=YOUR_ACCESS_KEY
export S3_SECRET_ACCESS_KEY=YOUR_SECRET_KEY
export S3_ALLOW_HTTP=true
```

Use the HTTP override only for a trusted development environment. Use HTTPS for shared storage and do not commit the real credentials. When processes run on separate hosts, use addresses each host can reach, including the scheduler and executor advertised addresses. The scheduler does not need warehouse storage credentials for the built-in Lance path. Keep scheduler and worker endpoints private; clients should connect only to the Flight SQL server.

## Set up durable PostgreSQL control state

Create an empty PostgreSQL database, for example `erica_control`. Set its connection settings in the server environment or the nearest `.env` file:

```dotenv
PG_HOST=localhost
PG_PORT=5432
PG_USER=YOUR_USER
PG_PASSWORD=YOUR_PASSWORD
ERICA_CONTROL_DATABASE=erica_control
```

Protect the file with `chmod 600 .env`. The server does not override already exported variables with values from the file. It initializes its control schema when it starts. The current PostgreSQL client does not use TLS; keep its traffic on a trusted private network. This database holds control records rather than analytical tables.

The server acquires exclusive ownership for the catalog root; this is not active-active serving. Use the same root and control database on restart. Managed user login requires PostgreSQL, and the [authorization preview](ACCESS.md#warehouse-authorization-preview) requires a dedicated database bound to one catalog root. Do not switch control databases or fall back to a new local journal to work around a pending operation.

For moving an existing local journal, `server --import-local-state` has a narrow offline path into an empty PostgreSQL ledger. Stop the server, use the same catalog root, pass the original `--state-dir` and target `--control-database`, and preserve the original journal. This is not a merge of two ledgers.

## Next steps

- [Look up settings and defaults by process](CONFIGURATION.md).
- [Connect clients and load data](SQL.md).
- [Enable TLS and manage accounts](ACCESS.md).
- [Enable optional search embeddings](SEARCH.md#generate-embeddings-in-sql).
- [Inspect writes and maintain tables](OPERATIONS.md).
