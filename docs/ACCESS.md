# Users and access

## Choose an access mode

| Mode | What it enforces |
| --- | --- |
| Local loopback, no login | No credentials or grants. Use only for local development. |
| TLS with managed accounts or a password file | Login and session checks. All authenticated users can query and modify warehouse data; object grants are not enforced. |
| Warehouse authorization preview | Managed TLS accounts plus namespace, table, and view grants. Requires a dedicated PostgreSQL control database. |

Do not expose an unauthenticated listener to other hosts. Keep the scheduler, executors, control database, and storage private and accessible only to trusted processes and operators. Flight SQL permissions do not restrict someone who can access the storage or control database directly.

## Enable managed accounts

First configure [PostgreSQL control state](SETUP.md#set-up-durable-postgresql-control-state). Bootstrap the first administrator from a trusted shell. For example, with Bash and `ERICA_CONTROL_DATABASE` configured:

```bash
read -rs -p 'Initial password for alice: ' password; printf '\n' >&2
printf '%s\n' "$password" | ./target/debug/server users bootstrap alice
unset password
```

Add `--auth-managed-users --tls-cert /path/to/server-chain.pem --tls-key /path/to/server-key.pem` to the usual server command. The certificate must match the hostname clients use. Administrator status is explicit, not inferred from the username. For an existing account database, the trusted operator can grant it with `server users grant-admin NAME`; the account must reconnect. Account administration is distinct from warehouse object ownership.

The operator command also supports `create`, `list`, `disable`, `enable`, and `reset-password`. Creating an account or resetting its password reads the password from stdin. Always use the same control database as the server.

For static login instead, add `--auth-users FILE` and the TLS flags. Store one `username verifier` per line with a single space between the fields. Generate each verifier by passing a password on stdin to `server --password-verifier`. Set the file to mode `600` and restart the server to apply changes. Static login cannot be combined with managed accounts or protected mode.

## Connect over TLS

```sh
./target/debug/client-cli --uri https://localhost:50060 --user alice \
  --ca-cert /path/to/ca.pem --password-file /path/to/password \
  'SELECT 1 AS value'
```

Use `--ca-cert` for a private CA; otherwise use the normal certificate trust store. Keep the password file private. `--password-file -` reads stdin for a one-shot command, but cannot be used with `--interactive` since the shell reads SQL from stdin. `FLIGHT_SQL_URI`, `FLIGHT_SQL_USER`, `FLIGHT_SQL_PASSWORD`, and `FLIGHT_SQL_CA_CERT` are environment fallbacks.

For servers that require [a warehouse or session selector](architecture/EMBEDDING_FRONTEND.md#bind-a-session-to-a-warehouse), put `--handshake-header NAME=VALUE` before the SQL or operation flag. It requires an HTTPS login and can be repeated for distinct lowercase `x-*` text headers. These headers are sent only at login, including when the CLI reconnects, not on subsequent requests. Use non-secret values only; command-line arguments are visible to other local processes or can be saved in shell history.

In Python ADBC, pass the credentials and CA using driver options:

```python
from getpass import getpass
from pathlib import Path

from adbc_driver_flightsql import DatabaseOptions, dbapi

with dbapi.connect(
    "grpc+tls://localhost:50060",
    autocommit=True,
    db_kwargs={
        "username": "alice",
        "password": getpass("Flight SQL password: "),
        DatabaseOptions.TLS_ROOT_CERTS.value: Path("/path/to/ca.pem").read_text(),
    },
) as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT 1 AS value")
        print(cursor.fetch_arrow_table())
```

Connect, reuse the connection for your work, and close it when done. Clients using Flight's `CloseSession` release their session immediately; abandoned sessions expire. The server does not refresh login tokens. Reconnect on expiration, but do not blindly repeat a write or resume a partial result. The CLI can reconnect once before a read stream starts. Already admitted work may finish after expiration, close, or revocation.

| Server flag | Default | Meaning |
| --- | ---: | --- |
| `--auth-session-ttl-seconds` | 900 | Session lifetime from login |
| `--auth-max-sessions` | 1024 | Active login sessions, not TCP connections |
| `--auth-max-password-checks` | 2 | Concurrent password verifications |

When all password checks are busy, a login waits up to two seconds for one before it is refused with "Too many concurrent login attempts". The limit protects the server from the cost of password checks, but anyone who can reach the endpoint can keep them busy with wrong passwords. On an exposed endpoint, limit login attempts per client at the firewall or load balancer. Existing sessions are not affected.

## Manage users over Flight SQL

A managed administrator can run `SHOW USERS` as a query and the following commands as updates:

```sql
CREATE USER reporting_app PASSWORD ?;
ALTER USER reporting_app PASSWORD ?;
ALTER USER reporting_app DISABLE;
ALTER USER reporting_app ENABLE;
DROP USER IF EXISTS reporting_app;
```

Bind one nonempty UTF-8 password of at most 1024 bytes to the prepared statement. Do not put it in a SQL literal. For an authenticated ADBC administrator connection:

```python
import getpass
import pyarrow as pa

with conn.cursor() as cursor:
    cursor.adbc_prepare("CREATE USER reporting_app PASSWORD ?")
    password = getpass.getpass("Initial password: ")
    cursor.adbc_statement.bind(pa.record_batch([pa.array([password])], names=["password"]))
    cursor.adbc_statement.execute_update()
```

`SHOW USERS` returns account IDs, names, role and status, not passwords or verifiers. SQL administrators can manage regular accounts, not other administrators. Use the trusted operator CLI for administrator grants and recovery. To rotate a password, use the same Python binding example with `ALTER USER reporting_app PASSWORD ?` and have the application reconnect with the new password. Use an ADBC driver that supports binding for prepared Flight SQL updates. Some Flight SQL SDK convenience APIs send query-style parameter bindings even for updates; a named connection and successful reads do not imply that SDK's password-update binding is compatible.

Disabling an account or resetting its password invalidates existing sessions on their next request. Re-enable requires a fresh login. Dropping an account removes its identity, not its data or write history; recreating a username creates a new account ID. In protected mode, first reassign or drop objects that the account owns. Account changes do not accept warehouse write-retry IDs: check `SHOW USERS` after an uncertain response and verify the account ID before considering another drop. Authentication fails closed if its PostgreSQL connection is unavailable.

## Warehouse authorization preview

Start with a disposable catalog and a dedicated control database. Add `--namespace-authorization-preview` to managed TLS startup. The first protected startup binds that database to the exact catalog root. Ordinary startup with that database, or protected startup against another root, is rejected. Do not bypass the binding by changing databases or using an older server.

Example for a managed administrator with an existing `reporting_app` account:

```sql
CREATE ROLE readers;
GRANT ROLE readers TO USER reporting_app;
CREATE NAMESPACE reports;
CREATE TABLE reports.events (id BIGINT, kind VARCHAR);
GRANT USAGE ON NAMESPACE reports TO ROLE readers;
GRANT SELECT ON TABLE reports.events TO ROLE readers;
```

The app can now query `reports.events` but cannot insert or delete rows. `USAGE` is needed along every ancestor, and `CREATE` governs immediate children. Owners can grant access to their own objects; an administrator does not automatically have data access. A view runs with the caller's permissions: the caller needs access to both the view and its required base tables. Discovery filters the visible objects; it is not a list of all effective privileges.

Verify the setup as `reporting_app`, not just as the administrator: check that `SELECT * FROM reports.events` succeeds, `INSERT INTO reports.events VALUES (1, 'test')` is denied, and discovery contains only visible objects. To grant writes, the owner can grant `INSERT` or `DELETE` on the table; the current implementation also requires `SELECT` on the target. Revoke a role membership with `REVOKE ROLE readers FROM USER reporting_app`, or revoke an object privilege from the original grantee. Access is additive: revoking one grant does not remove access still provided by another role, a direct grant, or ownership. Search and maintenance permissions are described in [Search](SEARCH.md) and [Operations](OPERATIONS.md).

See the [authorization reference](architecture/NAMESPACE_AUTHORIZATION.md) for ownership transfer and adoption, preview limitations, grants, and offline operator inventory. Prepared queries and unused result tickets are rechecked before use. Built-in SQL embeddings and unfiltered operational system views are not enabled in protected sessions.

### Read Parquet and CSV from object storage

Direct file reads are off by default and require the warehouse authorization preview. Set the same four variables in the trusted environments of the server, scheduler, and every executor: `RUSTY_LAKE_FILE_READ_ENDPOINT`, `RUSTY_LAKE_FILE_READ_REGION`, `RUSTY_LAKE_FILE_READ_ACCESS_KEY_ID`, and `RUSTY_LAKE_FILE_READ_SECRET_ACCESS_KEY`. Set an explicit `--work-dir` on each executor. Use a read-only S3-compatible identity that can get objects only from the intended raw-data locations; do not reuse the catalog's key. The endpoint is set by the operator, never by a query. Use HTTPS outside isolated local development.

A managed administrator can grant or revoke file access for an existing role. Users with the role may query a file only if the storage policy also allows it:

```sql
GRANT READ ON STORAGE 's3://raw-data/sales/' TO ROLE readers;

SELECT * FROM read_parquet('s3://raw-data/sales/orders.parquet');
SELECT * FROM read_csv('s3://raw-data/sales/customers.csv');

REVOKE READ ON STORAGE 's3://raw-data/sales/' FROM ROLE readers;
```

A grant covers the exact bucket and a slash-terminated path (including its subfolders). Use `s3://raw-data/` for the whole bucket. Pass a single, literal object URI with the appropriate extension to each table function; CSV requires a header. No listing, globs, alternate endpoints, catalog-bucket reads, stored views, or writes are supported. Publish to stable object keys and do not overwrite files in use: a query does not snapshot an S3 object. A revoked grant blocks new admissions and invalidates prepared reads and unused tickets that no longer have access; a query already in progress may finish.
