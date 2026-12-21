# Code map and extension boundaries

This map describes the implemented baseline, now deployed with matching verified
frontend, scheduler and executor binaries. See [PINNED_BASELINE.md](PINNED_BASELINE.md)
for the architecture contract and editable five-page diagram. Module moves preserve
public crate APIs and existing wire tags; future affected components should still
roll out together.

## One coordinated pipeline

```text
Flight SQL request
  → App::session / read_query
  → DataFusion SQL planner: one complete LogicalPlan
  → SearchBoundaryAnalyzer: bind each local ANN subtree
  → DataFusion optimizer + optional ExactVectorTopK
  → logical codec → Ballista scheduler reanalysis / physical planning
  → LanceProvider::scan → source-specific ExecutionPlan
  → physical codec → Ballista worker → native Lance → Arrow batches
```

`LanceProvider` is the shared SQL-facing read boundary. It delegates to ordinary,
FTS or vector descriptors and their specialized execution nodes. This deliberately
retains reusable components; it does not claim there is only one `TableProvider`
implementation. Metadata/index-command providers are separate from read sources.

### Search composition contract

- A bounded ANN relation needs its **own** `ORDER BY _distance ASC NULLS LAST`
  and literal `LIMIT`. `OFFSET + LIMIT` cannot exceed 10,000.
- Bounded results may be joined to ordinary tables, FTS results or independently
  bounded ANN results. Outer aggregation, filtering and unions remain relational
  operations over those results.
- A limit above a join/union/alias cannot supply a missing bound to an ANN input.
- Local prefilters are bound before ANN candidate selection. Filters outside the
  bounded subtree remain post-filters; truncation never moves across a join.
- Scheduler reanalysis checks the bound, sort, prefilter and scan-level fetch.
  Predicates are compared after the same DataFusion constant simplification,
  rather than rejecting a legitimate `1+1` → `2` optimizer rewrite.
- Exact scored relations retain their full-scan fallback and optional native
  top-k fusion. FTS filtering does not rebuild its scoring corpus: original
  BM25 scores are retained.
- This is composition of search **results**, not ANN over arbitrary joined input.
  Unsupported expressions inside an ANN boundary still fail closed. No new
  `distance` scalar placeholder or SQL rewrite language has been introduced.

## Workspace ownership

### `crates/controller/src/`

| Directory | Responsibility / entry point |
|---|---|
| `configuration/` | dotenv, `App`, session construction and read-only SQL entry |
| `flight/` | Flight SQL protocol dispatch; `handles`, `metadata`, `write`, `ingest`, `status` |
| `catalog/management/` | SQL DDL validation, mutation validation and Arrow ingestion preparation |
| `catalog/indexes.rs` | Both FTS and vector index-command planning; not an FTS query planner |
| `control/` | Local/PostgreSQL ledger adapter, ownership, admission lanes and recovery coordination |
| `tests/` | Frontend unit/integration tests; external PostgreSQL tests stay opt-in |

`lib.rs` exports the [programmatic frontend API](EMBEDDING_FRONTEND.md).
`server.rs` serves one configured warehouse; `maintenance.rs` and `users.rs`
expose typed offline and operator actions. Flight SQL's standard trait
implementation dispatches into responsibility-specific modules.

### `crates/server/src/`

`main.rs` delegates to `cli.rs`. This package owns CLI arguments, terminal I/O,
and Ctrl+C or SIGTERM shutdown, and uses `controller` for serving and operator actions.

### `crates/lance/src/`

| Directory | Responsibility / entry point |
|---|---|
| `catalog/` | Namespace lookup, table operations, registration, write options and guarded catalog publication |
| `table/` | `LanceProvider` routing, ordinary `LanceTable`, fragment-based `LanceScan` |
| `planning/` | `SearchBoundaryAnalyzer`, `ExactVectorTopK`, scheduler session registration and wire compatibility rule |
| `search/vector/` | Vector descriptor, argument validation, table-function registration and native execution |
| `search/fts/` | FTS descriptor/execution, search/index-list functions and shared native index lifecycle |
| `codec/` | Shared version tags plus logical and physical encoding/decoding |
| `write/` | Mutation execution, typed outcomes, positive reconciliation and atomic fixed-slot fencing |
| `storage.rs` | Shared native storage options |

FTS and vector index maintenance currently share the existing `FtsTable`
command descriptor and `search/fts/index.rs`. The name is historical, but its
location and responsibility are explicit. This refactor preserves those recovery
and wire contracts rather than introducing another command framework.

`lib.rs` preserves the public exports consumed by all binaries. Internal aliases
keep cross-domain moves private; new code should use the owning module rather
than adding unrelated functions to the crate root.

### `crates/embedding/src/`

| File | Responsibility |
|---|---|
| `provider.rs` | Provider-neutral profile and batch embedding contract |
| `configuration.rs` | Non-secret profile configuration / dotenv loading |
| `udf.rs` | Batched asynchronous SQL UDF and Arrow output shape |
| `codec.rs` | Bound profile identity transport; never initialize a client |
| `runtime.rs` | Execution-only validation and cached provider invocation |
| `cache.rs`, `cache.sql` | Shared PostgreSQL cache and miss coordination |
| `openai.rs` | Provider SDK adapter and bounded request/response validation |

## Local verification

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace
```

Current recorded local result: **101 tests passed**, **13 external opt-in tests
ignored**, including the default-stack serialization regression. Existing
recovery/codec tests remain part of the local suite. Separate isolated
MinIO/PostgreSQL verification and a main-cluster rollout have also passed; see
[COORDINATED_LIVE_VERIFICATION.md](COORDINATED_LIVE_VERIFICATION.md) and
[MAIN_JOIN_VERIFICATION.md](MAIN_JOIN_VERIFICATION.md). Those later runs did not
make paid embedding calls.

Focused coordinated-planning evidence:

- `crates/lance/tests/mixed_search.rs`: two independent ANN bounds; ANN + FTS +
  ordinary join; score bits; aggregate/postfilter placement; unbounded/tampered scans.
- `crates/lance/tests/ann_relation.rs`: local boundaries, union branches, aliases,
  nested result boundaries and legacy semantics.
- `crates/lance/tests/ann_wire.rs`: scheduler reanalysis, bound/predicate/ordering
  tampering and optimizer-normalized predicates.

These focused Rust tests execute native Lance using temporary local datasets and
exercise logical and physical codecs. The separate live reports cover distributed
two-executor runs; they do not establish multi-host production certification.
