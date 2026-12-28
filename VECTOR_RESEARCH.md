# Vector search with Lance and Ballista: implementation research

## Verdict

Use Lance's native vector scanner and native index builders, exposed as a DataFusion search table provider and serialized to Ballista executors. Start with externally supplied vectors and exact search. Add manually managed ANN indexes only after correctness and recovery tests. Keep automatic indexing deferred.

This is a recommended connector design, not an existing standardized Lance–Ballista vector protocol. Arrow defines the data representation; Flight SQL transports queries/results; our search function and plan payload would be application-specific extensions. No vector implementation, benchmark, external-service test, or service restart was performed for this research.

## Version boundary

The workspace pins Lance 14.0.3, DataFusion 54.2.0 and Ballista 54.1.0 in `Cargo.toml:14–25`. Documentation is rolling and can describe newer releases. In particular, the current LanceDB vector guide explicitly associates calibrated search-effort routing tiers with Lance 15.0.0-beta.11 or later. Do not promise those recall targets on our version. A method existing in 14.0.3 does not imply newer behavior or performance guarantees.

## 1. Data and embedding contract

Recommended initial representation:

- One explicit vector column: Arrow `FixedSizeList<Float32, D>`.
- A stable application ID, plus ordinary metadata/text columns.
- Caller-generated query and document embeddings; no embedding API calls inside executor tasks.
- A declared embedding contract: model/version or deployment identity, dimension, preprocessing, and distance metric. Where providers use distinct document/query encoders, require their documented compatible pair.

Persist that contract in application-owned metadata or explicit columns; Lance does not validate the semantic compatibility of embedding models. Equal dimensions are insufficient. Changing models should create a separate vector column/table or a deliberate re-embedding migration, not silently mix spaces.

Validate dimensions, finite values, null policy and requested metric on ingestion and query. For a deliberately narrow first version, reject null vectors/null elements and NaN/infinity; reject zero-norm vectors for cosine. These are proposed service rules, not a claim that Lance rejects every such value itself. Convert external API numbers to Float32 deliberately and test overflow after conversion.

Choose the metric recommended by the model. Do not silently normalize vectors for every metric: normalization changes dot-product magnitude semantics. Make metric selection explicit rather than depending on index-sensitive defaults.

OpenAI or another API can run entirely in the caller. This keeps credentials, inference latency, rate limits and potentially repeated billable calls outside Ballista task retries. If embedding inference is later integrated, give it a separate, explicitly managed ingestion/inference boundary.

## 2. Query boundary: a search relation, not a scalar UDF

A conceptual SQL surface could be a `vector_search(...)` table function carrying table, column, query vector, k, metric and exact/ANN mode. This syntax is proposed, not implemented or standardized. Flight SQL does not prescribe a vector-search function name.

Recommended execution:

```text
Caller supplies query vector
  → Flight SQL / frontend resolves table snapshot
  → DataFusion logical search provider
  → Ballista logical + physical codec
  → one executor opens that exact Lance version
  → native Scanner::nearest / stream
  → Arrow results with _distance
```

Do not implement the main indexed path as a per-row distance UDF followed by SQL sorting: that alone does not instruct Lance to use its ANN index.

Serialize the query vector, column, k, metric, exact/ANN controls, snapshot URI/version and projection. For pushed prefilters, serialize validated expressions using the existing expression-codec pattern, not ad hoc string concatenation. Resolve through our catalog, not a user-supplied arbitrary storage URI. Decode with schema/type/bounds checks on every participant. Keep codec versions consistent across frontend, scheduler and executors.

Pin the dataset version for the entire query, including any row fetch/reranking. Fresh queries can see later writes; prepared queries may retain an older snapshot. A worker should not silently replace the planned version with latest.

Return `_distance`, with documented metric semantics. L2 is squared Euclidean distance; smaller distance is closer. Quantized ANN distances can be estimates. Full-vector refinement improves distance fidelity for selected candidates but does not turn ANN into exact search. Do not advertise physical output ordering to DataFusion unless the execution plan actually guarantees it; callers needing ordered SQL results should request `ORDER BY _distance` (and a stable ID for ties).

## 3. Filtering is the largest semantic trap

Native Lance's pinned scanner initializes `prefilter: false`. LanceDB's higher-level API documents prefiltering as its default. Copying a LanceDB example without setting Lance's native option can produce different answers.

These are different operations:

1. Nearest 10 documents **within** `category = 'science'`.
2. Nearest 10 documents overall, **then** discard non-science documents.

The second can return fewer than 10 even if many eligible documents exist. Oversampling is not a general correctness substitute for prefiltering.

Define an explicit validated prefilter in the search contract and call native `filter_expr(...).prefilter(true)` for it. Outer SQL `WHERE` on the returned top-k relation remains a postfilter unless an intentional, semantics-preserving contract says otherwise. Do not let opportunistic optimizer pushdown change the meaning of the table function. Unsupported expressions must be rejected for a requested prefilter, or documented as postfilters—not silently mislabeled exact pushdown.

Keep security/tenant authorization separate: a metadata search filter is not authorization. Predicates on computed `_distance`, joins and aggregates cannot all be treated as ordinary pre-retrieval row filters. Test their placement explicitly.

Our current `FtsTable::scan` ignores filters and limit (`crates/lance/src/fts.rs:147–155`). That is a useful skeleton for execution/serialization, not a correct vector-prefilter implementation to copy unchanged.

## 4. Ballista distribution: start with one whole-table search task

Use one search partition initially, as current FTS does (`crates/lance/src/fts.rs:167–175`). Lance may use threads and internal partitions within that executor, but this is not multi-host ANN search.

Do not reuse the ordinary one-fragment-per-partition `LanceScan` unchanged. A whole-table top-k scan on every worker duplicates work/results, while independent fragment top-k output requires a global merge. The pinned scanner also restricts fragment-scoped nearest queries unless using its prefilter path (`Scanner::nearest`, cited below).

A future distributed exact design can split eligible rows into disjoint shards, compute exact local top-k, then global top-k under the same metric and deterministic tie-breaker. With complete disjoint coverage and a common snapshot, the union of local top-k contains the global top-k. This property does not establish ANN recall, safe segment scoping, or correctness of quantized scores across independently configured shards.

Implement multi-host ANN only after proving index/fragment scope, no duplicated coverage, candidate merging/refinement, deletion masks, and scheduler partition mapping/retries. Current Ballista docs describe `PartitionSliceableResolver`; that API was not found in our pinned Ballista 54.1.0 source and must not be assumed available. Use our version's actual task model or separately justify an upgrade.

## 5. Index lifecycle and recovery

Exact search (`use_index(false)`) is the baseline, not merely a fallback. First support it over multiple fragments with append/delete and filters.

For ANN, the pinned SDK has IVF_FLAT, IVF_PQ and IVF_RQ constructors. IVF_FLAT is a relatively simple initial integration candidate without vector quantization, but still uses IVF routing and can miss neighbors. Current Lance guidance recommends IVF_RQ for many workloads; benchmark it against IVF_FLAT/PQ on our data before selecting a deployment default. Do not hard-code example partition counts as universal settings.

Expose bounded controls such as nprobes and refinement after the basic path works. Check explicit metric/index compatibility. Report the actual plan/index used so a silent exact fallback does not masquerade as fast ANN.

Create, drop and manual optimize must use the existing PostgreSQL ownership, per-table lanes, durable operation identity and fixed-slot Lance recovery protocol. Index artifacts may be staged, but publication must retain the tagged, guarded commit. Our binder currently recognizes `FtsTable` specifically (`crates/lance/src/recovery.rs:36–74`); a new vector provider is NOT automatically covered by existing recovery. Extend that path explicitly, including tagged no-op optimization and replay/fence checks.

By default, Lance searches indexed rows plus unindexed appended data. Keep that behavior. `fast_search` deliberately skips unindexed data and should not be a hidden default. Deletions must affect fresh search results before index optimization. Manual optimization adds coverage; distribution drift may require retraining, a separate measured decision. Automatic maintenance remains out of scope.

Distributed index builds are a separate feature from distributed queries. Lance's guide describes worker builds, segment merges, and a final commit, but leaves scheduling to the caller. Do not assume all current segment APIs exist in the pinned release.

## 6. Resource management and acceptance tests

Reuse a bounded per-executor Lance Session/index cache rather than creating unrelated cold caches for every request. Share caches without sharing mutable latest-version state: retain snapshot-specific Dataset handles. Coordinate cache limits, Lance CPU/I/O concurrency, scan batches and concurrent Ballista slots. Ballista task slots alone do not bound native index training RAM or internal thread pools. Measure MinIO cold and warm runs separately; avoid fetching vector/media payloads when only IDs/distances are needed.

Required tests before claiming the feature works:

1. Hand-checkable exact distances/ranking for L2, cosine and dot; ties, k greater than eligible rows, empty table, null/nonfinite/wrong dimensions.
2. Typed Float32 fixed-size-vector ingestion and query values through Flight SQL, actual Ballista codecs and executors—not only local Lance.
3. Prefilter versus postfilter adversarial cases; projection without vector, `_distance` collision rejection, joins/outer LIMIT semantics.
4. Multiple fragments, appended nearest row before optimization, deletion of the nearest row, version-pinned reads and restart.
5. ANN Recall@k against exact search using the same snapshot/metric/filter; representative queries and selective filters. Record p50/p95 latency, memory, I/O and cold/warm cache state. Handle ties explicitly in recall scoring.
6. Index create/drop/optimize/no-op recovery through PostgreSQL and Ballista: lost reply, old worker versus fence, same-request-ID replay and scheduler loss. Existing FTS tests demonstrate a pattern, not coverage of new vector code.

Implementation order: **typed vectors + exact search → guarded manual ANN lifecycle → measured tuning**. Hybrid fusion, automatic inference, automatic maintenance and distributed ANN are separate later decisions.

## Evidence: pinned source and primary docs

Pinned registry source inspected under `$CARGO_HOME/registry/src/index.crates.io-1949cf8c6b5b557f/` (`CARGO_HOME` defaults to `~/.cargo`):

- `lance-14.0.3/src/dataset/scanner.rs:1669` prefilter false; `:2106` filter_expr; `:2324–2444` nearest validation and query setup; `:2470` nprobes; `:2595` refine; `:2603` distance_metric; `:2637` use_index. [Versioned source](https://docs.rs/lance/14.0.3/src/lance/dataset/scanner.rs.html).
- `lance-14.0.3/src/index/vector.rs:295,326,353`: IVF_FLAT/PQ/RQ constructors. `lance-14.0.3/src/index/create.rs:130,171,177`: fragment-scoped build, transaction properties, uncommitted build.
- `lance-14.0.3/src/dataset/builder.rs:190,214,527`: byte-sized cache controls and with_session.
- `datafusion-sql-54.2.0/src/planner.rs:665–676`: fixed-size SQL array type conversion. This is not yet an end-to-end proof of our SQL DDL/ingestion vector support.

Primary documentation:

1. [Native Lance vector search](https://lance.org/guide/vector_search/) — scanner semantics, metric/index controls, fallback and maintenance.
2. [Lance DataFusion integration](https://lance.org/integrations/datafusion/) — provider, projection/filter and streaming extension pattern; not a turnkey Ballista vector connector.
3. [Extending Ballista](https://datafusion.apache.org/ballista/user-guide/extending-components.html) — codecs and custom-node partition responsibilities; rolling API caveat above.
4. [Native distributed indexing](https://lance.org/guide/distributed_indexing/) — storage APIs versus caller orchestration responsibilities.
5. [Lance performance guide](https://lance.org/guide/performance/) — caching, internal concurrency and index-training resource requirements; rolling defaults are not deployment sizing guarantees.

OpenAI's embedding guide was searched and fetched, but the fetch returned a login landing page, so this report does not rely on it for model-specific dimensions or normalization claims. No model API calls were made.
