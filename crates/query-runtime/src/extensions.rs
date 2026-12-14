use std::{collections::BTreeMap, fmt, sync::Arc};

use anyhow::{ensure, Result};
use ballista_core::registry::BallistaFunctionRegistry;
use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::TableProvider,
    common::{Result as DfResult, TableReference},
    execution::{object_store::ObjectStoreUrl, runtime_env::RuntimeEnv, TaskContext},
    logical_expr::{AggregateUDF, ScalarUDF, WindowUDF},
    object_store::ObjectStore,
    physical_plan::ExecutionPlan,
};
use datafusion_proto::{
    logical_plan::LogicalExtensionCodec, physical_plan::PhysicalExtensionCodec,
};

/// Wire support for custom read-only providers and scan nodes. A standard
/// DataFusion provider/scan needs no connector codec. `None` means the node
/// belongs to another codec. Payloads must be versioned by the connector and
/// contain no credentials; decoders must validate all fields before use.
pub trait ConnectorCodec: Send + Sync + 'static {
    fn encode_table(
        &self,
        _name: &TableReference,
        _table: &dyn TableProvider,
    ) -> DfResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn decode_table(
        &self,
        _payload: &[u8],
        _name: &TableReference,
        _schema: SchemaRef,
        _ctx: &TaskContext,
    ) -> DfResult<Arc<dyn TableProvider>> {
        datafusion::common::not_impl_err!("Connector has no logical table decoder")
    }

    fn encode_scan(&self, _plan: &dyn ExecutionPlan) -> DfResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn decode_scan(
        &self,
        _payload: &[u8],
        _inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        datafusion::common::not_impl_err!("Connector has no physical scan decoder")
    }
}

type StoreFactory = Arc<dyn Fn() -> DfResult<Arc<dyn ObjectStore>> + Send + Sync>;

/// Additions to the shared execution runtime, not replacements for its built-ins.
/// Use the same registrations in the frontend, scheduler and every executor.
#[derive(Clone, Default)]
pub struct ExecutionExtensions {
    scalars: Vec<Arc<ScalarUDF>>,
    aggregates: Vec<Arc<AggregateUDF>>,
    windows: Vec<Arc<WindowUDF>>,
    codecs: BTreeMap<String, Arc<dyn ConnectorCodec>>,
    stores: BTreeMap<String, (ObjectStoreUrl, StoreFactory)>,
    scan_storage: Option<Arc<dyn crate::ScanStorageResolver>>,
    scan_scope_encoder: Option<Arc<crate::ScanScopeEncoder>>,
}

impl fmt::Debug for ExecutionExtensions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Factories and stores can hold credentials. Never format those.
        f.debug_struct("ExecutionExtensions")
            .field("scalar_count", &self.scalars.len())
            .field("aggregate_count", &self.aggregates.len())
            .field("window_count", &self.windows.len())
            .field("codec_count", &self.codecs.len())
            .field("store_count", &self.stores.len())
            .field("has_scan_storage_resolver", &self.scan_storage.is_some())
            .finish()
    }
}

impl ExecutionExtensions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a code-defined scalar or async scalar by name and aliases.
    /// Configuration is local to each process, not encoded into the plan.
    pub fn with_scalar_udf(mut self, udf: ScalarUDF) -> Result<Self> {
        self.validate_function_names(udf.name(), udf.aliases())?;
        self.scalars.push(Arc::new(udf));
        Ok(self)
    }

    /// Register a code-defined aggregate by name and aliases. Each process
    /// must install the same function, including its partial-state schema.
    /// Plans reference the function by name; they do not carry executable code.
    pub fn with_aggregate_udf(mut self, udf: AggregateUDF) -> Result<Self> {
        self.validate_function_names(udf.name(), udf.aliases())?;
        self.aggregates.push(Arc::new(udf));
        Ok(self)
    }

    /// Register a code-defined window function by name and aliases.
    /// Install the same implementation on every process; the plan carries its name.
    pub fn with_window_udf(mut self, udf: WindowUDF) -> Result<Self> {
        self.validate_function_names(udf.name(), udf.aliases())?;
        self.windows.push(Arc::new(udf));
        Ok(self)
    }

    fn validate_function_names(&self, function: &str, aliases: &[String]) -> Result<()> {
        let defaults = BallistaFunctionRegistry::default();
        let mut names = std::collections::BTreeSet::new();
        for name in std::iter::once(function).chain(aliases.iter().map(String::as_str)) {
            validate_name(name)?;
            ensure!(
                name != "embed"
                    && !defaults
                        .scalar_functions
                        .values()
                        .any(|f| f.name() == name || f.aliases().iter().any(|a| a == name))
                    && !defaults
                        .aggregate_functions
                        .values()
                        .any(|f| f.name() == name || f.aliases().iter().any(|a| a == name))
                    && !defaults
                        .window_functions
                        .values()
                        .any(|f| f.name() == name || f.aliases().iter().any(|a| a == name))
                    && !defaults
                        .higher_order_functions
                        .values()
                        .any(|f| f.name() == name || f.aliases().iter().any(|a| a == name))
                    && names.insert(name)
                    && !self
                        .scalars
                        .iter()
                        .any(|f| f.name() == name || f.aliases().iter().any(|a| a == name))
                    && !self
                        .aggregates
                        .iter()
                        .any(|f| f.name() == name || f.aliases().iter().any(|a| a == name))
                    && !self
                        .windows
                        .iter()
                        .any(|f| f.name() == name || f.aliases().iter().any(|a| a == name)),
                "Duplicate or reserved SQL function {name}"
            );
        }
        Ok(())
    }

    /// Use a stable, versioned connector name (for example `partner_v1`).
    pub fn with_connector_codec(mut self, name: &str, codec: impl ConnectorCodec) -> Result<Self> {
        validate_name(name)?;
        ensure!(
            !self.codecs.contains_key(name),
            "Duplicate connector codec {name}"
        );
        self.codecs.insert(name.into(), Arc::new(codec));
        Ok(self)
    }

    /// Register a store at a dedicated scheme/authority, with credentials
    /// resolved locally. The scheduler and workers use it; this does not make
    /// a SQL table or grant anyone access to a source. Do not register a
    /// general-purpose store that can reach unrelated private data.
    pub fn with_object_store(
        mut self,
        url: &str,
        open: impl Fn() -> DfResult<Arc<dyn ObjectStore>> + Send + Sync + 'static,
    ) -> Result<Self> {
        // Do not include parser errors: they can echo a supplied URL.
        let parsed = ObjectStoreUrl::parse(url)
            .map_err(|_| anyhow::anyhow!("Expected a credential-free object store origin"))?;
        // Registry keys deliberately ignore URL user info. Disallow it here
        // so two differently credentialed aliases cannot share a store key.
        let parts = parsed.as_str().split_once("://");
        ensure!(
            parts.is_some_and(|(scheme, authority)| scheme != "file"
                && authority != "/"
                && !authority.contains('@')),
            "Expected a credential-free object store origin"
        );
        let origin: &str = parsed.as_ref();
        ensure!(
            !self.stores.contains_key(origin),
            "Duplicate extension object store"
        );
        self.stores.insert(origin.into(), (parsed, Arc::new(open)));
        Ok(self)
    }

    /// Use a process-local resolver for Lance scans, search reads, and appends.
    /// Configure every eligible executor and keep Ballista private. Other native
    /// Lance operations and unscoped Lance plans are denied on these workers.
    pub fn with_scan_storage_resolver(mut self, resolver: impl crate::ScanStorageResolver) -> Self {
        self.scan_storage = Some(Arc::new(resolver));
        self
    }

    /// Map already authorized Lance provider scopes to downstream lookup keys.
    /// Install only where authorized logical plans are submitted, not on compute.
    pub fn with_scan_scope_encoder(mut self, encoder: Arc<crate::ScanScopeEncoder>) -> Self {
        self.scan_scope_encoder = Some(encoder);
        self
    }

    pub fn logical_codec(&self) -> Arc<dyn LogicalExtensionCodec> {
        let base = self
            .scan_scope_encoder
            .as_ref()
            .map_or_else(lance::logical_codec, |encoder| {
                lance::logical_codec_with_scope_encoder(encoder.clone())
            });
        if self.codecs.is_empty() {
            base
        } else {
            Arc::new(super::codec::LogicalCodec(self.clone(), base))
        }
    }

    pub fn physical_codec(&self) -> Arc<dyn PhysicalExtensionCodec> {
        self.wrap_physical(lance::physical_codec())
    }

    pub(crate) fn executor_physical_codec(
        &self,
        runtime: Option<crate::EmbeddingRuntime>,
    ) -> Arc<dyn PhysicalExtensionCodec> {
        self.wrap_physical(lance::physical_codec_for_executor(
            runtime,
            self.scan_storage.clone(),
        ))
    }

    fn wrap_physical(
        &self,
        base: Arc<dyn PhysicalExtensionCodec>,
    ) -> Arc<dyn PhysicalExtensionCodec> {
        if self.codecs.is_empty() {
            base
        } else {
            Arc::new(super::codec::PhysicalCodec(self.clone(), base))
        }
    }

    pub fn scalar_functions(&self) -> impl Iterator<Item = &Arc<ScalarUDF>> {
        self.scalars.iter()
    }

    pub fn aggregate_functions(&self) -> impl Iterator<Item = &Arc<AggregateUDF>> {
        self.aggregates.iter()
    }

    pub fn window_functions(&self) -> impl Iterator<Item = &Arc<WindowUDF>> {
        self.windows.iter()
    }

    pub(crate) fn codecs(&self) -> &BTreeMap<String, Arc<dyn ConnectorCodec>> {
        &self.codecs
    }

    pub(crate) fn has_stores(&self) -> bool {
        !self.stores.is_empty()
    }

    pub(crate) fn register_stores(&self, runtime: &RuntimeEnv) -> DfResult<()> {
        for (url, factory) in self.stores.values() {
            let store = factory().map_err(|_| {
                datafusion::common::DataFusionError::Execution(
                    "Extension object store unavailable".into(),
                )
            })?;
            if runtime.register_object_store(url.as_ref(), store).is_some() {
                return datafusion::common::plan_err!(
                    "Extension object store would replace an existing store"
                );
            }
        }
        Ok(())
    }
}

pub(crate) fn validate_name(name: &str) -> Result<()> {
    ensure!(
        name.len() <= 63
            && name
                .bytes()
                .next()
                .is_some_and(|c| c.is_ascii_lowercase() || c == b'_')
            && name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_'),
        "Expected a lowercase SQL identifier of at most 63 bytes"
    );
    Ok(())
}
