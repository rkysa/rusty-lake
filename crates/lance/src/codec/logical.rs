use std::{borrow::Cow, fmt, sync::Arc};

use ballista_core::serde::BallistaLogicalExtensionCodec;
use datafusion::{
    catalog::TableProvider,
    common::{Result, TableReference},
    execution::TaskContext,
    logical_expr::{Extension, LogicalPlan},
};
use datafusion_proto::logical_plan::LogicalExtensionCodec;

use super::{
    bind_fts, decode, encode, encode_vector_with_scope, fts_payload_tag, fts_tag, vector_payload,
    ScanOperation, ScanScopeEncoder, FTS_MAGIC, GUARDED_APPEND_MAGIC, GUARDED_DELETE_MAGIC, MAGIC,
    SCOPED_MAGIC,
};
use crate::{
    invalid, mutation::ScopedDelete, storage::validate_scan_scope, LanceTable, Snapshot, WriteKind,
};

#[cfg(test)]
mod tests;

#[derive(Default)]
pub(super) struct LogicalCodec {
    fallback: BallistaLogicalExtensionCodec,
    encode_scope: Option<Arc<ScanScopeEncoder>>,
}

impl fmt::Debug for LogicalCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceLogicalCodec").finish_non_exhaustive()
    }
}

impl LogicalCodec {
    pub(super) fn with_scope_encoder(encode_scope: Arc<ScanScopeEncoder>) -> Self {
        Self {
            encode_scope: Some(encode_scope),
            ..Self::default()
        }
    }

    fn wire_scope<'a>(
        &self,
        scope: Option<&'a str>,
        uri: &str,
        operation: ScanOperation,
    ) -> Result<Option<Cow<'a, str>>> {
        Ok(match (scope, &self.encode_scope) {
            (Some(scope), Some(encode_scope)) => {
                let mapped = encode_scope(scope, uri, operation)?;
                validate_scan_scope(&mapped)?;
                Some(Cow::Owned(mapped))
            }
            (scope, _) => scope.map(Cow::Borrowed),
        })
    }

    fn encode_vector(&self, table: &crate::VectorTable, buf: &mut Vec<u8>) -> Result<()> {
        let scope = self.wire_scope(
            table.scan_scope.as_deref(),
            &table.snapshot.uri,
            ScanOperation::Read,
        )?;
        encode_vector_with_scope(table, table, scope.as_deref(), buf)
    }

    fn encode_fts(&self, table: &crate::FtsTable, buf: &mut Vec<u8>) -> Result<()> {
        let tag = fts_tag(table)?;
        let operation = if let crate::fts::Operation::MaintenanceScoped(action) = &table.operation {
            ScanOperation::TableMaintenance(action.kind())
        } else if table.is_write() {
            ScanOperation::Write(table.scoped_index_kind().unwrap_or(WriteKind::Index))
        } else {
            ScanOperation::Read
        };
        match self.wire_scope(table.scan_scope.as_deref(), &table.snapshot.uri, operation)? {
            Some(scope) => encode(tag, &(table, scope), buf),
            None => encode(tag, table, buf),
        }
    }

    fn encode_table(&self, table: &LanceTable, buf: &mut Vec<u8>) -> Result<()> {
        table.snapshot.validate_scope(table.scan_scope.as_deref())?;
        let operation = if table.scoped_delete.is_some() {
            ScanOperation::Write(WriteKind::ScopedDelete)
        } else if table.snapshot.append_creation.is_some() {
            ScanOperation::Write(WriteKind::Dml)
        } else {
            ScanOperation::Read
        };
        let scope = self.wire_scope(table.scan_scope.as_deref(), &table.snapshot.uri, operation)?;
        if let Some(delete) = &table.scoped_delete {
            delete.validate(&table.snapshot)?;
            let scope = scope.ok_or_else(|| invalid("Guarded DELETE requires scoped storage"))?;
            return encode(GUARDED_DELETE_MAGIC, &(&table.snapshot, scope, delete), buf);
        }
        match (scope, &table.snapshot.append_creation) {
            (Some(scope), Some(_)) => encode(GUARDED_APPEND_MAGIC, &(&table.snapshot, scope), buf),
            (Some(scope), None) => encode(SCOPED_MAGIC, &(&table.snapshot, scope), buf),
            (None, None) => encode(MAGIC, &table.snapshot, buf),
            (None, Some(_)) => Err(invalid("Guarded append requires scoped storage")),
        }
    }
}

impl LogicalExtensionCodec for LogicalCodec {
    fn try_encode_udf(
        &self,
        node: &datafusion::logical_expr::ScalarUDF,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        if rusty_lake_embedding::encode_udf(node, buf)? {
            Ok(())
        } else {
            self.fallback.try_encode_udf(node, buf)
        }
    }
    fn try_decode_udf(
        &self,
        name: &str,
        buf: &[u8],
    ) -> Result<Arc<datafusion::logical_expr::ScalarUDF>> {
        match rusty_lake_embedding::decode_udf(name, buf)? {
            Some(udf) => Ok(udf),
            None => self.fallback.try_decode_udf(name, buf),
        }
    }
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> Result<Extension> {
        self.fallback.try_decode(buf, inputs, ctx)
    }
    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> Result<()> {
        self.fallback.try_encode(node, buf)
    }
    fn try_decode_table_provider(
        &self,
        buf: &[u8],
        table_ref: &TableReference,
        schema: arrow_schema::SchemaRef,
        ctx: &TaskContext,
    ) -> Result<Arc<dyn TableProvider>> {
        if let Some(payload) = vector_payload(buf) {
            let (mut table, scope): (crate::VectorTable, _) = payload.decode()?;
            table.scan_scope = scope;
            table.validate()?;
            payload.validate_mode(&table)?;
            if table.schema() != schema {
                return Err(invalid("Vector provider schema mismatch"));
            }
            return Ok(Arc::new(crate::LanceProvider::vector(table)));
        }
        if let Some(tag) = fts_payload_tag(buf) {
            let (table, scope) = if tag == FTS_MAGIC {
                (decode(tag, buf)?, None)
            } else {
                let (table, scope) = decode(tag, buf)?;
                (table, Some(scope))
            };
            let table = bind_fts(table, tag, scope)?;
            if table.schema() != schema {
                return Err(invalid("FTS provider schema mismatch"));
            }
            return if table.is_search() {
                Ok(Arc::new(crate::LanceProvider::fts(table)?))
            } else {
                Ok(Arc::new(table))
            };
        }
        let guarded = buf.starts_with(GUARDED_APPEND_MAGIC);
        let (snapshot, scan_scope, scoped_delete): (Snapshot, _, _) =
            if buf.starts_with(GUARDED_DELETE_MAGIC) {
                let (snapshot, scope, delete): (Snapshot, String, ScopedDelete) =
                    decode(GUARDED_DELETE_MAGIC, buf)?;
                delete.validate(&snapshot)?;
                (snapshot, Some(scope), Some(delete))
            } else if guarded || buf.starts_with(SCOPED_MAGIC) {
                let tag = if guarded {
                    GUARDED_APPEND_MAGIC
                } else {
                    SCOPED_MAGIC
                };
                let (snapshot, scope): (Snapshot, String) = decode(tag, buf)?;
                (snapshot, Some(scope), None)
            } else if buf.starts_with(MAGIC) {
                (decode(MAGIC, buf)?, None, None)
            } else {
                return self
                    .fallback
                    .try_decode_table_provider(buf, table_ref, schema, ctx);
            };
        snapshot.validate()?;
        snapshot.validate_scope(scan_scope.as_deref())?;
        if snapshot.append_creation.is_some() != guarded {
            return Err(invalid("Invalid guarded append provider"));
        }
        if snapshot.schema != *schema {
            return Err(invalid("Lance provider schema mismatch"));
        }
        Ok(Arc::new(crate::LanceProvider::table(LanceTable {
            snapshot,
            scan_scope,
            scoped_delete,
        })))
    }
    fn try_encode_table_provider(
        &self,
        table_ref: &TableReference,
        node: Arc<dyn TableProvider>,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        if let Some(provider) = node.downcast_ref::<crate::LanceProvider>() {
            if let Some(table) = provider.as_vector() {
                return self.encode_vector(table, buf);
            }
            if let Some(table) = provider.as_fts() {
                return self.encode_fts(table, buf);
            }
            let table = provider
                .as_table()
                .ok_or_else(|| invalid("Unknown Lance provider mode"))?;
            return self.encode_table(table, buf);
        }
        if let Some(table) = node.downcast_ref::<crate::VectorTable>() {
            self.encode_vector(table, buf)
        } else if let Some(table) = node.downcast_ref::<crate::fts::FtsTable>() {
            self.encode_fts(table, buf)
        } else if let Some(table) = node.downcast_ref::<LanceTable>() {
            self.encode_table(table, buf)
        } else {
            self.fallback
                .try_encode_table_provider(table_ref, node, buf)
        }
    }
    fn try_decode_file_format(
        &self,
        buf: &[u8],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn datafusion::datasource::file_format::FileFormatFactory>> {
        self.fallback.try_decode_file_format(buf, ctx)
    }
    fn try_encode_file_format(
        &self,
        buf: &mut Vec<u8>,
        node: Arc<dyn datafusion::datasource::file_format::FileFormatFactory>,
    ) -> Result<()> {
        self.fallback.try_encode_file_format(buf, node)
    }
}
