//! Versioned wire tags and codecs shared by every service. Payload bytes are
//! part of the contract, so tags and helper framing live here once.
mod logical;
mod physical;

use std::sync::Arc;

use datafusion::common::Result;
use datafusion_proto::{
    logical_plan::LogicalExtensionCodec, physical_plan::PhysicalExtensionCodec,
};
use serde::Serialize;

use crate::{external, invalid};

const VECTOR_MAGIC: &[u8] = b"erica-lance-vector-exact-v1\0";
const VECTOR_RELATION_MAGIC: &[u8] = b"erica-lance-vector-relation-v1\0";
const VECTOR_ANN_MAGIC: &[u8] = b"erica-lance-vector-bounded-ann-v1\0";
const SCOPED_VECTOR_MAGIC: &[u8] = b"erica-lance-scoped-vector-v1\0";
const FTS_MAGIC: &[u8] = b"erica-lance-fts-v1\0";
const SCOPED_FTS_MAGIC: &[u8] = b"erica-lance-scoped-fts-v1\0";
const SCOPED_FTS_INDEX_MAGIC: &[u8] = b"erica-lance-scoped-fts-index-create-v1\0";
const SCOPED_FTS_OPTIMIZE_MAGIC: &[u8] = b"erica-lance-scoped-fts-index-optimize-v1\0";
const SCOPED_FTS_DROP_MAGIC: &[u8] = b"erica-lance-scoped-fts-index-drop-v1\0";
const MAGIC: &[u8] = b"erica-lance-v1\0";
const SCOPED_MAGIC: &[u8] = b"erica-lance-scoped-v1\0";
const MUTATION_MAGIC: &[u8] = b"erica-lance-mutation-v1\0";
const SCOPED_APPEND_MAGIC: &[u8] = b"erica-lance-scoped-append-v1\0";
// Old schedulers/workers must reject rather than ignore a required creation check.
const GUARDED_APPEND_MAGIC: &[u8] = b"erica-lance-guarded-append-v1\0";
const SCOPED_MAINTENANCE_MAGIC: &[u8] = b"erica-lance-scoped-table-maintenance-v1\0";
const GUARDED_DELETE_MAGIC: &[u8] = b"erica-lance-guarded-delete-v1\0";

/// The capability implied by a scoped logical provider. Storage still checks
/// the physical operation independently when the executor opens the dataset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanOperation {
    Read,
    Write(crate::WriteKind),
    TableMaintenance(crate::MaintenanceKind),
}

/// Assign a wire lookup key to a plan that the trusted caller has already
/// authorized. Arguments are the bound scope, exact dataset URI and operation.
/// Return only a non-credential scope accepted by the receiving resolver.
pub type ScanScopeEncoder = dyn Fn(&str, &str, ScanOperation) -> Result<String> + Send + Sync;

pub fn logical_codec() -> Arc<dyn LogicalExtensionCodec> {
    Arc::new(logical::LogicalCodec::default())
}

/// As `logical_codec`, with a frontend-only mapping of scoped provider keys.
/// Decoders and wire formats are identical; unscoped providers are unchanged.
pub fn logical_codec_with_scope_encoder(
    encoder: Arc<ScanScopeEncoder>,
) -> Arc<dyn LogicalExtensionCodec> {
    Arc::new(logical::LogicalCodec::with_scope_encoder(encoder))
}

pub fn physical_codec() -> Arc<dyn PhysicalExtensionCodec> {
    Arc::new(physical::PhysicalCodec::default())
}

pub fn physical_codec_with_embedding(
    runtime: rusty_lake_embedding::EmbeddingRuntime,
) -> Arc<dyn PhysicalExtensionCodec> {
    physical_codec_for_executor(Some(runtime), None)
}

/// Build the worker codec with process-local services that are not on the wire.
pub fn physical_codec_for_executor(
    embedding: Option<rusty_lake_embedding::EmbeddingRuntime>,
    scan_storage: Option<Arc<dyn crate::ScanStorageResolver>>,
) -> Arc<dyn PhysicalExtensionCodec> {
    Arc::new(physical::PhysicalCodec::new(
        embedding,
        scan_storage.map(crate::storage::ScanStorageHook),
    ))
}

fn fts_payload_tag(buf: &[u8]) -> Option<&'static [u8]> {
    [
        FTS_MAGIC,
        SCOPED_FTS_MAGIC,
        SCOPED_FTS_INDEX_MAGIC,
        SCOPED_FTS_OPTIMIZE_MAGIC,
        SCOPED_FTS_DROP_MAGIC,
        SCOPED_MAINTENANCE_MAGIC,
    ]
    .into_iter()
    .find(|tag| buf.starts_with(tag))
}

fn fts_tag(table: &crate::FtsTable) -> Result<&'static [u8]> {
    table.validate()?;
    Ok(match table.scoped_index_kind() {
        Some(crate::WriteKind::ScopedFtsIndex) => SCOPED_FTS_INDEX_MAGIC,
        Some(crate::WriteKind::ScopedFtsOptimize) => SCOPED_FTS_OPTIMIZE_MAGIC,
        Some(crate::WriteKind::ScopedFtsDrop) => SCOPED_FTS_DROP_MAGIC,
        Some(crate::WriteKind::ScopedMaintenance) => SCOPED_MAINTENANCE_MAGIC,
        _ if table.scan_scope.is_some() => SCOPED_FTS_MAGIC,
        _ => FTS_MAGIC,
    })
}

fn bind_fts(table: crate::FtsTable, tag: &[u8], scope: Option<String>) -> Result<crate::FtsTable> {
    let table = match scope {
        Some(scope)
            if [
                SCOPED_FTS_INDEX_MAGIC,
                SCOPED_FTS_OPTIMIZE_MAGIC,
                SCOPED_FTS_DROP_MAGIC,
                SCOPED_MAINTENANCE_MAGIC,
            ]
            .contains(&tag) =>
        {
            table.with_index_scope(scope)?
        }
        scope => table.with_scan_scope(scope)?,
    };
    if fts_tag(&table)? != tag {
        return Err(invalid("FTS operation and wire tag do not match"));
    }
    Ok(table)
}

fn vector_tag(table: &crate::VectorTable) -> &'static [u8] {
    if table.is_sql_bounded_ann() {
        VECTOR_ANN_MAGIC
    } else if table.is_scored_relation() {
        VECTOR_RELATION_MAGIC
    } else {
        VECTOR_MAGIC
    }
}

// A scoped frame wraps the existing mode tag; stock frames remain byte-for-byte unchanged.
fn encode_vector<T: Serialize>(
    table: &crate::VectorTable,
    value: &T,
    buf: &mut Vec<u8>,
) -> Result<()> {
    encode_vector_with_scope(table, value, table.scan_scope.as_deref(), buf)
}

fn encode_vector_with_scope<T: Serialize>(
    table: &crate::VectorTable,
    value: &T,
    scope: Option<&str>,
    buf: &mut Vec<u8>,
) -> Result<()> {
    let tag = vector_tag(table);
    if let Some(scope) = scope {
        buf.extend_from_slice(SCOPED_VECTOR_MAGIC);
        encode(tag, &(value, scope), buf)
    } else {
        encode(tag, value, buf)
    }
}

struct VectorPayload<'a> {
    tag: &'static [u8],
    bytes: &'a [u8],
    scoped: bool,
}

fn vector_payload(buf: &[u8]) -> Option<VectorPayload<'_>> {
    let inner = buf.strip_prefix(SCOPED_VECTOR_MAGIC);
    let frame = inner.unwrap_or(buf);
    let tag = [VECTOR_ANN_MAGIC, VECTOR_RELATION_MAGIC, VECTOR_MAGIC]
        .into_iter()
        .find(|tag| frame.starts_with(tag))?;
    Some(VectorPayload {
        tag,
        bytes: &frame[tag.len()..],
        scoped: inner.is_some(),
    })
}

impl VectorPayload<'_> {
    fn decode<T: serde::de::DeserializeOwned>(&self) -> Result<(T, Option<String>)> {
        if self.scoped {
            let (value, scope): (T, String) =
                serde_json::from_slice(self.bytes).map_err(external)?;
            Ok((value, Some(scope)))
        } else {
            Ok((serde_json::from_slice(self.bytes).map_err(external)?, None))
        }
    }

    fn validate_mode(&self, table: &crate::VectorTable) -> Result<()> {
        if self.tag != vector_tag(table) {
            return Err(invalid("Vector provider mode does not match wire tag"));
        }
        Ok(())
    }
}

fn encode<T: Serialize>(tag: &[u8], value: &T, buf: &mut Vec<u8>) -> Result<()> {
    buf.extend_from_slice(tag);
    serde_json::to_writer(buf, value).map_err(external)
}
fn decode<T: serde::de::DeserializeOwned>(tag: &[u8], buf: &[u8]) -> Result<T> {
    let payload = buf
        .strip_prefix(tag)
        .ok_or_else(|| invalid("Unsupported Lance codec version"))?;
    serde_json::from_slice(payload).map_err(external)
}
