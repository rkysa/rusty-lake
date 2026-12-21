//! Reusable rusty-lake Flight SQL frontend over Ballista and a Lance catalog.
//!
//! Embed [`FrontendServer`] to serve a fixed warehouse or opt into authenticated,
//! catalog-bound read sessions without using the OSS command-line entry point.

mod auth;
mod authorization;
mod catalog;
mod catalog_free;
mod cleanup;
mod configuration;
mod control;
mod extensions;
mod flight;
pub mod maintenance;
mod server;
#[cfg(test)]
mod tests;
pub mod users;
mod warehouse;

pub use auth::{IdentityProvider, SessionStore, VerifiedIdentity, VersionedIdentityProvider};
pub use authorization::storage::StorageReadGrant;
pub use authorization::warehouse_sql::{
    WarehouseAccessAdmin, WarehouseAccessCommand, WarehouseAccessContext, WarehouseDeleteGrant,
    WarehouseInsertGrant, WarehouseReadGrant, WarehouseReadPrivilege,
};
pub use authorization::{
    ScopedReadAccess, WarehouseReadPolicy, WarehouseReadRelation, WarehouseRelationKind,
};
pub use catalog_free::{CatalogFreeSql, SESSION_HEADER};
pub use configuration::environment::load as load_environment;
pub use extensions::{
    CatalogSnapshot, ExtensionCaller, QueryExtensions, SourceSnapshot, TableFunctionSnapshot,
};
pub use server::{FrontendAuth, FrontendConfig, FrontendServer, FrontendTls, ScopedReadConfig};
pub use warehouse::WAREHOUSE_HEADER;

/// Initial schema for a fresh, dedicated scoped-journal installation. Apply
/// once with a migration login, never as part of serving frontend startup.
pub const SCOPED_JOURNAL_SQL: &str = include_str!("control/scoped_journal.sql");
/// Optional upgrade after [`SCOPED_JOURNAL_SQL`]: lets the journal owner settle
/// a write whose writer is gone and that provably never published.
pub const SCOPED_JOURNAL_FENCING_SQL: &str = include_str!("control/scoped_journal_fencing.sql");
