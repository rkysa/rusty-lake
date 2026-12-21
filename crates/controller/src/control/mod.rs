//! Durable write control: the ledger interface, its local/PostgreSQL backends,
//! and the per-table write lanes that serialize a single frontend.
pub(crate) mod journal;
mod ledger;
pub(crate) mod live_writes;
pub(crate) mod postgres;
pub(crate) mod writes;

pub(crate) use journal::{scoped_postgres, Journal};
pub(crate) use ledger::Control;
pub(crate) use postgres::Postgres;
