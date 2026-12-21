//! A missing-first conditional drop is a terminal observation, never a storage mutation.
use super::*;
use uuid::Uuid;

fn conditional(sql: &str) -> Option<ObjectPath> {
    if let Some(command) = management::namespace_change(sql).ok()? {
        let (path, optional) = management::drop_namespace_path(command).ok()?;
        return optional.then_some(path);
    }
    let (_, path, optional) = management::drop_relation_statement(sql, |_| true).ok()??;
    optional.then_some(path)
}

pub(super) fn validate(ledger: &Ledger, op: &Operation) -> anyhow::Result<()> {
    if op.intent.kind != lance::WriteKind::ScopedAbsentDrop {
        anyhow::ensure!(
            op.absent_parent.is_none(),
            "Unexpected absence receipt identity"
        );
        return Ok(());
    }
    let path =
        conditional(&op.sql).ok_or_else(|| anyhow::anyhow!("Expected conditional drop receipt"))?;
    let uuid = |id: Option<&str>| {
        id.and_then(|s| Uuid::parse_str(s).ok())
            .is_some_and(|u| !u.is_nil())
    };
    anyhow::ensure!(
        ledger
            .scoped
            .as_ref()
            .is_some_and(|s| s.catalog_generation == op.intent.creation_transaction)
            && op.intent.uri == format!("{}/__manifest", ledger.root.trim_end_matches('/'))
            && op.intent.read_version > 0
            && op.intent.mutation_id.is_empty()
            && lance::ledger_key(&path) == op.key
            && uuid(op.request_id.as_deref())
            && uuid(op.owner.as_deref())
            && op.dropped_table.is_none()
            && op.dropped_view.is_none()
            && op.dropped_namespace.is_none()
            && op.table_owner_transfer.is_none()
            && op.state == "committed"
            && op.rows == Some(0)
            && (path.len() == 1) == op.absent_parent.is_none()
            && op.absent_parent.is_none_or(|id| !id.is_nil()),
        "Invalid conditional drop absence receipt"
    );
    Ok(())
}

impl crate::control::Control {
    /// Outer Option = found a no-op; inner Option = parent identity (None only for root).
    pub(crate) async fn absent_drop_request(
        &self,
        id: &str,
        key: &Key,
        sql: &str,
        owner: &str,
    ) -> Result<Option<Option<Uuid>>, Status> {
        Ok(self
            .scoped_request(id, key, sql, owner)
            .await?
            .filter(|op| op.intent.kind == lance::WriteKind::ScopedAbsentDrop)
            .map(|op| op.absent_parent))
    }
}

impl Journal {
    pub(super) fn record_absent_drop(
        &self,
        snapshot: &lance::ScopedCatalogSnapshot,
        parent: Option<Uuid>,
        key: Key,
        sql: String,
        request_id: String,
        owner: String,
    ) -> Result<(), Status> {
        let scope = self
            .scoped
            .as_ref()
            .ok_or_else(|| error("Missing scoped journal"))?;
        let mut s = self.state.lock().map_err(error)?;
        if s.poisoned || !s.pending.is_empty() {
            return Err(Status::failed_precondition(
                "Cannot confirm a missing object while writes are unresolved",
            ));
        }
        if s.ledger
            .operations
            .values()
            .any(|o| o.request_id.as_ref() == Some(&request_id))
        {
            return Err(Status::already_exists("Request identity already admitted"));
        }
        let op = receipt(scope, snapshot, parent, key, sql, request_id, owner)?;
        validate(&s.ledger, &op).map_err(error)?;
        s.ledger.operations.insert(op.id.clone(), op);
        Self::persist(&self.directory, &mut s)
    }
}

pub(super) fn receipt(
    scope: &ScopedRecovery,
    snapshot: &lance::ScopedCatalogSnapshot,
    parent: Option<Uuid>,
    key: Key,
    sql: String,
    request_id: String,
    owner: String,
) -> Result<Operation, Status> {
    if snapshot.generation() != scope.identity.catalog_generation {
        return Err(Status::failed_precondition("Warehouse catalog changed"));
    }
    Ok(Operation {
        id: Uuid::new_v4().to_string(),
        request_id: Some(request_id),
        owner: Some(owner),
        key,
        sql,
        intent: lance::WriteIntent {
            kind: lance::WriteKind::ScopedAbsentDrop,
            uri: format!("{}/__manifest", scope.catalog.root().trim_end_matches('/')),
            read_version: snapshot.version(),
            mutation_id: String::new(),
            creation_transaction: snapshot.generation().to_owned(),
        },
        dropped_view: None,
        dropped_table: None,
        dropped_namespace: None,
        absent_parent: parent,
        table_owner_transfer: None,
        state: "committed".into(),
        rows: Some(0),
        lease: None,
    })
}
