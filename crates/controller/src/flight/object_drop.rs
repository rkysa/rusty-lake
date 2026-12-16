//! Metadata-only catalog deletion, with replay bound to the original identity.
use lance::{ObjectPath, RelationKind};
use tonic::{Code, Status};

use super::{
    scoped_write::scoped_write_state,
    status::{operation_error, write_status},
    SqlService,
};
use crate::{
    auth::Caller,
    authorization::{Access, Resource},
    control::journal::DroppedObject,
};

pub(super) fn journal_error(status: Status) -> Status {
    if status.code() == Code::Internal {
        Status::unavailable("Warehouse journal unavailable")
    } else {
        status
    }
}

impl SqlService {
    pub(super) async fn execute_scoped_object_drop(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
        resource: Resource,
        path: ObjectPath,
        conditional: bool,
    ) -> Result<i64, Status> {
        if conditional && !self.scoped_conditional_drops {
            // Retain the stock scoped grammar/error contract when the opt-in is absent.
            return Err(Status::invalid_argument(
                "Conditional warehouse drops are not enabled",
            ));
        }
        let write = scoped_write_state(&caller)?;
        let command = match resource {
            Resource::Relation(RelationKind::View) => "DROP VIEW",
            Resource::Relation(RelationKind::Table) => "DROP TABLE",
            Resource::Namespace => "DROP NAMESPACE",
        };
        let request_id = request_id.ok_or_else(|| {
            Status::invalid_argument(format!(
                "Scoped {command} requires an erica-request-id UUID"
            ))
        })?;
        let gate = tokio::time::timeout(
            self.app.execution_timeout,
            write.namespace_gate.clone().write_owned(),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("Warehouse namespace write gate timed out"))?;
        let (caller, snapshot) = self.current_scoped_write(&caller, &write).await?;
        let principal = &Self::warehouse_reader(&caller)?.access.principal;
        let owner = principal.ownership_subject.to_string();
        let policy = Access::for_snapshot(snapshot.ownership());
        let key = lance::ledger_key(&path);
        let journal = write.journal.clone();

        if conditional {
            if let Some(parent) = journal
                .absent_drop_request(&request_id, &key, sql, &owner)
                .await
                .map_err(journal_error)?
            {
                let live = self.current_scoped_caller(&caller, &write).await?;
                if policy.missing_drop_parent(
                    &Self::warehouse_reader(&live)?.access,
                    &path,
                    false,
                )? != parent
                {
                    return Err(Status::permission_denied(
                        "Insufficient warehouse privileges",
                    ));
                }
                return Ok(0);
            }
        }
        if let Some((operation_id, dropped)) = journal
            .object_drop_request(&request_id, &key, sql, &owner, resource)
            .await
            .map_err(journal_error)?
        {
            let original = dropped.identity();
            // Do not resolve the current object with this name, even if it has
            // the same owner. A request ID never authorizes new publication.
            policy.authorize_owned_replay(principal, &path, original)?;
            let proof = tokio::time::timeout(
                self.app.execution_timeout,
                journal.verify_scoped_commit(&operation_id),
            )
            .await;
            let current = self.current_scoped_caller(&caller, &write).await?;
            policy.authorize_owned_replay(
                &Self::warehouse_reader(&current)?.access.principal,
                &path,
                original,
            )?;
            if let Some(proof) = proof.map_err(|_| {
                Status::deadline_exceeded(format!("Warehouse {command} evidence timed out"))
            })?? {
                tokio::spawn(async move {
                    let _gate = gate;
                    proof.record().await
                })
                .await
                .map_err(write_status)??;
            }
            return Ok(0);
        }

        if conditional
            && !snapshot.ownership().relations.contains_key(&path)
            && !snapshot.ownership().namespaces.contains_key(&path)
        {
            let live = self.current_scoped_caller(&caller, &write).await?;
            let parent =
                policy.missing_drop_parent(&Self::warehouse_reader(&live)?.access, &path, true)?;
            let sql = sql.to_owned();
            tokio::spawn(async move {
                let _gate = gate;
                journal
                    .record_absent_drop(snapshot, parent, key, sql, request_id, owner)
                    .await
                    .map_err(journal_error)
            })
            .await
            .map_err(write_status)??;
            return Ok(0);
        }
        let original = policy.owner(principal, &path, resource)?;
        let intent = tokio::time::timeout(self.app.execution_timeout, async {
            journal.reconcile(None).await.map_err(journal_error)?;
            journal
                .admit_namespace_change()
                .await
                .map_err(journal_error)?;
            let prepared = match resource {
                Resource::Relation(RelationKind::View) => {
                    snapshot.prepare_drop_view(&path, original).await
                }
                Resource::Relation(RelationKind::Table) => {
                    snapshot.prepare_drop_table(&path, original).await
                }
                Resource::Namespace => snapshot.prepare_drop_namespace(&path, original).await,
            };
            prepared.map_err(|_| {
                Status::failed_precondition(format!(
                    "Warehouse {command} preconditions were not met"
                ))
            })
        })
        .await
        .map_err(|_| {
            Status::deadline_exceeded(format!("Warehouse {command} validation timed out"))
        })??;
        let current = self.current_scoped_caller(&caller, &write).await?;
        policy.owner(
            &Self::warehouse_reader(&current)?.access.principal,
            &path,
            resource,
        )?;

        // Keep the warehouse write gate across both durable records and Lance
        // publication, even if the client disconnects after admission.
        let sql = sql.to_owned();
        tokio::spawn(async move {
            let _gate = gate;
            let publish_intent = intent.clone();
            let op = journal
                .begin_object_drop(
                    key,
                    sql,
                    intent,
                    request_id,
                    owner,
                    DroppedObject::new(resource, original),
                )
                .await
                .map_err(journal_error)?;
            let published = match resource {
                Resource::Relation(RelationKind::View) => {
                    snapshot
                        .publish_drop_view(&publish_intent, &path, original)
                        .await
                }
                Resource::Relation(RelationKind::Table) => {
                    snapshot
                        .publish_drop_table(&publish_intent, &path, original)
                        .await
                }
                Resource::Namespace => {
                    snapshot
                        .publish_drop_namespace(&publish_intent, &path, original)
                        .await
                }
            };
            if published.is_err() {
                let proof = journal.verify_scoped_commit(&op.id).await.map_err(|_| {
                    operation_error(
                        &op.id,
                        &format!("Warehouse {command} publication could not be confirmed"),
                    )
                })?;
                if let Some(proof) = proof {
                    proof.record().await?;
                }
            } else {
                journal.committed(&op.id, 0).await.map_err(|_| {
                    operation_error(
                        &op.id,
                        &format!("Warehouse {command} completion could not be recorded"),
                    )
                })?;
            }
            Ok(0)
        })
        .await
        .map_err(write_status)?
    }
}
