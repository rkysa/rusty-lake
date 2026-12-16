//! Transfer ownership in the bound catalog, never in the identity registry.
use lance::{NamespaceOwner, ObjectPath};
use tonic::Status;

use super::{
    object_drop::journal_error,
    scoped_write::scoped_write_state,
    status::{operation_error, write_status},
    SqlService,
};
use crate::{
    auth::Caller,
    authorization::{Access, Resource},
    control::journal::TableOwnerTransfer,
};

impl SqlService {
    pub(super) async fn transfer_owner(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: Caller,
        resource: Resource,
        path: ObjectPath,
        login: String,
    ) -> Result<i64, Status> {
        let write = scoped_write_state(&caller)?;
        let request_id = request_id.ok_or_else(|| {
            Status::invalid_argument("Table ownership transfer requires an erica-request-id UUID")
        })?;
        let resolve = self.table_owner_resolver.as_ref().ok_or_else(|| {
            Status::unimplemented("Scoped table ownership transfer is not enabled")
        })?;
        let deadline = self.app.execution_timeout;
        let gate = tokio::time::timeout(deadline, write.namespace_gate.clone().write_owned())
            .await
            .map_err(|_| Status::deadline_exceeded("Warehouse namespace write gate timed out"))?;
        let (caller, snapshot) = self.current_scoped_write(&caller, &write).await?;
        let reader = Self::warehouse_reader(&caller)?;
        let principal = &reader.access.principal;
        let policy = Access::for_snapshot(snapshot.ownership());
        let owner = principal.ownership_subject.to_string();
        let key = lance::ledger_key(&path);
        let journal = write.journal.clone();

        if let Some((operation, transfer)) = journal
            .table_owner_transfer_request(&request_id, &key, sql, &owner)
            .await
            .map_err(journal_error)?
        {
            // The original actor may retrieve the receipt, not exercise any
            // ownership on the current table or resolve the recipient again.
            policy.authorize_owned_replay(principal, &path, transfer.original)?;
            let proof =
                tokio::time::timeout(deadline, journal.verify_scoped_commit(&operation)).await;
            let current = self.current_scoped_caller(&caller, &write).await?;
            policy.authorize_owned_replay(
                &Self::warehouse_reader(&current)?.access.principal,
                &path,
                transfer.original,
            )?;
            if let Some(proof) = proof.map_err(|_| {
                Status::deadline_exceeded("Warehouse ownership transfer evidence timed out")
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

        let kind = resource.native();
        let original = policy.owner(principal, &path, resource)?;
        let (intent, recipient) = tokio::time::timeout(deadline, async {
            journal.reconcile(None).await.map_err(journal_error)?;
            journal
                .admit_namespace_change()
                .await
                .map_err(journal_error)?;
            let recipient = resolve(reader.id.to_string(), login)
                .await
                .map_err(|_| Status::unavailable("Warehouse recipient authorization unavailable"))?
                .filter(|id| {
                    !id.is_nil()
                        && *id != principal.ownership_subject
                        && original.owner != NamespaceOwner::User(*id)
                })
                .ok_or_else(|| {
                    Status::permission_denied("Recipient is not eligible for warehouse ownership")
                })?;
            let intent = snapshot
                .prepare_owner_transfer(kind, &path, original, recipient)
                .await
                .map_err(|_| {
                    Status::failed_precondition(
                        "Warehouse table ownership transfer preconditions were not met",
                    )
                })?;
            Ok::<_, Status>((intent, recipient))
        })
        .await
        .map_err(|_| {
            Status::deadline_exceeded("Warehouse table ownership transfer validation timed out")
        })??;
        let current = self.current_scoped_caller(&caller, &write).await?;
        policy.owner(
            &Self::warehouse_reader(&current)?.access.principal,
            &path,
            resource,
        )?;

        // Keep the write gate until durability is known, even if the original
        // RPC is cancelled. Publication and evidence name the same stable IDs.
        let sql = sql.to_owned();
        tokio::spawn(async move {
            let _gate = gate;
            let publish_intent = intent.clone();
            let op = journal
                .begin_table_owner_transfer(
                    key,
                    sql,
                    intent,
                    request_id,
                    owner,
                    TableOwnerTransfer {
                        original,
                        recipient,
                    },
                )
                .await
                .map_err(journal_error)?;
            if snapshot
                .publish_owner_transfer(&publish_intent, kind, &path, original, recipient)
                .await
                .is_err()
            {
                let proof = journal.verify_scoped_commit(&op.id).await.map_err(|_| {
                    operation_error(
                        &op.id,
                        "Warehouse table ownership transfer could not be confirmed",
                    )
                })?;
                if let Some(proof) = proof {
                    proof.record().await?;
                }
            } else {
                journal.committed(&op.id, 0).await.map_err(|_| {
                    operation_error(
                        &op.id,
                        "Warehouse table ownership transfer completion could not be recorded",
                    )
                })?;
            }
            Ok(0)
        })
        .await
        .map_err(write_status)?
    }
}
