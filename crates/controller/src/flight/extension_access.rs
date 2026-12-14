use tonic::Status;

use super::{file_reads::FileAdmission, relation_access::ReadScope, SqlService};
use crate::{
    auth::Caller,
    extensions::{ResolvedSources, SourceRevisions},
    ExtensionCaller,
};

/// Admission state for a prepared query or issued result ticket.
#[derive(Clone)]
pub(super) struct ReadAdmission {
    native: Option<ReadScope>,
    sources: Option<(bool, SourceRevisions)>,
    files: Option<FileAdmission>,
}

impl ReadAdmission {
    pub(super) fn files(&self) -> Option<&FileAdmission> {
        self.files.as_ref()
    }
}

impl SqlService {
    pub(super) async fn extension_sources(
        &self,
        caller: &Caller,
        include_functions: bool,
    ) -> Result<ResolvedSources, Status> {
        if !self.app.extensions.has_sources() {
            return Ok(ResolvedSources::default());
        }
        let sources = async {
            self.app
                .extensions
                .check_catalog_names(self.catalog(caller)?)
                .await?;
            self.app
                .extensions
                .resolve(ExtensionCaller(caller.principal.clone()), include_functions)
                .await
        };
        tokio::time::timeout(self.app.execution_timeout, sources)
            .await
            .map_err(|_| Status::deadline_exceeded("Extension source discovery timed out"))?
            .map_err(|_| Status::unavailable("Extension sources unavailable"))
    }

    pub(super) fn read_admission(
        &self,
        native: Option<ReadScope>,
        include_functions: bool,
        revisions: SourceRevisions,
    ) -> Option<ReadAdmission> {
        self.query_read_admission(native, include_functions, revisions, None)
    }

    pub(super) fn query_read_admission(
        &self,
        native: Option<ReadScope>,
        include_functions: bool,
        revisions: SourceRevisions,
        files: Option<FileAdmission>,
    ) -> Option<ReadAdmission> {
        let sources = self.app.extensions.has_sources().then_some((include_functions, revisions));
        if native.is_none() && sources.is_none() && files.is_none() {
            None
        } else {
            Some(ReadAdmission { native, sources, files })
        }
    }

    pub(super) async fn recheck_read_admission(
        &self,
        admission: &ReadAdmission,
        caller: &Caller,
    ) -> Result<(), Status> {
        if let Some(native) = &admission.native {
            if !native.still_admitted(&self.read_scope(caller).await?) {
                return Err(Status::permission_denied(
                    "Catalog or privileges changed; submit a new query",
                ));
            }
        }
        if let Some(files) = &admission.files {
            self.recheck_file_reads(caller, files).await?;
        }
        if let Some((include_functions, revisions)) = &admission.sources {
            if self
                .extension_sources(caller, *include_functions)
                .await?
                .revisions
                != *revisions
            {
                return Err(Status::permission_denied(
                    "Extension source access changed; submit a new query",
                ));
            }
        }
        Ok(())
    }
}
