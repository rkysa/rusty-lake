//! Authorization for account management over Flight SQL. Admin authority is
//! checked against PostgreSQL, not inferred from a name or cached in a token.
use tonic::Status;
use zeroize::Zeroizing;

use super::{
    accounts::{AccountSummary, Accounts},
    password, Auth, Caller, SessionCredential, Users,
};

#[derive(Clone)]
pub(crate) enum UserChange {
    Create(String),
    SetEnabled(String, bool),
    ResetPassword(String),
    Drop { name: String, if_exists: bool },
}

impl UserChange {
    pub(crate) fn needs_password(&self) -> bool {
        matches!(self, Self::Create(_) | Self::ResetPassword(_))
    }
}

impl Auth {
    pub(crate) async fn require_admin(&self, caller: &Caller) -> Result<(), Status> {
        self.admin_accounts(caller).await.map(|_| ())
    }

    pub(crate) fn managed_stamp(&self, caller: &Caller) -> Result<super::AccountStamp, Status> {
        let id = caller
            .session
            .ok_or_else(|| Status::unauthenticated("Managed login required"))?;
        self.local_session(&id)?
            .credential
            .managed_stamp()
            .ok_or_else(|| Status::permission_denied("Managed login required"))
    }

    /// Validate a managed login at admission, independently of object permissions.
    pub(crate) async fn require_current_account(&self, caller: &Caller) -> Result<(), Status> {
        let stamp = self.managed_stamp(caller)?;
        if !self.is_current(SessionCredential::Managed(stamp)).await? {
            return Err(Status::unauthenticated(
                "Account session is no longer active",
            ));
        }
        self.managed_stamp(caller)?;
        Ok(())
    }

    async fn admin_accounts(&self, caller: &Caller) -> Result<&Accounts, Status> {
        let denied = || Status::permission_denied("Managed account administrator required");
        let Users::Managed(accounts, _) = &self.users else {
            return Err(denied());
        };
        let session = self.local_session(&caller.session.ok_or_else(denied)?)?;
        let stamp = session.credential.managed_stamp().ok_or_else(denied)?;
        if !accounts.is_admin(stamp).await? {
            return Err(denied());
        }
        self.local_session(&caller.session.ok_or_else(denied)?)?;
        Ok(accounts)
    }

    pub(crate) async fn list_users(&self, caller: &Caller) -> Result<Vec<AccountSummary>, Status> {
        self.admin_accounts(caller).await?.list().await
    }

    pub(crate) async fn change_user(
        &self,
        caller: &Caller,
        change: UserChange,
        secret: Option<Zeroizing<Vec<u8>>>,
    ) -> Result<i64, Status> {
        let accounts = self.admin_accounts(caller).await?;
        match (change, secret) {
            (UserChange::SetEnabled(name, enabled), None) => {
                accounts.set_member_enabled(&name, enabled).await?;
            }
            (UserChange::Drop { name, if_exists }, None) => {
                return accounts.drop_member(&name, if_exists).await;
            }
            (change, Some(secret)) if change.needs_password() => {
                if !(1..=password::MAX_PASSWORD).contains(&secret.len())
                    || std::str::from_utf8(&secret).is_err()
                {
                    return Err(Status::invalid_argument(
                        "Bind one nonempty UTF-8 password of at most 1024 bytes",
                    ));
                }
                let permit = self
                    .password_checks
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| {
                        Status::resource_exhausted(
                            "Too many concurrent password operations; retry later",
                        )
                    })?;
                let verifier = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    password::Verifier::derive(&secret)
                })
                .await
                .map_err(|_| Status::internal("Password operation failed"))?
                .map_err(|_| Status::internal("Password operation failed"))?;
                // Password derivation may outlast the caller's administrative session.
                let accounts = self.admin_accounts(caller).await?;
                match change {
                    UserChange::Create(name) => accounts.create_member(&name, &verifier).await?,
                    UserChange::ResetPassword(name) => {
                        accounts.reset_member(&name, &verifier).await?
                    }
                    UserChange::SetEnabled(..) | UserChange::Drop { .. } => {
                        unreachable!("checked password command")
                    }
                }
            }
            _ => {
                return Err(Status::invalid_argument(
                    "Incorrect user administration parameters",
                ))
            }
        }
        Ok(1)
    }
}
