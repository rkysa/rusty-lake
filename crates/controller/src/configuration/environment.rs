//! Frontend-only local development settings. Shell/container values win.
use std::sync::OnceLock;

/// Load the nearest `.env` once without overriding process variables.
/// The OSS CLI calls this before parsing environment-backed flags.
pub fn load() -> anyhow::Result<()> {
    static LOADED: OnceLock<Result<(), &'static str>> = OnceLock::new();
    match LOADED.get_or_init(|| match dotenvy::dotenv() {
        Ok(_) => Ok(()),
        Err(error) if error.not_found() => Ok(()),
        // Parse errors can contain the offending line (including a password).
        Err(_) => Err("could not load frontend .env; check file syntax and permissions"),
    }) {
        Ok(()) => Ok(()),
        Err(message) => Err(anyhow::anyhow!(*message)),
    }
}

#[cfg(test)]
mod tests {
    // Run the loader in a fresh child process: never mutate the parent test
    // runner's environment, which other parallel tests may be reading.
    #[test]
    fn dotenv_child_probe() {
        let Ok(expected) = std::env::var("ERICA_DOTENV_PROBE") else {
            return;
        };
        let loaded = super::load();
        if expected == "invalid" {
            let message = loaded.unwrap_err().to_string();
            assert!(!message.contains("private-test-value"));
        } else {
            loaded.unwrap();
            assert_eq!(
                std::env::var("DOTENV_TEST").ok().as_deref(),
                Some(expected.as_str())
            );
        }
    }

    #[test]
    fn dotenv_loading_is_optional_private_and_preserves_environment() {
        for (file, inherited, expected) in [
            (
                Some("DOTENV_TEST='private-test-value'\n"),
                None,
                "private-test-value",
            ),
            (
                Some("DOTENV_TEST=file\n"),
                Some("shell-value"),
                "shell-value",
            ),
            (None, Some("without-file"), "without-file"),
            (Some("DOTENV_TEST='private-test-value\n"), None, "invalid"),
        ] {
            let directory = tempfile::tempdir().unwrap();
            if let Some(file) = file {
                std::fs::write(directory.path().join(".env"), file).unwrap();
            }
            let child_dir = directory.path().join("child");
            std::fs::create_dir(&child_dir).unwrap();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "configuration::environment::tests::dotenv_child_probe",
                ])
                .current_dir(&child_dir)
                .env_remove("DOTENV_TEST")
                .env("ERICA_DOTENV_PROBE", expected);
            if let Some(value) = inherited {
                child.env("DOTENV_TEST", value);
            }
            let result = child.output().unwrap();
            assert!(result.status.success(), "dotenv child probe failed");
        }
    }
}
