//! Windows Plink packaging and release helpers.

use sha2::{Digest, Sha256};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

pub const CRATE_NAME: &str = "coglink-plink";
pub const PLINK_VERSION: &str = "0.85";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlinkArtifact {
    pub version: String,
    pub sha256: String,
    pub executable: Vec<u8>,
    pub license: Vec<u8>,
}

impl PlinkArtifact {
    pub fn new(version: impl Into<String>, executable: Vec<u8>, license: Vec<u8>) -> Self {
        let sha256 = sha256_hex(&executable);
        Self {
            version: version.into(),
            sha256,
            executable,
            license,
        }
    }

    pub fn verify(&self) -> bool {
        self.sha256
            .eq_ignore_ascii_case(&sha256_hex(&self.executable))
    }
}

#[derive(Debug)]
pub enum PlinkError {
    Io(io::Error),
    IntegrityMismatch { expected: String, actual: String },
}

impl std::fmt::Display for PlinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "Plink cache I/O failed: {error}"),
            Self::IntegrityMismatch { expected, actual } => {
                write!(
                    f,
                    "Plink SHA-256 mismatch: expected {expected}, got {actual}"
                )
            }
        }
    }
}

impl std::error::Error for PlinkError {}
impl From<io::Error> for PlinkError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Release the verified executable and license into a versioned cache directory.
pub fn release_to_cache(root: &Path, artifact: &PlinkArtifact) -> Result<PathBuf, PlinkError> {
    let actual = sha256_hex(&artifact.executable);
    if !actual.eq_ignore_ascii_case(&artifact.sha256) {
        return Err(PlinkError::IntegrityMismatch {
            expected: artifact.sha256.clone(),
            actual,
        });
    }

    let directory = root.join("putty").join(&artifact.version);
    fs::create_dir_all(&directory)?;
    let executable = directory.join("plink.exe");
    let temporary = directory.join("plink.exe.tmp");
    fs::write(&temporary, &artifact.executable)?;
    let written_hash = sha256_hex(&fs::read(&temporary)?);
    if written_hash != artifact.sha256 {
        let _ = fs::remove_file(&temporary);
        return Err(PlinkError::IntegrityMismatch {
            expected: artifact.sha256.clone(),
            actual: written_hash,
        });
    }
    fs::rename(&temporary, &executable)?;
    fs::write(directory.join("LICENSE.txt"), &artifact.license)?;
    Ok(executable)
}

pub fn default_cache_root() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .map(|path| path.join("coglink"))
    }
    #[cfg(not(windows))]
    {
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SerialCommand {
    pub executable: PathBuf,
    pub args: Vec<String>,
}

impl SerialCommand {
    pub fn new(executable: impl Into<PathBuf>, port: &str, baud: u32) -> Self {
        Self {
            executable: executable.into(),
            args: vec![
                "-batch".into(),
                "-serial".into(),
                port.into(),
                "-sercfg".into(),
                format!("{baud},8,n,1,N"),
            ],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artifact_hash_is_stable_and_verified() {
        let artifact = PlinkArtifact::new("0.85", b"plink".to_vec(), b"MIT".to_vec());
        assert!(artifact.verify());
        assert_eq!(
            artifact.sha256,
            "b210bac6bae73e9b722507bb8859e60813cc7c6382046bc41a30169d3ad9eb75"
        );
    }

    #[test]
    fn serial_arguments_use_batch_mode_and_putty_format() {
        let command = SerialCommand::new("plink.exe", "COM7", 115200);
        assert_eq!(
            command.args,
            ["-batch", "-serial", "COM7", "-sercfg", "115200,8,n,1,N"]
        );
    }

    #[test]
    fn cache_release_rejects_replaced_payload() {
        let mut artifact = PlinkArtifact::new("0.85", b"plink".to_vec(), b"MIT".to_vec());
        artifact.executable = b"replaced".to_vec();
        let error = release_to_cache(std::path::Path::new("target/test-cache"), &artifact)
            .expect_err("a replaced executable must fail the integrity check");
        assert!(matches!(error, PlinkError::IntegrityMismatch { .. }));
    }
}
