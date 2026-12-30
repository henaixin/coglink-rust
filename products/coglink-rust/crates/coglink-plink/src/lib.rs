//! Windows Plink packaging and release helpers.

use sha2::{Digest, Sha256};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

pub const CRATE_NAME: &str = "coglink-plink";
pub const PLINK_VERSION: &str = "0.85";
pub const PLINK_BINARY_SHA256: &str =
    "57cb6ad3f02e07cafe036b26c72c396de0739fd1696f603db7fbe8a37d4f8108";

#[cfg(windows)]
mod embedded {
    include!(concat!(env!("OUT_DIR"), "/embedded.rs"));
}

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
    UnsupportedVersion(String),
    InvalidVersionPath(String),
    IntegrityMismatch { expected: String, actual: String },
}

impl std::fmt::Display for PlinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "Plink cache I/O failed: {error}"),
            Self::UnsupportedVersion(version) => write!(f, "unsupported Plink version: {version}"),
            Self::InvalidVersionPath(version) => write!(f, "invalid Plink version path: {version}"),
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
    if artifact.version != PLINK_VERSION {
        return Err(PlinkError::UnsupportedVersion(artifact.version.clone()));
    }
    if artifact.sha256 != PLINK_BINARY_SHA256 {
        return Err(PlinkError::IntegrityMismatch {
            expected: PLINK_BINARY_SHA256.to_owned(),
            actual: artifact.sha256.clone(),
        });
    }
    if artifact.version.is_empty()
        || artifact.version.contains('/')
        || artifact.version.contains('\\')
        || artifact.version == "."
        || artifact.version == ".."
    {
        return Err(PlinkError::InvalidVersionPath(artifact.version.clone()));
    }
    let lock = release_lock();
    let _guard = lock.lock().expect("Plink release lock poisoned");
    let actual = sha256_hex(&artifact.executable);
    if !actual.eq_ignore_ascii_case(&artifact.sha256) {
        return Err(PlinkError::IntegrityMismatch {
            expected: artifact.sha256.clone(),
            actual,
        });
    }

    let directory = root
        .join("putty")
        .join(&artifact.version)
        .join(&artifact.sha256);
    fs::create_dir_all(&directory)?;
    let executable = directory.join("plink.exe");
    let temporary = directory.join(format!("plink.exe.{}.tmp", std::process::id()));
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

fn release_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

pub fn verify_cached(path: &Path, expected_sha256: &str) -> Result<(), PlinkError> {
    let actual = sha256_hex(&fs::read(path)?);
    if !actual.eq_ignore_ascii_case(expected_sha256) {
        return Err(PlinkError::IntegrityMismatch {
            expected: expected_sha256.to_owned(),
            actual,
        });
    }
    Ok(())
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

#[cfg(windows)]
pub fn embedded_artifact() -> PlinkArtifact {
    PlinkArtifact::new(
        PLINK_VERSION,
        embedded::PLINK.to_vec(),
        embedded::LICENSE.to_vec(),
    )
}

#[cfg(windows)]
pub fn embedded_sha256() -> String {
    sha256_hex(embedded::PLINK)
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

    #[test]
    fn cache_release_rejects_unknown_versions_and_traversal() {
        for version in ["9.99", "../../escaped"] {
            let artifact = PlinkArtifact::new(version, b"plink".to_vec(), b"MIT".to_vec());
            assert!(matches!(
                release_to_cache(std::path::Path::new("target/test-cache"), &artifact),
                Err(PlinkError::UnsupportedVersion(_))
            ));
        }
    }

    #[test]
    fn cached_payload_is_verified_before_use() {
        let root = std::path::Path::new("target/test-cache");
        let artifact = pinned_artifact();
        let path = release_to_cache(root, &artifact).unwrap();
        assert!(verify_cached(&path, &artifact.sha256).is_ok());
        fs::write(&path, b"replaced").unwrap();
        assert!(matches!(
            verify_cached(&path, &artifact.sha256),
            Err(PlinkError::IntegrityMismatch { .. })
        ));
    }

    #[test]
    fn different_payloads_are_rejected_by_the_trust_anchor() {
        let root = std::path::Path::new("target/test-cache");
        let first = pinned_artifact();
        let first_path = release_to_cache(root, &first).unwrap();
        assert_eq!(fs::read(first_path).unwrap(), first.executable);
        let second = PlinkArtifact::new("0.85", b"second".to_vec(), b"MIT".to_vec());
        assert!(matches!(
            release_to_cache(root, &second),
            Err(PlinkError::IntegrityMismatch { .. })
        ));
    }

    #[test]
    fn concurrent_releases_are_serialized() {
        let root = std::path::PathBuf::from("target/test-cache-concurrent");
        let artifact = pinned_artifact();
        let threads = (0..8)
            .map(|_| {
                let root = root.clone();
                let artifact = artifact.clone();
                std::thread::spawn(move || release_to_cache(&root, &artifact))
            })
            .collect::<Vec<_>>();
        for thread in threads {
            assert!(thread.join().unwrap().is_ok());
        }
    }

    fn pinned_artifact() -> PlinkArtifact {
        let root = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../third_party/putty/windows-x86_64/"
        );
        PlinkArtifact::new(
            PLINK_VERSION,
            fs::read(format!("{root}plink.exe")).unwrap(),
            fs::read(format!("{root}LICENSE.txt")).unwrap(),
        )
    }
}
