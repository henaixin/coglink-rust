use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

pub const CRATE_NAME: &str = "coglink-identity";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceIdentity {
    pub device_id: String,
    pub device_secret: String,
    pub local_password: String,
}

impl DeviceIdentity {
    pub fn load(state_dir: impl AsRef<Path>) -> io::Result<Self> {
        let bytes = fs::read(state_dir.as_ref().join("device.json"))?;
        serde_json::from_slice(&bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    pub fn save_atomic(&self, state_dir: impl AsRef<Path>) -> io::Result<PathBuf> {
        let state_dir = state_dir.as_ref();
        fs::create_dir_all(state_dir)?;
        let path = state_dir.join("device.json");
        let temporary = state_dir.join("device.json.tmp");
        let data = serde_json::to_vec_pretty(self).map_err(io::Error::other)?;
        fs::write(&temporary, data)?;
        set_private_permissions(&temporary)?;
        fs::rename(&temporary, &path)?;
        set_private_permissions(&path)?;
        Ok(path)
    }

    pub fn derived_device_id(secret: &str) -> String {
        Sha256::digest(secret.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

#[cfg(unix)]
fn set_private_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
}
#[cfg(not(unix))]
fn set_private_permissions(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("coglink-identity-{suffix}"))
    }

    #[test]
    fn writes_and_reads_legacy_device_json() {
        let directory = temp_dir();
        let identity = DeviceIdentity {
            device_id: "edge-1".into(),
            device_secret: "secret".into(),
            local_password: "password".into(),
        };
        identity.save_atomic(&directory).unwrap();
        assert_eq!(DeviceIdentity::load(&directory).unwrap(), identity);
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn derives_stable_sha256_device_id() {
        assert_eq!(
            DeviceIdentity::derived_device_id("secret"),
            "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b"
        );
    }
}
