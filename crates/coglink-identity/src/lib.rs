use aes_gcm::aead::{Aead, AeadCore, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine;
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub const CRATE_NAME: &str = "coglink-identity";
const DEVICE_MAGIC: &[u8] = b"COGLINK-DEV1:";
const KCV_SIZE: usize = 8;
const NONCE_SIZE: usize = 12;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceIdentity {
    pub device_id: String,
    #[serde(default)]
    pub device_code: String,
    pub device_secret: String,
    #[serde(default)]
    pub center_url: Option<String>,
    #[serde(default)]
    pub enrolled_at: Option<String>,
    #[serde(default)]
    pub local_password: String,
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl fmt::Debug for DeviceIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeviceIdentity")
            .field("device_id", &self.device_id)
            .field("device_code", &self.device_code)
            .field("device_secret", &"[REDACTED]")
            .field("center_url", &self.center_url)
            .field("enrolled_at", &self.enrolled_at)
            .field("local_password", &"[REDACTED]")
            .field("extra", &self.extra.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl DeviceIdentity {
    pub fn load(state_dir: impl AsRef<Path>) -> io::Result<Self> {
        Self::load_bytes(&fs::read(state_dir.as_ref().join("device.json"))?, None)
    }

    pub fn load_with_key(state_dir: impl AsRef<Path>, token: &str) -> io::Result<Self> {
        let key = Self::derive_device_key(token);
        Self::load_bytes(
            &fs::read(state_dir.as_ref().join("device.json"))?,
            Some(&key),
        )
    }

    pub fn save_atomic(&self, state_dir: impl AsRef<Path>) -> io::Result<PathBuf> {
        self.save_bytes(
            state_dir,
            serde_json::to_vec_pretty(self).map_err(io::Error::other)?,
        )
    }

    pub fn save_atomic_with_key(
        &self,
        state_dir: impl AsRef<Path>,
        token: &str,
    ) -> io::Result<PathBuf> {
        let key = Self::derive_device_key(token);
        let plain = serde_json::to_vec(self).map_err(io::Error::other)?;
        self.save_bytes(state_dir, encrypt(&plain, &key)?)
    }

    pub fn derived_device_id(secret: &str) -> String {
        Self::derive_device_key(secret)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    pub fn derive_device_key(token: &str) -> [u8; 32] {
        Sha256::digest(token.as_bytes()).into()
    }

    fn load_bytes(bytes: &[u8], key: Option<&[u8; 32]>) -> io::Result<Self> {
        let plain = if bytes.starts_with(DEVICE_MAGIC) {
            let key = key.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "encrypted device.json requires the enrollment token",
                )
            })?;
            decrypt(bytes, key)?
        } else {
            bytes.to_vec()
        };
        serde_json::from_slice(&plain)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    fn save_bytes(&self, state_dir: impl AsRef<Path>, data: Vec<u8>) -> io::Result<PathBuf> {
        let state_dir = state_dir.as_ref();
        fs::create_dir_all(state_dir)?;
        set_directory_permissions(state_dir)?;
        let path = state_dir.join("device.json");
        let mut temporary = tempfile_in_directory(state_dir)?;
        temporary.write_all(&data)?;
        temporary.flush()?;
        temporary.as_file().sync_all()?;
        let temporary_path = temporary.into_temp_path();
        set_private_permissions(&temporary_path)?;
        fs::rename(&temporary_path, &path)?;
        set_private_permissions(&path)?;
        sync_directory(state_dir)?;
        Ok(path)
    }
}

pub struct EnrollmentLock {
    _file: File,
}

impl EnrollmentLock {
    pub fn acquire(state_dir: impl AsRef<Path>) -> io::Result<Self> {
        let state_dir = state_dir.as_ref();
        fs::create_dir_all(state_dir)?;
        set_directory_permissions(state_dir)?;
        let path = state_dir.join(".enroll.lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        file.try_lock_exclusive()?;
        set_private_permissions(&path)?;
        Ok(Self { _file: file })
    }
}

impl Drop for EnrollmentLock {
    fn drop(&mut self) {
        let _ = self._file.unlock();
    }
}

fn tempfile_in_directory(directory: &Path) -> io::Result<tempfile::NamedTempFile> {
    tempfile::Builder::new()
        .prefix(".device.json.")
        .suffix(".tmp")
        .tempfile_in(directory)
}

fn encrypt(plain: &[u8], key: &[u8; 32]) -> io::Result<Vec<u8>> {
    let cipher = Aes256Gcm::new_from_slice(key).map_err(io::Error::other)?;
    let kcv = key_check_value(key);
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let aad = [DEVICE_MAGIC, &kcv].concat();
    let ciphertext = cipher
        .encrypt(
            &nonce,
            aes_gcm::aead::Payload {
                msg: plain,
                aad: &aad,
            },
        )
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "device encryption failed"))?;
    let mut blob =
        Vec::with_capacity(DEVICE_MAGIC.len() + KCV_SIZE + NONCE_SIZE + ciphertext.len());
    blob.extend_from_slice(&kcv);
    blob.extend_from_slice(&nonce);
    blob.extend_from_slice(&ciphertext);
    let encoded = base64::engine::general_purpose::URL_SAFE.encode(blob);
    let mut output = Vec::with_capacity(DEVICE_MAGIC.len() + encoded.len());
    output.extend_from_slice(DEVICE_MAGIC);
    output.extend_from_slice(encoded.as_bytes());
    Ok(output)
}

fn decrypt(bytes: &[u8], key: &[u8; 32]) -> io::Result<Vec<u8>> {
    let encoded = &bytes[DEVICE_MAGIC.len()..];
    let blob = base64::engine::general_purpose::URL_SAFE
        .decode(encoded)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "device.json is damaged"))?;
    let header_size = KCV_SIZE + NONCE_SIZE;
    if blob.len() <= header_size + 16 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "device.json is damaged",
        ));
    }
    let kcv_start = 0;
    let kcv_end = kcv_start + KCV_SIZE;
    let nonce_end = kcv_end + NONCE_SIZE;
    let kcv = &blob[kcv_start..kcv_end];
    if kcv != key_check_value(key) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "device.json key mismatch",
        ));
    }
    let cipher = Aes256Gcm::new_from_slice(key).map_err(io::Error::other)?;
    let aad = [DEVICE_MAGIC, kcv].concat();
    cipher
        .decrypt(
            Nonce::from_slice(&blob[kcv_end..nonce_end]),
            aes_gcm::aead::Payload {
                msg: &blob[nonce_end..],
                aad: &aad,
            },
        )
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "device.json authentication failed",
            )
        })
}

fn key_check_value(key: &[u8; 32]) -> [u8; KCV_SIZE] {
    let mut hasher = Sha256::new();
    hasher.update(b"coglink.device.kcv");
    hasher.update(key);
    hasher.finalize()[..KCV_SIZE]
        .try_into()
        .expect("fixed digest length")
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

#[cfg(unix)]
fn set_directory_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn set_directory_permissions(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> io::Result<()> {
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

    fn identity() -> DeviceIdentity {
        DeviceIdentity {
            device_id: "edge-1".into(),
            device_code: "ABCD-1234-5678".into(),
            device_secret: "secret".into(),
            center_url: Some("https://center.example".into()),
            enrolled_at: Some("2027-01-01T00:00:00Z".into()),
            local_password: "password".into(),
            extra: BTreeMap::from([("legacy".into(), serde_json::json!("kept"))]),
        }
    }

    #[test]
    fn reads_old_device_json_without_local_password_and_preserves_fields() {
        let directory = temp_dir();
        fs::create_dir_all(&directory).unwrap();
        fs::write(
            directory.join("device.json"),
            r#"{"device_id":"edge-1","device_code":"ABCD-1234-5678","device_secret":"secret","center_url":"https://center","enrolled_at":"now"}"#,
        )
        .unwrap();
        let loaded = DeviceIdentity::load(&directory).unwrap();
        assert_eq!(loaded.local_password, "");
        loaded.save_atomic(&directory).unwrap();
        let saved: serde_json::Value =
            serde_json::from_slice(&fs::read(directory.join("device.json")).unwrap()).unwrap();
        assert_eq!(saved["device_code"], "ABCD-1234-5678");
        assert_eq!(saved["center_url"], "https://center");
        assert_eq!(saved["enrolled_at"], "now");
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn encrypts_and_reads_python_compatible_device_file() {
        let directory = temp_dir();
        let value = identity();
        value
            .save_atomic_with_key(&directory, "enroll-token-123")
            .unwrap();
        let raw = fs::read(directory.join("device.json")).unwrap();
        assert!(raw.starts_with(DEVICE_MAGIC));
        assert_eq!(
            DeviceIdentity::load_with_key(&directory, "enroll-token-123").unwrap(),
            value
        );
        assert!(DeviceIdentity::load_with_key(&directory, "wrong").is_err());
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn redacts_credentials_and_uses_private_directory() {
        let directory = temp_dir();
        let value = identity();
        value.save_atomic(&directory).unwrap();
        let debug = format!("{value:?}");
        assert!(!debug.contains("TOP-SECRET-DEVICE-KEY"));
        assert!(!debug.contains("987654"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                fs::metadata(directory.join("device.json"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn enrollment_lock_is_exclusive() {
        let directory = temp_dir();
        let first = EnrollmentLock::acquire(&directory).unwrap();
        assert!(EnrollmentLock::acquire(&directory).is_err());
        drop(first);
        assert!(EnrollmentLock::acquire(&directory).is_ok());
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
