//! Action contracts shared by Edge and Client.

use coglink_plink::{PLINK_BINARY_SHA256, PLINK_VERSION, SerialCommand, verify_cached};
use std::path::PathBuf;

pub const CRATE_NAME: &str = "coglink-actions";
pub const SERIAL_EXEC: &str = "serial_exec";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionResult {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SerialExecParams {
    pub port: String,
    pub baud: u32,
    pub input: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActionError {
    InvalidParams(String),
    Unsupported,
    Io(String),
}

impl std::fmt::Display for ActionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidParams(message) => write!(f, "invalid serial_exec parameters: {message}"),
            Self::Unsupported => f.write_str("serial_exec is unavailable on this platform"),
            Self::Io(message) => f.write_str(message),
        }
    }
}
impl std::error::Error for ActionError {}

pub fn parse_serial_params(
    port: &str,
    baud: u32,
    input: &[u8],
) -> Result<SerialExecParams, ActionError> {
    let port = port.trim();
    if !valid_serial_port(port) {
        return Err(ActionError::InvalidParams(
            "port must be a COM port or absolute path".into(),
        ));
    }
    if baud == 0 {
        return Err(ActionError::InvalidParams(
            "baud must be greater than zero".into(),
        ));
    }
    Ok(SerialExecParams {
        port: port.into(),
        baud,
        input: input.to_vec(),
    })
}

fn valid_serial_port(port: &str) -> bool {
    if port.is_empty() || port.contains("..") {
        return false;
    }
    if let Some(prefix) = port.get(..3)
        && prefix.eq_ignore_ascii_case("COM")
    {
        let number = &port[3..];
        return !number.is_empty() && number.chars().all(|character| character.is_ascii_digit());
    }
    port.starts_with('/')
}

pub fn serial_command(executable: impl Into<PathBuf>, params: &SerialExecParams) -> SerialCommand {
    SerialCommand::new(executable, &params.port, params.baud)
}

pub fn execute_serial(
    executable: impl Into<PathBuf>,
    params: &SerialExecParams,
) -> Result<ActionResult, ActionError> {
    let executable = executable.into();
    if !cfg!(windows) {
        return Err(ActionError::Unsupported);
    }
    let expected_sha256 = executable
        .parent()
        .and_then(|directory| directory.file_name())
        .and_then(|name| name.to_str())
        .filter(|name| *name == PLINK_BINARY_SHA256)
        .ok_or_else(|| ActionError::Io("serial_exec Plink path has no expected SHA-256".into()))?;
    let version = executable
        .parent()
        .and_then(|directory| directory.parent())
        .and_then(|directory| directory.file_name())
        .and_then(|name| name.to_str())
        .ok_or_else(|| ActionError::Io("serial_exec Plink path has no version directory".into()))?;
    if version != PLINK_VERSION {
        return Err(ActionError::Io(
            "serial_exec Plink version is not trusted".into(),
        ));
    }
    verify_cached(&executable, expected_sha256).map_err(|error| {
        ActionError::Io(format!("serial_exec Plink integrity check failed: {error}"))
    })?;
    let command = serial_command(executable, params);
    let mut child = std::process::Command::new(command.executable)
        .args(command.args)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .map_err(|error| ActionError::Io(format!("serial_exec failed to start: {error}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        use std::io::Write;
        stdin
            .write_all(&params.input)
            .map_err(|error| ActionError::Io(format!("serial_exec failed to write: {error}")))?;
    }
    let output = child
        .wait_with_output()
        .map_err(|error| ActionError::Io(format!("serial_exec failed to finish: {error}")))?;
    Ok(ActionResult {
        stdout: output.stdout,
        stderr: output.stderr,
        exit_code: output.status.code(),
    })
}

/// Capabilities advertised in the WebSocket register message.
pub fn capabilities() -> Vec<String> {
    let mut values = Vec::new();
    if cfg!(windows) {
        values.push(SERIAL_EXEC.to_owned());
        values.push("serial_exec=true".into());
    } else {
        values.push("serial_exec=false".into());
    }
    values.push(format!("os={}", std::env::consts::OS));
    values.push(format!("arch={}", std::env::consts::ARCH));
    values
}

pub fn execute_serial_verified(
    executable: impl Into<PathBuf>,
    expected_sha256: &str,
    params: &SerialExecParams,
) -> Result<ActionResult, ActionError> {
    let executable = executable.into();
    if !cfg!(windows) {
        return Err(ActionError::Unsupported);
    }
    if expected_sha256 != PLINK_BINARY_SHA256 {
        return Err(ActionError::Io(
            "serial_exec expected SHA-256 is not trusted".into(),
        ));
    }
    verify_cached(&executable, expected_sha256).map_err(|error| {
        ActionError::Io(format!("serial_exec Plink integrity check failed: {error}"))
    })?;
    execute_serial(executable, params)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serial_params_reject_missing_port_and_zero_baud() {
        assert!(matches!(
            parse_serial_params("", 115200, b""),
            Err(ActionError::InvalidParams(_))
        ));
        assert!(matches!(
            parse_serial_params("COM1", 0, b""),
            Err(ActionError::InvalidParams(_))
        ));
        for port in ["../COM3", "COM3/../../etc", "not-a-port", "COM3 extra"] {
            assert!(matches!(
                parse_serial_params(port, 115200, b""),
                Err(ActionError::InvalidParams(_))
            ));
        }
        for port in ["C😀x", "😀😀"] {
            assert!(matches!(
                parse_serial_params(port, 115200, b""),
                Err(ActionError::InvalidParams(_))
            ));
        }
        assert_eq!(
            parse_serial_params("  COM3  ", 115200, b"").unwrap().port,
            "COM3"
        );
    }

    #[test]
    fn capabilities_mark_serial_unsupported_off_windows() {
        if !cfg!(windows) {
            assert!(capabilities().contains(&"serial_exec=false".to_owned()));
        }
    }

    #[test]
    fn serial_execution_is_unavailable_off_windows() {
        let params = parse_serial_params("COM1", 115200, b"ping").unwrap();
        if !cfg!(windows) {
            assert_eq!(
                execute_serial("plink.exe", &params),
                Err(ActionError::Unsupported)
            );
        }
    }
}
