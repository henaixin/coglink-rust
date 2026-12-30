//! Shared protocol types for Coglink services.

/// The protocol version advertised by the initial workspace skeleton.
pub const PROTOCOL_VERSION: &str = "0.1";

/// A minimal service identity used by startup and health-check paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceIdentity {
    pub name: &'static str,
    pub protocol_version: &'static str,
}

impl ServiceIdentity {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            protocol_version: PROTOCOL_VERSION,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PROTOCOL_VERSION, ServiceIdentity};

    #[test]
    fn identity_uses_workspace_protocol_version() {
        assert_eq!(
            ServiceIdentity::new("coglink-center").protocol_version,
            PROTOCOL_VERSION
        );
    }
}
