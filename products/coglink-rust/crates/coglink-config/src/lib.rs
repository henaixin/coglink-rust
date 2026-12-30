//! Shared configuration primitives for Coglink services.

/// The default deployment environment used by all binaries.
pub const DEFAULT_ENVIRONMENT: &str = "site";

/// Runtime configuration shared by the service binaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub environment: String,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            environment: DEFAULT_ENVIRONMENT.to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_ENVIRONMENT, RuntimeConfig};

    #[test]
    fn defaults_to_site_environment() {
        assert_eq!(RuntimeConfig::default().environment, DEFAULT_ENVIRONMENT);
    }
}
