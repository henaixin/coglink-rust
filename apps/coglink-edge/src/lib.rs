use coglink_config::EdgeCenterConfig;
use coglink_identity::DeviceIdentity;
use coglink_protocol::WsRole;
use coglink_protocol::ws::RegisterMessage;
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    Registering,
    Registered,
}

#[derive(Debug, Clone)]
pub struct ReconnectPolicy {
    pub minimum: Duration,
    pub maximum: Duration,
    pub register_timeout: Duration,
}

impl From<&EdgeCenterConfig> for ReconnectPolicy {
    fn from(config: &EdgeCenterConfig) -> Self {
        Self {
            minimum: Duration::from_millis(config.reconnect_min_ms.max(1)),
            maximum: Duration::from_millis(
                config.reconnect_max_ms.max(config.reconnect_min_ms.max(1)),
            ),
            register_timeout: Duration::from_secs(config.register_timeout_seconds.max(1)),
        }
    }
}

pub struct EdgeSession {
    identity: DeviceIdentity,
    policy: ReconnectPolicy,
    state: ConnectionState,
    next_delay: Duration,
    register_started: Option<Instant>,
    last_heartbeat: Option<Instant>,
}

impl EdgeSession {
    pub fn new(identity: DeviceIdentity, policy: ReconnectPolicy) -> Self {
        let next_delay = policy.minimum;
        Self {
            identity,
            policy,
            state: ConnectionState::Disconnected,
            next_delay,
            register_started: None,
            last_heartbeat: None,
        }
    }

    pub fn state(&self) -> ConnectionState {
        self.state
    }

    pub fn begin_register(&mut self) -> RegisterMessage {
        self.state = ConnectionState::Registering;
        self.register_started = Some(Instant::now());
        RegisterMessage::new(
            Uuid::new_v4().to_string(),
            WsRole::Edge,
            self.identity.device_id.clone(),
            self.identity.device_secret.clone(),
        )
    }

    pub fn mark_registered(&mut self) {
        self.state = ConnectionState::Registered;
        self.register_started = None;
        self.last_heartbeat = Some(Instant::now());
        self.next_delay = self.policy.minimum;
    }

    pub fn mark_disconnected(&mut self) {
        self.state = ConnectionState::Disconnected;
        self.register_started = None;
        self.last_heartbeat = None;
        self.next_delay = self.next_delay.saturating_mul(2).min(self.policy.maximum);
    }

    pub fn reconnect_delay(&self) -> Duration {
        self.next_delay
    }

    pub fn registration_timed_out(&self, now: Instant) -> bool {
        self.state == ConnectionState::Registering
            && self
                .register_started
                .is_some_and(|started| now.duration_since(started) >= self.policy.register_timeout)
    }

    pub fn heartbeat_due(&self, now: Instant, interval: Duration) -> bool {
        self.state == ConnectionState::Registered
            && self
                .last_heartbeat
                .is_some_and(|last| now.duration_since(last) >= interval)
    }

    pub fn record_heartbeat(&mut self, now: Instant) {
        if self.state == ConnectionState::Registered {
            self.last_heartbeat = Some(now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity() -> DeviceIdentity {
        DeviceIdentity {
            device_id: "edge-1".into(),
            device_secret: "secret".into(),
            local_password: "password".into(),
        }
    }

    fn policy() -> ReconnectPolicy {
        ReconnectPolicy {
            minimum: Duration::from_millis(10),
            maximum: Duration::from_millis(40),
            register_timeout: Duration::from_millis(20),
        }
    }

    #[test]
    fn register_uses_device_identity_and_edge_role() {
        let mut session = EdgeSession::new(identity(), policy());
        let message = session.begin_register();
        assert_eq!(message.entity_id, "edge-1");
        assert_eq!(message.secret.exposed(), "secret");
        assert_eq!(message.role, WsRole::Edge);
        assert_eq!(session.state(), ConnectionState::Registering);
    }

    #[test]
    fn reconnect_backoff_grows_and_resets_after_registration() {
        let mut session = EdgeSession::new(identity(), policy());
        session.begin_register();
        session.mark_disconnected();
        assert_eq!(session.reconnect_delay(), Duration::from_millis(20));
        session.begin_register();
        session.mark_disconnected();
        assert_eq!(session.reconnect_delay(), Duration::from_millis(40));
        session.begin_register();
        session.mark_registered();
        assert_eq!(session.reconnect_delay(), Duration::from_millis(10));
    }

    #[test]
    fn registration_timeout_and_heartbeat_are_observable() {
        let mut session = EdgeSession::new(identity(), policy());
        let now = Instant::now();
        session.begin_register();
        assert!(session.registration_timed_out(now + Duration::from_millis(25)));
        session.mark_registered();
        assert!(session.heartbeat_due(now + Duration::from_secs(1), Duration::from_millis(1)));
        session.record_heartbeat(now + Duration::from_secs(1));
        assert!(!session.heartbeat_due(now + Duration::from_secs(1), Duration::from_millis(1)));
    }
}
