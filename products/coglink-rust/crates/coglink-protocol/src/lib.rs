//! Wire contracts shared by Center, Client, and Edge.

pub mod errors;
pub mod tools;
pub mod ws;

pub use errors::{ErrorCode, ErrorObject, ErrorSource, retryable_table};
pub use tools::{ALL_TOOLS, TOOL_GROUPS, ToolGroup, ToolName};
pub use ws::{TaskOutcome, WsMessage, WsMessageType, WsRole};

/// The protocol version advertised by the initial workspace skeleton.
pub const PROTOCOL_VERSION_TEXT: &str = "0.1";
pub const PROTOCOL_VERSION: &str = PROTOCOL_VERSION_TEXT;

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
            protocol_version: PROTOCOL_VERSION_TEXT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ALL_TOOLS, ErrorCode, ErrorObject, ErrorSource, PROTOCOL_VERSION, ServiceIdentity, ws,
    };

    #[test]
    fn identity_uses_workspace_protocol_version() {
        assert_eq!(
            ServiceIdentity::new("coglink-center").protocol_version,
            PROTOCOL_VERSION
        );
    }

    #[test]
    fn frozen_tool_and_error_counts_match_python_contract() {
        assert_eq!(ALL_TOOLS.len(), 17);
        assert_eq!(ErrorCode::ALL.len(), 46);
        assert!(ErrorCode::EBusy.retryable());
        assert!(!ErrorCode::EInvalidParams.retryable());
        let tools: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/tools.json")).unwrap();
        assert_eq!(tools["ljb"].as_array().unwrap().len(), 5);
        assert_eq!(tools["kb"].as_array().unwrap().len(), 7);
        assert_eq!(tools["sync"].as_array().unwrap().len(), 5);
        let errors: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/errors.json")).unwrap();
        assert_eq!(errors["codes"].as_array().unwrap().len(), 46);
    }

    #[test]
    fn error_serializes_wire_code_and_source() {
        let error = ErrorObject::new(
            ErrorCode::EAuthForbidden,
            "denied",
            ErrorSource::Center,
            "req-1",
        );
        let json = serde_json::to_value(error).expect("error is serializable");
        assert_eq!(json["code"], "E_AUTH_FORBIDDEN");
        assert_eq!(json["source"], "center");
        assert_eq!(json["retryable"], false);
    }

    #[test]
    fn all_websocket_message_shapes_deserialize() {
        let frames: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../fixtures/ws_frames.json")).unwrap();
        assert_eq!(frames.len(), 14);
        for frame in frames {
            match frame["type"].as_str().unwrap() {
                "peers" => {
                    let _: ws::PeersMessage = serde_json::from_value(frame).unwrap();
                }
                "peers_update" => {
                    let _: ws::PeersUpdateMessage = serde_json::from_value(frame).unwrap();
                }
                "connect_request" => {
                    let _: ws::ConnectRequestMessage = serde_json::from_value(frame).unwrap();
                }
                "connect_response" => {
                    let _: ws::ConnectResponseMessage = serde_json::from_value(frame).unwrap();
                }
                "conn_close" => {
                    let _: ws::ConnCloseMessage = serde_json::from_value(frame).unwrap();
                }
                _ => {}
            };
        }
    }
}
