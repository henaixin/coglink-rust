//! Wire contracts shared by Center, Client, and Edge.

pub mod errors;
pub mod query_embedding;
pub mod tools;
pub mod ws;

pub use errors::{ErrorCode, ErrorObject, ErrorSource, retryable_table};
pub use query_embedding::{QueryEmbeddingRequest, QueryEmbeddingResponse};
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

    #[test]
    fn websocket_discriminator_mismatch_is_rejected() {
        let frame = serde_json::json!({"type":"registered","request_id":"r1","role":"client","entity_id":"c1","secret":"secret"});
        assert!(serde_json::from_value::<ws::RegisterMessage>(frame).is_err());
    }

    #[test]
    fn error_retryable_and_details_are_validated() {
        let mismatch = serde_json::json!({"code":"E_BUSY","message":"busy","retryable":false,"source":"center","request_id":"r1"});
        assert!(serde_json::from_value::<ErrorObject>(mismatch).is_err());
        let sensitive = serde_json::json!({"code":"E_NOT_FOUND","message":"missing","retryable":false,"source":"center","request_id":"r1","details":{"token":"secret","api_key":"ak","token_store":"inline","note":"Bearer abcdef and token=xyz","nested":{"password":"pw","safe":"ok"}}});
        let error: ErrorObject = serde_json::from_value(sensitive).unwrap();
        let details = error.details().unwrap();
        assert_eq!(details["token"], "******");
        assert_eq!(details["api_key"], "******");
        assert_eq!(details["token_store"], "inline");
        assert_eq!(details["note"], "Bearer ****** and token=******");
        assert_eq!(details["nested"]["safe"], "ok");
        let round_trip = serde_json::to_value(error).unwrap();
        assert_eq!(round_trip["details"]["token"], "******");
        for text in [
            "token=abcx中",
            "token=aaaaaaaaaaaatoken=abc",
            "token=aaaaaaaaaaaa token=def",
        ] {
            let wire = serde_json::json!({"code":"E_NOT_FOUND","message":"missing","retryable":false,"source":"center","request_id":"r1","details":{"note":text}});
            let _: ErrorObject = serde_json::from_value(wire).unwrap();
        }
        let invalid = serde_json::json!({"code":"E_NOT_FOUND","message":"missing","retryable":false,"source":"center","request_id":"r1","details":"Bearer abcdef"});
        assert!(serde_json::from_value::<ErrorObject>(invalid).is_err());
        assert!(
            ErrorObject::new(ErrorCode::ENotFound, "m", ErrorSource::Center, "r1")
                .with_details(serde_json::json!("bad"))
                .is_err()
        );
        let semantic = serde_json::json!({"code":"E_NOT_FOUND","message":"missing","retryable":false,"source":"center","request_id":"r1","details":{"a":"token=abc\ntoken=def","b":"(Bearer abcdef)","c":"api-key=abc"}});
        let semantic: ErrorObject = serde_json::from_value(semantic).unwrap();
        let details = semantic.details().unwrap();
        assert_eq!(details["a"], "token=******\ntoken=******");
        assert_eq!(details["b"], "(Bearer ******)");
        assert_eq!(details["c"], "api-key=******");
        let combined = serde_json::json!({"code":"E_NOT_FOUND","message":"missing","retryable":false,"source":"center","request_id":"r1","details":{"note":"Bearer https://user:pw@host/path"}});
        let combined: ErrorObject = serde_json::from_value(combined).unwrap();
        assert_eq!(
            combined.details().unwrap()["note"],
            "Bearer ******://user:******@host/path"
        );
        let single = serde_json::json!({"code":"E_NOT_FOUND","message":"missing","retryable":false,"source":"center","request_id":"r1","details":{"note":"token=abc\ntoken=def"}});
        let single: ErrorObject = serde_json::from_value(single).unwrap();
        assert_eq!(
            serde_json::to_value(single).unwrap()["details"]["note"],
            "token=******\ntoken=******"
        );
    }
}
