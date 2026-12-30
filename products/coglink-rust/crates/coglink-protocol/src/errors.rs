use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ErrorCode {
    #[serde(rename = "E_INVALID_PARAMS")]
    EInvalidParams,
    #[serde(rename = "E_INVALID_PATH")]
    EInvalidPath,
    #[serde(rename = "E_PAYLOAD_TOO_LARGE")]
    EPayloadTooLarge,
    #[serde(rename = "E_NOT_FOUND")]
    ENotFound,
    #[serde(rename = "E_AUTH_UNAUTHORIZED")]
    EAuthUnauthorized,
    #[serde(rename = "E_AUTH_FORBIDDEN")]
    EAuthForbidden,
    #[serde(rename = "E_DEVICE_RESET")]
    EDeviceReset,
    #[serde(rename = "E_DEVICE_EVICTED")]
    EDeviceEvicted,
    #[serde(rename = "E_CONFLICT")]
    EConflict,
    #[serde(rename = "E_IDEMPOTENCY_CONFLICT")]
    EIdempotencyConflict,
    #[serde(rename = "E_RATE_LIMITED")]
    ERateLimited,
    #[serde(rename = "E_PROTOCOL_VERSION")]
    EProtocolVersion,
    #[serde(rename = "E_CAPABILITY")]
    ECapability,
    #[serde(rename = "E_KEY_VERSION")]
    EKeyVersion,
    #[serde(rename = "E_TTL_EXCEED")]
    ETtlExceed,
    #[serde(rename = "E_UNAVAILABLE")]
    EUnavailable,
    #[serde(rename = "E_INTERNAL")]
    EInternal,
    #[serde(rename = "E_DEVICE_NOT_FOUND")]
    EDeviceNotFound,
    #[serde(rename = "E_DEVICE_OFFLINE")]
    EDeviceOffline,
    #[serde(rename = "E_SESSION_EXPIRED")]
    ESessionExpired,
    #[serde(rename = "E_SESSION_PEER_GONE")]
    ESessionPeerGone,
    #[serde(rename = "E_SESSION_SERVER_GONE")]
    ESessionServerGone,
    #[serde(rename = "E_SESSION_FOREIGN")]
    ESessionForeign,
    #[serde(rename = "E_TASK_NOT_STARTED")]
    ETaskNotStarted,
    #[serde(rename = "E_TASK_UNKNOWN")]
    ETaskUnknown,
    #[serde(rename = "E_TASK_FAILED")]
    ETaskFailed,
    #[serde(rename = "E_TASK_CANCELLED")]
    ETaskCancelled,
    #[serde(rename = "E_BUSY")]
    EBusy,
    #[serde(rename = "E_KB_VERSION_NOT_FOUND")]
    EKbVersionNotFound,
    #[serde(rename = "E_KB_VERSION_INCOMPATIBLE")]
    EKbVersionIncompatible,
    #[serde(rename = "E_KB_BASE_VERSION_CONFLICT")]
    EKbBaseVersionConflict,
    #[serde(rename = "E_KB_SYNC_UNAVAILABLE")]
    EKbSyncUnavailable,
    #[serde(rename = "E_KB_SYNC_TIMEOUT")]
    EKbSyncTimeout,
    #[serde(rename = "E_KB_HASH_MISMATCH")]
    EKbHashMismatch,
    #[serde(rename = "E_KB_INDEX_CORRUPT")]
    EKbIndexCorrupt,
    #[serde(rename = "E_KB_REVISION_CONFLICT")]
    EKbRevisionConflict,
    #[serde(rename = "E_KB_SUBMISSION_STATE")]
    EKbSubmissionState,
    #[serde(rename = "E_KB_PATH_MISSING")]
    EKbPathMissing,
    #[serde(rename = "E_KB_UNCOMMITTED")]
    EKbUncommitted,
    #[serde(rename = "E_EXTRACT_UNSUPPORTED")]
    EExtractUnsupported,
    #[serde(rename = "E_EXTRACT_FAILED")]
    EExtractFailed,
    #[serde(rename = "E_EDGE_TOKEN")]
    EEdgeToken,
    #[serde(rename = "E_EDGE_ENROLL_RATE")]
    EEdgeEnrollRate,
    #[serde(rename = "E_EDGE_ENROLL_CONFLICT")]
    EEdgeEnrollConflict,
    #[serde(rename = "E_EDGE_NET")]
    EEdgeNet,
    #[serde(rename = "E_EDGE_QUOTA")]
    EEdgeQuota,
}

impl ErrorCode {
    pub const ALL: [Self; 46] = [
        Self::EInvalidParams,
        Self::EInvalidPath,
        Self::EPayloadTooLarge,
        Self::ENotFound,
        Self::EAuthUnauthorized,
        Self::EAuthForbidden,
        Self::EDeviceReset,
        Self::EDeviceEvicted,
        Self::EConflict,
        Self::EIdempotencyConflict,
        Self::ERateLimited,
        Self::EProtocolVersion,
        Self::ECapability,
        Self::EKeyVersion,
        Self::ETtlExceed,
        Self::EUnavailable,
        Self::EInternal,
        Self::EDeviceNotFound,
        Self::EDeviceOffline,
        Self::ESessionExpired,
        Self::ESessionPeerGone,
        Self::ESessionServerGone,
        Self::ESessionForeign,
        Self::ETaskNotStarted,
        Self::ETaskUnknown,
        Self::ETaskFailed,
        Self::ETaskCancelled,
        Self::EBusy,
        Self::EKbVersionNotFound,
        Self::EKbVersionIncompatible,
        Self::EKbBaseVersionConflict,
        Self::EKbSyncUnavailable,
        Self::EKbSyncTimeout,
        Self::EKbHashMismatch,
        Self::EKbIndexCorrupt,
        Self::EKbRevisionConflict,
        Self::EKbSubmissionState,
        Self::EKbPathMissing,
        Self::EKbUncommitted,
        Self::EExtractUnsupported,
        Self::EExtractFailed,
        Self::EEdgeToken,
        Self::EEdgeEnrollRate,
        Self::EEdgeEnrollConflict,
        Self::EEdgeNet,
        Self::EEdgeQuota,
    ];
    pub const fn retryable(self) -> bool {
        matches!(
            self,
            Self::ERateLimited
                | Self::EUnavailable
                | Self::EDeviceNotFound
                | Self::EDeviceOffline
                | Self::ESessionExpired
                | Self::ESessionPeerGone
                | Self::ESessionServerGone
                | Self::ETaskNotStarted
                | Self::EBusy
                | Self::EKbSyncUnavailable
                | Self::EKbSyncTimeout
                | Self::EKbHashMismatch
                | Self::EKbIndexCorrupt
                | Self::EKbUncommitted
                | Self::EEdgeEnrollRate
                | Self::EEdgeNet
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ErrorSource {
    LocalClient,
    Center,
    EdgeAgent,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorObject {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    pub source: ErrorSource,
    pub request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}
impl ErrorObject {
    pub fn new(
        code: ErrorCode,
        message: impl Into<String>,
        source: ErrorSource,
        request_id: impl Into<String>,
    ) -> Self {
        Self {
            retryable: code.retryable(),
            code,
            message: message.into(),
            source,
            request_id: request_id.into(),
            hint: None,
            details: None,
        }
    }
}
pub fn retryable_table() -> [(ErrorCode, bool); 46] {
    ErrorCode::ALL.map(|code| (code, code.retryable()))
}
