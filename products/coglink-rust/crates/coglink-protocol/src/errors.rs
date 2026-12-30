use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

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

#[derive(Debug, Clone, PartialEq)]
pub struct ErrorObject {
    code: ErrorCode,
    message: String,
    retryable: bool,
    source: ErrorSource,
    request_id: String,
    hint: Option<String>,
    details: Option<serde_json::Value>,
}

impl Serialize for ErrorObject {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("ErrorObject", 7)?;
        state.serialize_field("code", &self.code)?;
        state.serialize_field("message", &self.message)?;
        state.serialize_field("retryable", &self.code.retryable())?;
        state.serialize_field("source", &self.source)?;
        state.serialize_field("request_id", &self.request_id)?;
        if let Some(hint) = &self.hint {
            state.serialize_field("hint", hint)?;
        }
        if let Some(details) = &self.details {
            state.serialize_field("details", &sanitize_details(details.clone()))?;
        }
        state.end()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ErrorObjectWire {
    code: ErrorCode,
    message: String,
    retryable: bool,
    source: ErrorSource,
    request_id: String,
    hint: Option<String>,
    details: Option<serde_json::Value>,
}
impl<'de> Deserialize<'de> for ErrorObject {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = ErrorObjectWire::deserialize(deserializer)?;
        if raw.retryable != raw.code.retryable() {
            return Err(serde::de::Error::custom(
                "retryable does not match error code table",
            ));
        }
        if let Some(details) = &raw.details
            && !details.is_object()
        {
            return Err(serde::de::Error::custom(
                "details must be a JSON object or null",
            ));
        }
        Ok(Self {
            code: raw.code,
            message: raw.message,
            retryable: raw.retryable,
            source: raw.source,
            request_id: raw.request_id,
            hint: raw.hint,
            details: raw.details.map(sanitize_details),
        })
    }
}
fn sanitize_details(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(entries) => serde_json::Value::Object(
            entries
                .into_iter()
                .map(|(key, value)| {
                    let normalized = key.trim().to_ascii_lowercase().replace('-', "_");
                    let safe = matches!(
                        normalized.as_str(),
                        "token_store"
                            | "token_type"
                            | "token_ttl_days"
                            | "client_token_ref"
                            | "secret_ref"
                    );
                    let sensitive = !safe
                        && matches!(
                            normalized.as_str(),
                            "authorization"
                                | "bearer"
                                | "client_secret"
                                | "cookie"
                                | "credential"
                                | "credentials"
                                | "csrf_token"
                                | "device_secret"
                                | "password"
                                | "passwd"
                                | "private_key"
                                | "pwd"
                                | "secret"
                                | "secret_hash"
                                | "session"
                                | "session_id"
                                | "set_cookie"
                                | "token"
                                | "token_hash"
                                | "admin_password"
                                | "connection_password"
                                | "api_key"
                                | "apikey"
                                | "access_token"
                                | "refresh_token"
                        )
                        || (!safe
                            && [
                                "_token",
                                "_secret",
                                "_password",
                                "_passwd",
                                "_api_key",
                                "_private_key",
                                "_credential",
                            ]
                            .iter()
                            .any(|suffix| normalized.ends_with(suffix)));
                    (
                        key,
                        if sensitive {
                            serde_json::Value::String("******".into())
                        } else {
                            sanitize_details(value)
                        },
                    )
                })
                .collect(),
        ),
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.into_iter().map(sanitize_details).collect())
        }
        serde_json::Value::String(text) => serde_json::Value::String(redact_text(&text)),
        other => other,
    }
}
fn redact_text(input: &str) -> String {
    let mut text = input.to_owned();
    text = redact_bearer(&text);
    text = redact_key_values(&text);
    redact_url_credentials(&text)
}

fn redact_bearer(input: &str) -> String {
    let mut output = String::new();
    let mut rest = input;
    while let Some(relative) = rest.to_ascii_lowercase().find("bearer") {
        let (before, candidate) = rest.split_at(relative);
        let after = &candidate[6..];
        let whitespace = after
            .chars()
            .take_while(|character| character.is_whitespace())
            .count();
        if whitespace == 0 {
            output.push_str(before);
            output.push_str(&candidate[..6]);
            rest = after;
            continue;
        }
        let value = &after[whitespace..];
        let value_end = value
            .char_indices()
            .find(|(_, character)| character.is_whitespace())
            .map_or(value.len(), |(index, _)| index);
        if value[..value_end].chars().count() < 4 {
            output.push_str(before);
            output.push_str(&candidate[..6 + whitespace + value_end]);
        } else {
            output.push_str(before);
            output.push_str(&candidate[..6]);
            output.push(' ');
            output.push_str("******");
        }
        rest = &value[value_end..];
    }
    output.push_str(rest);
    output
}

fn redact_key_values(input: &str) -> String {
    let keys = [
        "token", "secret", "password", "passwd", "pwd", "api_key", "api-key", "apikey",
    ];
    let mut output = input.to_owned();
    for key in keys {
        let mut search_from = 0;
        while search_from < output.len() {
            let lower = output[search_from..].to_ascii_lowercase();
            let Some(relative) = lower.find(key) else {
                break;
            };
            let start = search_from + relative;
            let before_is_word = start > 0
                && output[..start]
                    .chars()
                    .next_back()
                    .is_some_and(|character| character.is_ascii_alphanumeric() || character == '_');
            let key_end = start + key.len();
            let after_is_word = output[key_end..]
                .chars()
                .next()
                .is_some_and(|character| character.is_ascii_alphanumeric() || character == '_');
            if before_is_word || after_is_word {
                search_from = key_end;
                continue;
            }
            let suffix = &output[key_end..];
            let Some(delimiter_offset) = suffix.find(['=', ':']) else {
                break;
            };
            let delimiter_end = key_end + delimiter_offset + 1;
            let value = &output[delimiter_end..];
            let whitespace = value
                .chars()
                .take_while(|character| character.is_whitespace())
                .count();
            let value = &value[whitespace..];
            let value_end = if let Some(stripped) = value.strip_prefix('"') {
                stripped.find('"').map_or(value.len(), |index| index + 2)
            } else if let Some(stripped) = value.strip_prefix('\'') {
                stripped.find('\'').map_or(value.len(), |index| index + 2)
            } else {
                value.find([' ', ',', ';', '&']).unwrap_or(value.len())
            };
            let end = delimiter_end + whitespace + value_end;
            let value_start = delimiter_end + whitespace;
            output.replace_range(value_start..end, "******");
            search_from = value_start + 6;
        }
    }
    output
}

fn redact_url_credentials(input: &str) -> String {
    let mut output = input.to_owned();
    let mut search_from = 0;
    while let Some(relative) = output[search_from..].find("://") {
        let authority_start = search_from + relative + 3;
        let authority = &output[authority_start..];
        let authority_end = authority
            .find(['/', '?', '#', ' ', '\t'])
            .map_or(output.len(), |index| authority_start + index);
        let authority = &output[authority_start..authority_end];
        let Some(at) = authority.find('@') else {
            search_from = authority_end;
            continue;
        };
        let user_info = &authority[..at];
        let Some(colon) = user_info.find(':') else {
            search_from = authority_end;
            continue;
        };
        let password_start = authority_start + colon + 1;
        let password_end = authority_start + at;
        output.replace_range(password_start..password_end, "******");
        search_from = password_start + 6;
    }
    output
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
    pub fn details(&self) -> Option<&serde_json::Value> {
        self.details.as_ref()
    }
    pub fn code(&self) -> ErrorCode {
        self.code
    }
    pub fn message(&self) -> &str {
        &self.message
    }
    pub fn retryable(&self) -> bool {
        self.code.retryable()
    }
    pub fn source(&self) -> ErrorSource {
        self.source
    }
    pub fn request_id(&self) -> &str {
        &self.request_id
    }
    pub fn hint(&self) -> Option<&str> {
        self.hint.as_deref()
    }
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }
    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = Some(sanitize_details(details));
        self
    }
}
pub fn retryable_table() -> [(ErrorCode, bool); 46] {
    ErrorCode::ALL.map(|code| (code, code.retryable()))
}
