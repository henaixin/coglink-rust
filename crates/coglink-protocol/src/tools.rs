use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolName {
    LjbCall,
    LjbConnect,
    LjbDisconnect,
    LjbSession,
    LjbDevices,
    KbSearch,
    KbOutline,
    KbRead,
    KbBacklinks,
    KbStatus,
    KbExtract,
    KbReindex,
    SyncStatus,
    SyncSubmit,
    SyncDownload,
    SyncListSubmissions,
    SyncGetSubmission,
}
impl ToolName {
    pub const ALL: [Self; 17] = [
        Self::LjbCall,
        Self::LjbConnect,
        Self::LjbDisconnect,
        Self::LjbSession,
        Self::LjbDevices,
        Self::KbSearch,
        Self::KbOutline,
        Self::KbRead,
        Self::KbBacklinks,
        Self::KbStatus,
        Self::KbExtract,
        Self::KbReindex,
        Self::SyncStatus,
        Self::SyncSubmit,
        Self::SyncDownload,
        Self::SyncListSubmissions,
        Self::SyncGetSubmission,
    ];
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolGroup {
    Ljb,
    Kb,
    Sync,
}
pub const TOOL_GROUPS: [(ToolGroup, &[ToolName]); 3] = [
    (
        ToolGroup::Ljb,
        &[
            ToolName::LjbCall,
            ToolName::LjbConnect,
            ToolName::LjbDisconnect,
            ToolName::LjbSession,
            ToolName::LjbDevices,
        ],
    ),
    (
        ToolGroup::Kb,
        &[
            ToolName::KbSearch,
            ToolName::KbOutline,
            ToolName::KbRead,
            ToolName::KbBacklinks,
            ToolName::KbStatus,
            ToolName::KbExtract,
            ToolName::KbReindex,
        ],
    ),
    (
        ToolGroup::Sync,
        &[
            ToolName::SyncStatus,
            ToolName::SyncSubmit,
            ToolName::SyncDownload,
            ToolName::SyncListSubmissions,
            ToolName::SyncGetSubmission,
        ],
    ),
];
pub const ALL_TOOLS: [ToolName; 17] = ToolName::ALL;
