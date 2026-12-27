//! The inactive protocol 3 result of `ui.bootstrap`.

use orch_domain::{NotificationPreferences, PromptMode, TuiPaletteName};
use serde::{Deserialize, Serialize};

/// The project and host preferences used to launch the UI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchContext3 {
    pub project_name: String,
    pub version: String,
    pub default_adapter: String,
    pub palette: TuiPaletteName,
    pub activity_filter: String,
    pub notifications: NotificationPreferences,
    /// A present JSON null represents an uncapped project.
    #[serde(deserialize_with = "Option::deserialize")]
    pub max_concurrent: Option<u32>,
    pub max_concurrent_default: bool,
    pub dispatch_on: bool,
    pub prompt_mode: PromptMode,
    pub startup_warnings: Vec<String>,
}
