use std::time::Duration;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

const DEFAULT_MAX_DELAY_SECONDS: u32 = 300;
const MAX_DELAY_SECONDS: u32 = 86_400;

/// How a deployment replaces actors still running the previous code.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "mode",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum CodeUpdate {
    Immediate {},
    /// Active actors keep serving on the previous code until they go idle or the delay ends.
    Deferred {
        #[serde(default = "default_max_delay")]
        max_delay_seconds: u32,
    },
}

impl Default for CodeUpdate {
    fn default() -> Self {
        Self::Deferred {
            max_delay_seconds: DEFAULT_MAX_DELAY_SECONDS,
        }
    }
}

impl CodeUpdate {
    pub(crate) fn validate(self) -> Result<()> {
        if let Self::Deferred { max_delay_seconds } = self {
            ensure!(
                max_delay_seconds <= MAX_DELAY_SECONDS,
                "codeUpdate.maxDelaySeconds must be at most {MAX_DELAY_SECONDS}"
            );
        }
        Ok(())
    }

    /// How long previous hosts may keep serving; `None` replaces them now.
    pub(crate) fn max_delay(self) -> Option<Duration> {
        match self {
            Self::Deferred { max_delay_seconds } if max_delay_seconds > 0 => {
                Some(Duration::from_secs(max_delay_seconds.into()))
            }
            _ => None,
        }
    }
}

fn default_max_delay() -> u32 {
    DEFAULT_MAX_DELAY_SECONDS
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/code_update.rs"]
mod tests;
