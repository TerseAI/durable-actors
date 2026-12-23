use crate::{
    actor::{ActorInvocation, ActorSocketInvocation},
    control_plane::session::InvocationGrant,
    sandbox::secrets::CustomerSecrets,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct AssignmentRequest {
    pub environment: HashMap<String, String>,
    /// The project's secrets, apart from the environment so that nothing prints or keeps them.
    #[serde(default, skip_serializing_if = "CustomerSecrets::is_empty")]
    pub secrets: CustomerSecrets,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<InitialOperation>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct InitialOperation {
    pub request: InitialRequest,
    pub routing_ms: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum InitialRequest {
    Invoke {
        invocation: ActorInvocation,
        grant: Option<InvocationGrant>,
    },
    Socket {
        invocation: ActorSocketInvocation,
    },
}

/// How long a host assigned no call gets to start its actor: a large database restores for
/// minutes first.
pub(crate) const ASSIGNMENT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);

#[derive(Debug)]
pub(crate) struct AssignmentOutcomeUnknown;

impl std::fmt::Display for AssignmentOutcomeUnknown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("assignment operation may have executed; its outcome could not be confirmed")
    }
}

impl std::error::Error for AssignmentOutcomeUnknown {}

pub(crate) fn declined_before_execution(status: reqwest::StatusCode) -> bool {
    use reqwest::StatusCode;
    matches!(
        status,
        StatusCode::BAD_REQUEST | StatusCode::UNAUTHORIZED | StatusCode::CONFLICT
    )
}

/// The error for a `response` that declined the assignment, carrying the host's reason if it gave one.
pub(crate) async fn declined(mut response: reqwest::Response) -> anyhow::Error {
    let status = response.status();
    let decline = read_decline(&mut response).await.unwrap_or_default();
    anyhow::Error::new(decline).context(format!(
        "spare declined the assignment before running it: {status}"
    ))
}

async fn read_decline(response: &mut reqwest::Response) -> Option<AssignmentDecline> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        body.extend_from_slice(&chunk);
        if body.len() > 2 * MAX_DECLINE_MESSAGE_BYTES {
            return None;
        }
    }
    let decline: AssignmentDecline = serde_json::from_slice(&body).ok()?;
    Some(AssignmentDecline::new(decline.reason, &decline.message))
}

const MAX_DECLINE_MESSAGE_BYTES: usize = 4096;

/// Why a host answered an assignment without starting its actor. The actor's caller is shown it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AssignmentDecline {
    pub reason: DeclineReason,
    pub message: String,
}

impl AssignmentDecline {
    /// Only what the customer's own code said is passed on; any other reason has a fixed message,
    /// so that nothing of the platform's reaches the caller.
    pub(crate) fn new(reason: DeclineReason, detail: &str) -> Self {
        let message = match reason {
            DeclineReason::CodeLoadFailed => bounded(detail),
            _ => reason.summary(),
        };
        Self {
            reason,
            message: message.into(),
        }
    }
}

impl Default for AssignmentDecline {
    fn default() -> Self {
        Self::new(DeclineReason::HostStartFailed, "")
    }
}

impl std::fmt::Display for AssignmentDecline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.reason.as_str(), self.message)
    }
}

impl std::error::Error for AssignmentDecline {}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DeclineReason {
    CodeLoadFailed,
    InvalidAssignment,
    AlreadyAssigned,
    Unauthorized,
    #[serde(other)]
    HostStartFailed,
}

impl DeclineReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::CodeLoadFailed => "code_load_failed",
            Self::InvalidAssignment => "invalid_assignment",
            Self::AlreadyAssigned => "already_assigned",
            Self::Unauthorized => "unauthorized",
            Self::HostStartFailed => "host_start_failed",
        }
    }

    fn summary(self) -> &'static str {
        match self {
            Self::CodeLoadFailed => "the actor's code did not load",
            Self::InvalidAssignment => "the host found the assignment invalid",
            Self::AlreadyAssigned => "the host already had an assignment",
            Self::Unauthorized => "the host did not accept the assignment's credentials",
            Self::HostStartFailed => "the host could not start the actor",
        }
    }
}

fn bounded(text: &str) -> &str {
    let mut end = text.len().min(MAX_DECLINE_MESSAGE_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Whether an assignment that failed may succeed in another sandbox: this one was retired or
/// never answered. A sandbox that answered and declined, or any other failure, would repeat.
pub(crate) fn worth_another_sandbox(error: &anyhow::Error) -> bool {
    error.is::<super::SandboxRetired>()
        || error.downcast_ref::<reqwest::Error>().is_some_and(|error| {
            error.is_connect() || error.is_timeout() || error.is_request() || error.is_body()
        })
}
