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

/// Whether an assignment that failed may succeed in another sandbox: this one was retired or
/// never answered. A sandbox that answered and declined, or any other failure, would repeat.
pub(crate) fn worth_another_sandbox(error: &anyhow::Error) -> bool {
    error.is::<super::SandboxRetired>()
        || error.downcast_ref::<reqwest::Error>().is_some_and(|error| {
            error.is_connect() || error.is_timeout() || error.is_request() || error.is_body()
        })
}
