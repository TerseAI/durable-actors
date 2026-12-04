//! Browser sessions a backend revoked on an actor.

use opentelemetry::logs::AnyValue;

use super::{PlatformEvent, PlatformRecord};
use crate::{actor::ActorKey, request_traces::otlp};

pub(crate) const REVOKED: &str = "durable_actors.sessions.revoked";

/// Sessions for `subject` on the actor, or for every subject, issued before `revoked_before_ms`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SessionRevocation {
    pub actor: ActorKey,
    pub subject: Option<String>,
    pub revoked_before_ms: i64,
    pub at_ms: u64,
}

impl PlatformEvent for SessionRevocation {
    fn project_id(&self) -> &str {
        &self.actor.project_id
    }

    fn to_record(&self) -> PlatformRecord {
        let mut attributes = vec![
            (
                otlp::PROJECT_ID,
                AnyValue::from(self.actor.project_id.clone()),
            ),
            (
                otlp::ACTOR_NAME,
                AnyValue::from(self.actor.actor_name.clone()),
            ),
            (otlp::ACTOR_ID, AnyValue::from(self.actor.actor_id.clone())),
            (
                otlp::REVOKED_BEFORE_MS,
                AnyValue::from(self.revoked_before_ms),
            ),
        ];
        if let Some(subject) = &self.subject {
            attributes.push((otlp::SUBJECT, AnyValue::from(subject.clone())));
        }
        PlatformRecord {
            name: REVOKED,
            at_ms: self.at_ms,
            attributes,
            body: None,
        }
    }
}
