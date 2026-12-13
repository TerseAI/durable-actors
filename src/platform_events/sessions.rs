use opentelemetry::logs::AnyValue;

use super::{PlatformEvent, PlatformRecord};
use crate::{actor::ActorKey, request_traces::otlp};

pub(crate) const REVOKED: &str = "durable_actors.sessions.revoked";

/// A backend revoked the subject's sessions on the actor, or every subject's.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SessionRevocation {
    pub actor: ActorKey,
    pub subject: Option<String>,
    pub at_ms: u64,
}

impl PlatformEvent for SessionRevocation {
    fn project_id(&self) -> &str {
        &self.actor.project_id
    }

    fn to_record(&self) -> PlatformRecord {
        let actor = &self.actor;
        let mut attributes = vec![
            (otlp::PROJECT_ID, AnyValue::from(actor.project_id.clone())),
            (otlp::ACTOR_NAME, AnyValue::from(actor.actor_name.clone())),
            (otlp::ACTOR_ID, AnyValue::from(actor.actor_id.clone())),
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
