use super::*;
use serde_json::json;

#[test]
fn project_sessions_allow_all_actors_and_only_published_methods() -> Result<()> {
    let session: ActorSession = serde_json::from_value(
        json!({"iss":"runtime", "aud":"sessions", "sub":"credential", "jti":"session",
        "projectId":"project", "scope":"actor:session", "iat":1000,"nbf":1000,"exp":1060}),
    )?;
    session.validate(1000)?;
    let actor = ActorKey {
        project_id: "project".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    };
    for (actor_name, actor_id) in [("Counter", "one"), ("Counter", "two"), ("Room", "one")] {
        let grant = session.clone().invocation(
            &ActorKey {
                actor_name: actor_name.into(),
                actor_id: actor_id.into(),
                ..actor.clone()
            },
            vec!["read".into(), "write".into()],
        )?;
        assert_eq!(grant.methods, vec!["read", "write"]);
        assert_eq!(grant.subject, session.subject);
        assert_eq!(grant.grant_id, session.jti);
        assert_eq!(grant.expires_at, session.expires_at);
    }
    assert!(session.clone().invocation(&actor, vec![]).is_err());
    assert!(
        session
            .clone()
            .invocation(
                &ActorKey {
                    project_id: "other".into(),
                    ..actor
                },
                vec!["read".into()]
            )
            .is_err()
    );
    assert!(session.validate(1060).is_err());
    Ok(())
}

#[test]
fn scoped_sessions_cover_one_actor() -> Result<()> {
    let session: ActorSession = serde_json::from_value(json!({"iss":"runtime", "aud":"sessions",
        "sub":"user-7", "jti":"session", "projectId":"project", "scope":"actor:session",
        "iat":1000,"nbf":1000,"exp":1060, "actorName":"Canvas", "actorId":"c1",
        "metadata":{"role":"editor"}}))?;
    session.validate(1000)?;
    let canvas = |id: &str| ActorKey {
        project_id: "project".into(),
        actor_name: "Canvas".into(),
        actor_id: id.into(),
    };
    let grant = session
        .clone()
        .invocation(&canvas("c1"), vec!["read".into(), "delete".into()])?;
    assert_eq!(grant.methods, vec!["read", "delete"]);
    let caller = grant
        .caller()
        .context("scoped sessions name their caller")?;
    assert_eq!(caller.subject, "user-7");
    assert_eq!(caller.metadata, json!({"role":"editor"}));
    assert!(
        session
            .invocation(&canvas("c2"), vec!["read".into()])
            .is_err()
    );
    Ok(())
}

#[test]
fn session_scopes_are_validated() {
    let session = |scope: Value| -> ActorSession {
        let mut claims = json!({"iss":"runtime", "aud":"sessions", "sub":"user", "jti":"session",
            "projectId":"project", "scope":"actor:session", "iat":1000,"nbf":1000,"exp":1060});
        claims
            .as_object_mut()
            .unwrap()
            .extend(scope.as_object().unwrap().clone());
        serde_json::from_value(claims).unwrap()
    };
    assert!(session(json!({"actorId":"c1"})).validate(1000).is_err());
    assert!(
        session(json!({"actorName":"Canvas"}))
            .validate(1000)
            .is_ok()
    );
}

#[test]
fn invoke_key_grants_have_no_caller() {
    let grant = InvocationGrant {
        subject: INVOKE_KEY_SUBJECT.into(),
        grant_id: "key".into(),
        expires_at: 1060,
        methods: vec!["read".into()],
        metadata: None,
    };
    assert!(grant.caller().is_none());
}
