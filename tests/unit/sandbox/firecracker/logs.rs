use super::*;

fn source() -> LogSource {
    LogSource {
        sandbox: "do-actor-1".into(),
        actor: ActorKey {
            project_id: "project".into(),
            actor_name: "Counter".into(),
            actor_id: "a".into(),
        },
    }
}

#[test]
fn a_host_event_names_its_sandbox_and_actor_whatever_it_claims() {
    let line = r#"{"event":"actor_host_invocation","project_id":"another"}"#;
    let tagged: Value = serde_json::from_str(&source().tag(line)).unwrap();
    assert_eq!(tagged["event"], "actor_host_invocation");
    assert_eq!(tagged["sandbox_id"], "do-actor-1");
    assert_eq!(tagged["actor_id"], "a");
    assert_eq!(tagged["project_id"], "project");
}

#[test]
fn other_output_is_wrapped_in_an_event() {
    let tagged: Value = serde_json::from_str(&source().tag("hello")).unwrap();
    assert_eq!(tagged["event"], "sandbox_output");
    assert_eq!(tagged["line"], "hello");
    assert_eq!(tagged["actor_name"], "Counter");
}
