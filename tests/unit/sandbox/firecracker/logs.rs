use super::*;
use serde_json::Value;

fn source() -> LogSource {
    let actor = ActorKey {
        project_id: "project".into(),
        actor_name: "Counter".into(),
        actor_id: "a".into(),
    };
    LogSource::new("do-actor-1", &actor)
}

#[test]
fn a_host_event_names_its_sandbox_and_actor() {
    let line = r#"{"event":"actor_host_invocation","project_id":"other","sandbox_id":"x"}"#;
    let tagged: Value = serde_json::from_str(&source().tag(line)).unwrap();
    assert_eq!(tagged["event"], "actor_host_invocation");
    assert_eq!(tagged["sandbox_id"], "do-actor-1");
    assert_eq!(tagged["actor_id"], "a");
    assert_eq!(tagged["project_id"], "project");
}

#[test]
fn other_output_is_wrapped_as_a_line() {
    let tagged: Value = serde_json::from_str(&source().tag("plain \"text\"")).unwrap();
    assert_eq!(tagged["event"], "sandbox_output");
    assert_eq!(tagged["line"], "plain \"text\"");
    assert_eq!(tagged["actor_name"], "Counter");
}
