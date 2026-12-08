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

#[test]
fn lines_over_the_limit_are_dropped_and_counted_once_a_second() {
    let start = Instant::now();
    let mut limit = LineLimit::starting(start);

    let printed = (0..LINES_PER_SECOND + 5)
        .filter(|_| limit.admits(10))
        .count();

    assert_eq!(printed, LINES_PER_SECOND as usize);
    assert_eq!(
        limit.dropped_before(start + Duration::from_millis(500)),
        None
    );
    assert_eq!(
        limit.dropped_before(start + Duration::from_secs(1)),
        Some(5)
    );
    assert!(limit.admits(10));
    assert_eq!(limit.dropped_before(start + Duration::from_secs(2)), None);
}

#[test]
fn long_lines_are_dropped_once_a_second_holds_its_bytes() {
    let start = Instant::now();
    let mut limit = LineLimit::starting(start);

    assert!(limit.admits(2 * BYTES_PER_SECOND));
    assert!(!limit.admits(10));
    assert_eq!(
        limit.dropped_before(start + Duration::from_secs(1)),
        Some(1)
    );
    assert!(limit.admits(BYTES_PER_SECOND));
    assert!(!limit.admits(1));
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_stops_in_the_middle_of_a_line_is_closed() {
    use tokio::io::AsyncWriteExt;
    let (mut guest, agent) = tokio::io::duplex(64);
    let mut reader = BufReader::new(agent);
    guest.write_all(b"whole\nhalf").await.unwrap();

    assert_eq!(next_log_line(&mut reader).await.as_deref(), Some("whole\n"));
    assert_eq!(next_log_line(&mut reader).await, None);
}
