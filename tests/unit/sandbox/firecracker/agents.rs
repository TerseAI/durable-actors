use k8s_openapi::api::core::v1::{PodSpec, PodStatus};

use super::*;

fn pod(phase: &str, ip: Option<&str>) -> Pod {
    Pod {
        metadata: kube::api::ObjectMeta {
            name: Some("agent-x".into()),
            uid: Some("uid-1".into()),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: Some("node-a".into()),
            ..PodSpec::default()
        }),
        status: Some(PodStatus {
            phase: Some(phase.into()),
            pod_ip: ip.map(Into::into),
            ..PodStatus::default()
        }),
        ..Pod::default()
    }
}

#[test]
fn only_a_running_agent_is_known() {
    let known = agent(&pod("Running", Some("10.0.0.7"))).unwrap();
    assert_eq!(known.address, "10.0.0.7");
    assert_eq!(known.node, "node-a");
    assert_eq!(
        (known.name.as_str(), known.uid.as_str()),
        ("agent-x", "uid-1")
    );
    assert!(!known.leaving);
    assert!(agent(&pod("Pending", Some("10.0.0.7"))).is_none());
    assert!(agent(&pod("Running", None)).is_none());
}

#[test]
fn an_agent_being_deleted_stays_known_as_leaving() {
    let mut pod = pod("Running", Some("10.0.0.7"));
    pod.metadata.deletion_timestamp = serde_json::from_str("\"2026-12-07T00:00:00Z\"").ok();
    let leaving = Agent {
        name: "agent-x".into(),
        uid: "uid-1".into(),
        address: "10.0.0.7".into(),
        node: "node-a".into(),
        leaving: true,
    };
    assert_eq!(agent(&pod), Some(leaving));
}
