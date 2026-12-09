use k8s_openapi::api::core::v1::PodStatus;

use super::*;

fn pod(phase: &str, ip: Option<&str>) -> Pod {
    Pod {
        status: Some(PodStatus {
            phase: Some(phase.into()),
            pod_ip: ip.map(Into::into),
            ..PodStatus::default()
        }),
        ..Pod::default()
    }
}

#[test]
fn only_a_running_sandboxd_is_known() {
    let known = sandboxd(&pod("Running", Some("10.0.0.7"))).unwrap();
    assert_eq!(known.address, "10.0.0.7");
    assert!(!known.leaving);
    assert!(sandboxd(&pod("Pending", Some("10.0.0.7"))).is_none());
    assert!(sandboxd(&pod("Running", None)).is_none());
}

#[test]
fn a_sandboxd_being_deleted_stays_known_as_leaving() {
    let mut pod = pod("Running", Some("10.0.0.7"));
    pod.metadata.deletion_timestamp = serde_json::from_str("\"2026-12-07T00:00:00Z\"").ok();
    let leaving = Sandboxd {
        address: "10.0.0.7".into(),
        leaving: true,
    };
    assert_eq!(sandboxd(&pod), Some(leaving));
}
