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
fn only_a_running_sandboxd_has_an_address() {
    assert_eq!(
        address(&pod("Running", Some("10.0.0.7"))).unwrap(),
        "10.0.0.7"
    );
    assert!(address(&pod("Pending", Some("10.0.0.7"))).is_none());
    assert!(address(&pod("Running", None)).is_none());
}
