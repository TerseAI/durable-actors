use super::*;

#[test]
fn only_a_reply_with_code_may_be_large() {
    assert_eq!(reply_cap(Some("read")), MAX_CODE_REPLY);
    assert_eq!(reply_cap(Some("usage")), MAX_GUEST_REPLY);
}

#[test]
fn an_actors_vm_gets_a_cpu_share_by_its_request_and_an_idle_one_the_least() {
    let request = |cpu_millis| crate::sandbox::ResourceLimits {
        cpu_millis,
        ..Default::default()
    };
    assert_eq!(Limits::actor(&request(1000), 256).cpu_weight, 1000);
    assert_eq!(Limits::actor(&request(64_000), 256).cpu_weight, 10_000);
    assert_eq!(Limits::idle(256).cpu_weight, 1);
}
