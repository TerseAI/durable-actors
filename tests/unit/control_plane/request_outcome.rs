use super::*;

#[test]
fn an_actor_out_of_memory_is_the_callers_fault() {
    let failure = Failure {
        code: "out_of_memory".into(),
        message: None,
    };
    let fault = Fault::of_response(StatusCode::OK, Some(&failure));
    assert!(fault == Fault::Client);
    assert_eq!(fault.outcome(), "failed");
}
