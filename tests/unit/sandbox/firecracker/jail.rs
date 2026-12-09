use super::*;

#[test]
fn only_a_reply_with_code_may_be_large() {
    assert_eq!(reply_cap(Some("read")), MAX_CODE_REPLY);
    assert_eq!(reply_cap(Some("usage")), MAX_GUEST_REPLY);
}
