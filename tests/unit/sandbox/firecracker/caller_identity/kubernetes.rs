use k8s_openapi::api::authentication::v1::UserInfo;

use super::*;

fn status(authenticated: bool, username: &str, audience: &str) -> TokenReviewStatus {
    TokenReviewStatus {
        authenticated: Some(authenticated),
        user: Some(UserInfo {
            username: Some(username.into()),
            ..Default::default()
        }),
        audiences: Some(vec![audience.into()]),
        ..Default::default()
    }
}

#[test]
fn only_the_control_planes_account_with_sandboxds_audience_is_admitted() {
    let control_plane = "system:serviceaccount:actors:control-plane";
    assert!(admitted(
        &status(true, control_plane, AUDIENCE),
        control_plane
    ));
    assert!(!admitted(
        &status(false, control_plane, AUDIENCE),
        control_plane
    ));
    assert!(!admitted(
        &status(true, "system:serviceaccount:actors:other", AUDIENCE),
        control_plane
    ));
    assert!(!admitted(
        &status(true, control_plane, "other"),
        control_plane
    ));
}
