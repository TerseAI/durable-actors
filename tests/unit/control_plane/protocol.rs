use super::*;

#[test]
fn storage_access_refresh_roundtrips_through_the_control_plane_wire_format() -> Result<()> {
    let encoded = encode_command(ControlPlaneCommand::RefreshStorageAccess)?;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&encoded.command_json)?,
        serde_json::json!({"type":"refresh_storage_access"})
    );
    assert!(matches!(
        decode_command(encoded)?,
        ControlPlaneCommand::RefreshStorageAccess
    ));
    Ok(())
}

#[test]
fn gcs_storage_access_keeps_the_tokens_field_hosts_read() -> Result<()> {
    let token = |access_token: &str| crate::bucket::access::StorageToken {
        access_token: access_token.into(),
        expires_at_ms: 1,
    };
    let reply = ControlPlaneCommandReply::StorageAccess {
        access: crate::bucket::access::StorageAccess {
            tokens: Some(crate::bucket::access::StorageTokens {
                ownership: token("ownership"),
                state: token("state"),
            }),
            aws: None,
        },
        replacement_token: "host".into(),
    };
    assert_eq!(
        serde_json::to_value(&reply)?,
        serde_json::json!({"type": "storage_access", "replacement_token": "host", "tokens": {
            "ownership": {"accessToken": "ownership", "expiresAtMs": 1},
            "state": {"accessToken": "state", "expiresAtMs": 1},
        }})
    );
    Ok(())
}
