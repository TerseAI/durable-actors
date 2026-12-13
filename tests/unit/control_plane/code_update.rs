use super::*;

fn parse(value: serde_json::Value) -> Result<CodeUpdate> {
    Ok(serde_json::from_value(value)?)
}

#[test]
fn deploys_defer_code_updates_for_five_minutes_by_default() -> Result<()> {
    assert_eq!(
        CodeUpdate::default().max_delay(),
        Some(Duration::from_secs(300))
    );
    assert_eq!(
        parse(serde_json::json!({"mode": "deferred"}))?,
        CodeUpdate::default()
    );
    Ok(())
}

#[test]
fn immediate_and_zero_delay_replace_hosts_now() -> Result<()> {
    assert_eq!(
        parse(serde_json::json!({"mode": "immediate"}))?.max_delay(),
        None
    );
    let zero = parse(serde_json::json!({"mode": "deferred", "maxDelaySeconds": 0}))?;
    assert_eq!(zero.max_delay(), None);
    Ok(())
}

#[test]
fn delays_are_bounded_and_immediate_takes_no_delay() -> Result<()> {
    let day = parse(serde_json::json!({"mode": "deferred", "maxDelaySeconds": 86_400}))?;
    day.validate()?;
    let longer = parse(serde_json::json!({"mode": "deferred", "maxDelaySeconds": 86_401}))?;
    assert!(longer.validate().is_err());
    assert!(parse(serde_json::json!({"mode": "immediate", "maxDelaySeconds": 60})).is_err());
    Ok(())
}
