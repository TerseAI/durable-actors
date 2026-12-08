use super::*;

const MIB: u64 = 1 << 20;

fn limits(settings: &[(&str, &str)]) -> Result<IoLimits> {
    IoLimits::from_settings(|name, default| {
        let set = settings.iter().find(|(setting, _)| *setting == name);
        set.map_or(default, |(_, value)| value).to_string()
    })
}

#[test]
fn the_actors_disk_is_limited_in_bytes_and_requests() -> Result<()> {
    let drive = slot_drive(&limits(&[])?);
    assert_eq!(
        drive["rate_limiter"],
        json!({
            "bandwidth": {"size": 128 * MIB, "one_time_burst": 4096 * MIB, "refill_time": 1000},
            "ops": {"size": 32000, "one_time_burst": 1000000, "refill_time": 1000},
        })
    );
    assert_eq!(drive["path_on_host"], "slot.img");
    Ok(())
}

#[test]
fn the_network_is_limited_in_bytes_each_way() -> Result<()> {
    let interface = network_interface(&limits(&[])?);
    assert_eq!(
        interface["rx_rate_limiter"],
        json!({"bandwidth": {"size": 128 * MIB, "one_time_burst": 4096 * MIB, "refill_time": 1000}})
    );
    assert_eq!(
        interface["tx_rate_limiter"],
        json!({"bandwidth": {"size": 64 * MIB, "one_time_burst": 256 * MIB, "refill_time": 1000}})
    );
    assert_eq!(interface["host_dev_name"], "tap0");
    Ok(())
}

#[test]
fn settings_replace_the_defaults() -> Result<()> {
    let limits = limits(&[
        ("FC_AGENT_SLOT_DISK_MIB_PER_S", "32"),
        ("FC_AGENT_SLOT_DISK_BURST_OPS", "500"),
        ("FC_AGENT_NET_TX_BURST_MIB", "0"),
    ])?;
    let bytes = |per_second, burst| Limit {
        per_second: per_second * MIB,
        burst: burst * MIB,
    };
    assert_eq!(limits.slot_bytes, bytes(32, 4096));
    assert_eq!(
        limits.slot_ops,
        Limit {
            per_second: 32000,
            burst: 500
        }
    );
    assert_eq!(limits.rx_bytes, bytes(128, 4096));
    assert_eq!(limits.tx_bytes, bytes(64, 0));
    Ok(())
}

#[test]
fn a_rate_of_zero_lifts_only_its_limit() -> Result<()> {
    let limits = limits(&[
        ("FC_AGENT_SLOT_DISK_MIB_PER_S", "0"),
        ("FC_AGENT_NET_RX_MIB_PER_S", "0"),
    ])?;
    assert_eq!(
        slot_drive(&limits)["rate_limiter"],
        json!({"ops": {"size": 32000, "one_time_burst": 1000000, "refill_time": 1000}})
    );
    let interface = network_interface(&limits);
    assert_eq!(interface["rx_rate_limiter"], json!({}));
    assert!(interface["tx_rate_limiter"]["bandwidth"].is_object());
    Ok(())
}

#[test]
fn a_setting_that_is_not_a_whole_number_is_refused() {
    let error = limits(&[("FC_AGENT_NET_RX_MIB_PER_S", "fast")])
        .err()
        .unwrap();
    assert!(error.to_string().contains("FC_AGENT_NET_RX_MIB_PER_S"));
}
