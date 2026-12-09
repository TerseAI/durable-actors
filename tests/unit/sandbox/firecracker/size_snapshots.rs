use super::*;

const MIB: u64 = 1 << 20;

fn limit(per_second: u64, burst: u64) -> Limit {
    Limit { per_second, burst }
}

#[test]
fn a_vm_is_limited_on_its_disk_and_each_way_on_its_network_unless_a_rate_is_zero() {
    let io = IoLimits {
        slot_bytes: limit(128 * MIB, 4096 * MIB),
        slot_ops: limit(32000, 1_000_000),
        rx_bytes: limit(0, 4096 * MIB),
        tx_bytes: limit(64 * MIB, 256 * MIB),
    };
    assert_eq!(
        slot_drive(&io)["rate_limiter"],
        json!({
            "bandwidth": {"size": 128 * MIB, "one_time_burst": 4096 * MIB, "refill_time": 1000},
            "ops": {"size": 32000, "one_time_burst": 1_000_000, "refill_time": 1000},
        })
    );
    let interface = network_interface(&io);
    assert_eq!(interface["rx_rate_limiter"], json!({}));
    assert_eq!(
        interface["tx_rate_limiter"],
        json!({"bandwidth": {"size": 64 * MIB, "one_time_burst": 256 * MIB, "refill_time": 1000}})
    );
}
