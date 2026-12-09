use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result};

use crate::sandbox::ResourceLimits;

pub(super) struct SandboxdConfig {
    pub bind: String,
    pub control_plane_account: String,
    pub node: String,
    pub pod_ip: String,
    /// Local SSD: size snapshots, jails and parked databases, which must share one filesystem for
    /// hard links and renames.
    pub directory: PathBuf,
    pub memory_mib: u64,
    pub cells: u32,
    pub restore_concurrency: usize,
    pub standby_vmms: usize,
    pub huge_pages: bool,
    pub uncapped_vcpus: u32,
    pub ready_timeout: Duration,
    pub drain_deadline: Duration,
    pub parked_retention: Duration,
    pub parked_disk_share: f64,
    pub default_resources: ResourceLimits,
    pub io: IoLimits,
    pub images: Images,
    pub guest: GuestSettings,
    pub telemetry: Option<TelemetryConfig>,
}

pub(super) struct IoLimits {
    pub slot_bytes: Limit,
    pub slot_ops: Limit,
    pub rx_bytes: Limit,
    pub tx_bytes: Limit,
}

/// A rate of 0 is no limit.
#[derive(Clone, Copy)]
pub(super) struct Limit {
    pub per_second: u64,
    pub burst: u64,
}

pub(super) struct Images {
    pub firecracker: PathBuf,
    pub jailer: PathBuf,
    pub kernel: PathBuf,
    pub rootfs: PathBuf,
    pub slot: PathBuf,
    pub netns_script: PathBuf,
}

pub(super) struct GuestSettings {
    /// The resolver VMs use: Compute Engine's, the one metadata-server port they may reach.
    pub dns: String,
    pub control_plane_url: String,
    pub otlp_endpoint: Option<String>,
    pub code_cache_url: Option<String>,
    pub boot_args_extra: Option<String>,
}

pub(super) struct TelemetryConfig {
    pub events_endpoint: String,
    pub metrics_endpoint: String,
    pub token_file: PathBuf,
}

impl SandboxdConfig {
    pub fn from_env() -> Result<Self> {
        let var = |name: &str| std::env::var(name).with_context(|| format!("{name} is required"));
        let or = |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
        let work = |name: &str, file: &str| PathBuf::from(or(name, &format!("/work/{file}")));
        let limit = |rate: (&str, &str), burst: (&str, &str), unit: u64| -> Result<Limit> {
            Ok(Limit {
                per_second: or(rate.0, rate.1).parse::<u32>()? as u64 * unit,
                burst: or(burst.0, burst.1).parse::<u32>()? as u64 * unit,
            })
        };
        Ok(Self {
            bind: or("SANDBOXD_BIND", "0.0.0.0:7200"),
            control_plane_account: var("SANDBOXD_CONTROL_PLANE_SERVICE_ACCOUNT")?,
            node: var("SANDBOXD_NODE")?,
            pod_ip: var("SANDBOXD_POD_IP")?,
            directory: or("SANDBOXD_DIR", "/var/lib/sandboxd").into(),
            memory_mib: or("SANDBOXD_MEMORY_MIB", "16384").parse()?,
            cells: or("SANDBOXD_CELLS", "256").parse()?,
            restore_concurrency: or("SANDBOXD_RESTORE_CONCURRENCY", "128").parse()?,
            standby_vmms: or("SANDBOXD_STANDBY_VMMS", "16").parse()?,
            huge_pages: or("SANDBOXD_HUGE_PAGES", "0") == "1",
            uncapped_vcpus: match std::env::var("SANDBOXD_UNCAPPED_VCPUS") {
                Ok(vcpus) => vcpus.parse()?,
                Err(_) => node_vcpus()?,
            },
            ready_timeout: Duration::from_millis(or("SANDBOXD_READY_TIMEOUT_MS", "60000").parse()?),
            drain_deadline: Duration::from_secs(or("SANDBOXD_DRAIN_SECONDS", "900").parse()?),
            parked_retention: Duration::from_secs(
                or("SANDBOXD_PARKED_RETENTION_SECONDS", "259200").parse()?,
            ),
            parked_disk_share: or("SANDBOXD_PARKED_DISK_SHARE", "0.8").parse()?,
            default_resources: match std::env::var("SANDBOXD_DEFAULT_RESOURCES") {
                Ok(json) => serde_json::from_str(&json)
                    .context("SANDBOXD_DEFAULT_RESOURCES must be resource limits JSON")?,
                Err(_) => ResourceLimits::default(),
            },
            // The bursts let a waking actor restore a database of up to 4 GiB unthrottled.
            io: IoLimits {
                slot_bytes: limit(
                    ("SANDBOXD_SLOT_DISK_MIB_PER_S", "128"),
                    ("SANDBOXD_SLOT_DISK_BURST_MIB", "4096"),
                    MIB,
                )?,
                slot_ops: limit(
                    ("SANDBOXD_SLOT_DISK_OPS_PER_S", "32000"),
                    ("SANDBOXD_SLOT_DISK_BURST_OPS", "1000000"),
                    1,
                )?,
                rx_bytes: limit(
                    ("SANDBOXD_NET_RX_MIB_PER_S", "128"),
                    ("SANDBOXD_NET_RX_BURST_MIB", "4096"),
                    MIB,
                )?,
                tx_bytes: limit(
                    ("SANDBOXD_NET_TX_MIB_PER_S", "64"),
                    ("SANDBOXD_NET_TX_BURST_MIB", "256"),
                    MIB,
                )?,
            },
            images: Images {
                firecracker: work("SANDBOXD_FIRECRACKER", "firecracker"),
                jailer: work("SANDBOXD_JAILER", "jailer"),
                kernel: work("SANDBOXD_KERNEL", "vmlinux"),
                rootfs: work("SANDBOXD_ROOTFS", "rootfs.ext4"),
                slot: work("SANDBOXD_SLOT", "slot.ext4"),
                netns_script: work("SANDBOXD_NETNS_SCRIPT", "netns.sh"),
            },
            guest: GuestSettings {
                dns: or("SANDBOXD_GUEST_DNS", "169.254.169.254"),
                control_plane_url: var("SANDBOXD_CONTROL_PLANE_URL")?,
                otlp_endpoint: std::env::var("SANDBOXD_OTLP_ENDPOINT").ok(),
                code_cache_url: std::env::var("SANDBOXD_CODE_CACHE_URL").ok(),
                boot_args_extra: std::env::var("SANDBOXD_GUEST_BOOT_ARGS").ok(),
            },
            telemetry: match std::env::var("SANDBOXD_PLATFORM_EVENTS_ENDPOINT") {
                Ok(events_endpoint) => Some(TelemetryConfig {
                    events_endpoint,
                    metrics_endpoint: var("SANDBOXD_PLATFORM_METRICS_ENDPOINT")?,
                    token_file: var("SANDBOXD_PLATFORM_TOKEN_FILE")?.into(),
                }),
                Err(_) => None,
            },
        })
    }

    pub fn size_snapshots(&self) -> PathBuf {
        self.directory.join("size_snapshots")
    }

    pub fn jails(&self) -> PathBuf {
        self.directory.join("jails")
    }

    pub fn parked(&self) -> PathBuf {
        self.directory.join("parked")
    }

    pub fn local_images(&self) -> PathBuf {
        self.directory.join("images")
    }

    pub fn blank_disks(&self) -> PathBuf {
        self.directory.join("blank-disks")
    }
}

const MIB: u64 = 1 << 20;

/// Firecracker runs at most 32 vCPUs in a VM.
fn node_vcpus() -> Result<u32> {
    Ok((std::thread::available_parallelism()?.get() as u32).min(32))
}
