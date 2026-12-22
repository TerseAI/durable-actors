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
    pub cpu_millis: u64,
    pub cells: u32,
    pub restore_concurrency: usize,
    pub standby_vmms: usize,
    /// VMs of the default size restored ahead of their requests; 0 restores each on request.
    pub prerestored_vms: usize,
    pub huge_pages: bool,
    pub uncapped_vcpus: u32,
    pub ready_timeout: Duration,
    pub drain_deadline: Duration,
    pub parked_retention: Duration,
    pub parked_disk_share: f64,
    /// Sparse VM disks grow as guests write.
    pub min_free_disk_share: f64,
    pub base_bucket: Option<String>,
    pub snapshot_bucket: Option<String>,
    pub default_resources: ResourceLimits,
    pub images: Images,
    pub guest: GuestSettings,
    pub telemetry: Option<TelemetryConfig>,
}

pub(super) struct Images {
    pub firecracker: PathBuf,
    pub jailer: PathBuf,
    pub kernel: PathBuf,
    pub rootfs: PathBuf,
    /// A digest of the three images above, written when the sandboxd image is built.
    pub digest: PathBuf,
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
        Ok(Self {
            bind: or("SANDBOXD_BIND", "0.0.0.0:7200"),
            control_plane_account: var("SANDBOXD_CONTROL_PLANE_SERVICE_ACCOUNT")?,
            node: var("SANDBOXD_NODE")?,
            pod_ip: var("SANDBOXD_POD_IP")?,
            directory: or("SANDBOXD_DIR", "/var/lib/sandboxd").into(),
            memory_mib: or("SANDBOXD_MEMORY_MIB", "16384").parse()?,
            cpu_millis: match std::env::var("SANDBOXD_CPU_MILLIS") {
                Ok(millis) => millis.parse()?,
                Err(_) => u64::from(online_cpus()?) * 1000,
            },
            cells: or("SANDBOXD_CELLS", "256").parse()?,
            restore_concurrency: or("SANDBOXD_RESTORE_CONCURRENCY", "128").parse()?,
            standby_vmms: match std::env::var("SANDBOXD_STANDBY_VMMS") {
                Ok(count) => count.parse()?,
                Err(_) => standby_vmms_for(online_cpus()?, or("SANDBOXD_CELLS", "256").parse()?),
            },
            prerestored_vms: or("SANDBOXD_PRERESTORED_VMS", "0").parse()?,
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
            min_free_disk_share: or("SANDBOXD_MIN_FREE_DISK_SHARE", "0.1").parse()?,
            base_bucket: std::env::var("SANDBOXD_BASE_BUCKET").ok(),
            snapshot_bucket: std::env::var("SANDBOXD_SNAPSHOT_BUCKET").ok(),
            default_resources: match std::env::var("SANDBOXD_DEFAULT_RESOURCES") {
                Ok(json) => serde_json::from_str(&json)
                    .context("SANDBOXD_DEFAULT_RESOURCES must be resource limits JSON")?,
                Err(_) => ResourceLimits::default(),
            },
            images: Images {
                firecracker: work("SANDBOXD_FIRECRACKER", "firecracker"),
                jailer: work("SANDBOXD_JAILER", "jailer"),
                kernel: work("SANDBOXD_KERNEL", "vmlinux"),
                rootfs: work("SANDBOXD_ROOTFS", "rootfs.ext4"),
                digest: work("SANDBOXD_IMAGES_DIGEST", "images.sha256"),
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

    pub fn base_staging(&self) -> PathBuf {
        self.directory.join("bases")
    }

    pub fn blank_disks(&self) -> PathBuf {
        self.directory.join("blank-disks")
    }

    pub fn code_disks(&self) -> PathBuf {
        self.directory.join("code-disks")
    }
}

/// A burst beyond the standby VMMs spawns Firecracker as it restores; four per vCPU covered every
/// burst measured, and an idle one holds only a few MiB.
pub(super) fn standby_vmms_for(vcpus: u32, cells: u32) -> usize {
    (vcpus as usize * 4).max(16).min(cells as usize)
}

/// Firecracker runs at most 32 vCPUs in a VM.
fn node_vcpus() -> Result<u32> {
    Ok(online_cpus()?.min(32))
}

fn online_cpus() -> Result<u32> {
    Ok(std::thread::available_parallelism()?.get() as u32)
}
