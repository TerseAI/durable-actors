use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result};

use crate::sandbox::ResourceLimits;

pub(super) struct SandboxdConfig {
    pub bind: String,
    pub token: String,
    pub node: String,
    pub pod_ip: String,
    /// Local SSD: size snapshots, jails and parked databases, which must share one filesystem for
    /// hard links and renames.
    pub directory: PathBuf,
    /// Memory VMs may hold in all, counted at each VM's full size.
    pub memory_mib: u64,
    /// VM cells, each with its own network namespace, jail user and ports.
    pub cells: u32,
    pub restore_concurrency: usize,
    /// Firecracker processes kept started, jailed and waiting, each in a free cell, so a VM start
    /// only moves files in and loads a snapshot.
    pub standby_vmms: usize,
    /// Pins each cell's VMs to one NUMA node, alternating, so a VM's memory is local to its vCPU.
    pub numa_pin: bool,
    /// Backs guest memory with 2 MiB pages from the node's pool, loaded by the sandboxd on restore.
    pub huge_pages: bool,
    /// With huge pages, loads all of a restored VM's memory behind it, not only what it asks for.
    pub preload_memory: bool,
    /// The vCPUs of a VM whose actor has no CPU limit.
    pub uncapped_vcpus: u32,
    pub ready_timeout: Duration,
    pub parked_retention: Duration,
    /// Parked databases are evicted, oldest first, above this share of the disk.
    pub parked_disk_share: f64,
    pub default_resources: ResourceLimits,
    pub images: Images,
    pub guest: GuestSettings,
    pub telemetry: Option<TelemetryConfig>,
}

/// The files every VM on the node starts from.
pub(super) struct Images {
    pub firecracker: PathBuf,
    pub jailer: PathBuf,
    pub kernel: PathBuf,
    pub rootfs: PathBuf,
    /// An empty, journaled ext4 image for an actor's database.
    pub slot: PathBuf,
    pub netns_script: PathBuf,
}

/// What a VM's init learns from its kernel command line.
pub(super) struct GuestSettings {
    /// The resolver VMs use: Compute Engine's, the one metadata-server port they may reach.
    pub dns: String,
    pub control_plane_url: String,
    pub otlp_endpoint: Option<String>,
    /// The node's code cache, shared by its VMs; each VM's own cache holds only its database.
    pub code_cache_url: Option<String>,
    /// Appended to every VM's kernel command line, e.g. `8250.nr_uarts=0` to drop the serial port.
    pub boot_args_extra: Option<String>,
}

pub(super) struct TelemetryConfig {
    /// The collector's internal OTLP endpoints: gRPC for platform events, HTTP for usage.
    pub events_endpoint: String,
    pub metrics_endpoint: String,
    /// The service account token the sandboxd shows the collector.
    pub token_file: PathBuf,
}

impl SandboxdConfig {
    pub fn from_env() -> Result<Self> {
        let var = |name: &str| std::env::var(name).with_context(|| format!("{name} is required"));
        let or = |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
        let work = |name: &str, file: &str| PathBuf::from(or(name, &format!("/work/{file}")));
        Ok(Self {
            bind: or("SANDBOXD_BIND", "0.0.0.0:7200"),
            token: var("SANDBOXD_TOKEN")?,
            node: var("SANDBOXD_NODE")?,
            pod_ip: var("SANDBOXD_POD_IP")?,
            directory: or("SANDBOXD_DIR", "/var/lib/sandboxd").into(),
            memory_mib: or("SANDBOXD_MEMORY_MIB", "16384").parse()?,
            cells: or("SANDBOXD_CELLS", "256").parse()?,
            restore_concurrency: or("SANDBOXD_RESTORE_CONCURRENCY", "128").parse()?,
            standby_vmms: or("SANDBOXD_STANDBY_VMMS", "128").parse()?,
            numa_pin: or("SANDBOXD_NUMA_PIN", "0") == "1",
            huge_pages: or("SANDBOXD_HUGE_PAGES", "0") == "1",
            preload_memory: or("SANDBOXD_PRELOAD_MEMORY", "1") == "1",
            uncapped_vcpus: match std::env::var("SANDBOXD_UNCAPPED_VCPUS") {
                Ok(vcpus) => vcpus.parse()?,
                Err(_) => node_vcpus()?,
            },
            ready_timeout: Duration::from_millis(or("SANDBOXD_READY_TIMEOUT_MS", "60000").parse()?),
            parked_retention: Duration::from_secs(
                or("SANDBOXD_PARKED_RETENTION_SECONDS", "259200").parse()?,
            ),
            parked_disk_share: or("SANDBOXD_PARKED_DISK_SHARE", "0.8").parse()?,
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

    /// Copies of the kernel, root filesystem and empty database disk on the local SSD, where jails can
    /// hard-link them.
    pub fn local_images(&self) -> PathBuf {
        self.directory.join("images")
    }

    pub fn blank_disks(&self) -> PathBuf {
        self.directory.join("blank-disks")
    }
}

/// Firecracker runs at most 32 vCPUs in a VM.
fn node_vcpus() -> Result<u32> {
    Ok((std::thread::available_parallelism()?.get() as u32).min(32))
}
