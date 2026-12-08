use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result};

use crate::{
    control_plane::{DEFAULT_AUTHORITY_AUDIENCE, DEFAULT_JWT_ISSUER, agent_ticket},
    sandbox::ResourceLimits,
};

pub(super) struct AgentConfig {
    pub bind: String,
    pub tickets: TicketConfig,
    /// The Kubernetes node's name, which the control plane's tickets name.
    pub node: String,
    pub pod_ip: String,
    /// Local SSD: templates, jails and parked databases, which must share one filesystem for
    /// hard links and renames.
    pub directory: PathBuf,
    /// Memory VMs may hold in all, counted at each VM's full size.
    pub memory_mib: u64,
    /// VM slots, each with its own network namespace.
    pub slots: u32,
    pub restore_concurrency: usize,
    /// Firecracker processes kept started, jailed and waiting, each on a free slot, so a VM start
    /// only moves files in and loads a snapshot.
    pub warm_vmms: usize,
    /// Pins each slot's VMs to one NUMA node, alternating, so a VM's memory is local to its vCPU.
    pub numa_pin: bool,
    /// Backs guest memory with 2 MiB pages from the node's pool, loaded by the agent on restore.
    pub huge_pages: bool,
    /// With huge pages, loads all of a restored VM's memory behind it, not only what it asks for.
    pub preload_memory: bool,
    /// The vCPUs of a VM whose actor has no CPU limit.
    pub uncapped_vcpus: u32,
    pub ready_timeout: Duration,
    /// How long a draining agent's VMs get to go idle before their hosts are stopped.
    pub drain_deadline: Duration,
    pub parked_retention: Duration,
    /// Parked databases are evicted, oldest first, above this share of the disk.
    pub parked_disk_share: f64,
    pub default_resources: ResourceLimits,
    pub images: Images,
    pub guest: GuestSettings,
    pub telemetry: Option<TelemetryConfig>,
}

/// What the tickets of the agent's control plane name. Its keys come from the control plane URL.
pub(super) struct TicketConfig {
    pub issuer: String,
    pub audience: String,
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
    /// The service account token the agent shows the collector.
    pub token_file: PathBuf,
}

impl AgentConfig {
    pub fn from_env() -> Result<Self> {
        let var = |name: &str| std::env::var(name).with_context(|| format!("{name} is required"));
        let or = |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
        let work = |name: &str, file: &str| PathBuf::from(or(name, &format!("/work/{file}")));
        Ok(Self {
            bind: or("FC_AGENT_BIND", "0.0.0.0:7200"),
            tickets: TicketConfig {
                issuer: or("FC_AGENT_JWT_ISSUER", DEFAULT_JWT_ISSUER),
                audience: agent_ticket::audience(&or(
                    "FC_AGENT_AUTHORITY_JWT_AUDIENCE",
                    DEFAULT_AUTHORITY_AUDIENCE,
                )),
            },
            node: var("FC_AGENT_NODE")?,
            pod_ip: var("FC_AGENT_POD_IP")?,
            directory: or("FC_AGENT_DIR", "/var/lib/fc-agent").into(),
            memory_mib: or("FC_AGENT_MEMORY_MIB", "16384").parse()?,
            slots: or("FC_AGENT_SLOTS", "256").parse()?,
            restore_concurrency: or("FC_AGENT_RESTORE_CONCURRENCY", "128").parse()?,
            warm_vmms: or("FC_AGENT_WARM_VMMS", "128").parse()?,
            numa_pin: or("FC_AGENT_NUMA_PIN", "0") == "1",
            huge_pages: or("FC_AGENT_HUGE_PAGES", "0") == "1",
            preload_memory: or("FC_AGENT_PRELOAD_MEMORY", "1") == "1",
            uncapped_vcpus: match std::env::var("FC_AGENT_UNCAPPED_VCPUS") {
                Ok(vcpus) => vcpus.parse()?,
                Err(_) => node_vcpus()?,
            },
            ready_timeout: Duration::from_millis(or("FC_AGENT_READY_TIMEOUT_MS", "60000").parse()?),
            drain_deadline: Duration::from_secs(or("FC_AGENT_DRAIN_SECONDS", "900").parse()?),
            parked_retention: Duration::from_secs(
                or("FC_AGENT_PARKED_RETENTION_SECONDS", "259200").parse()?,
            ),
            parked_disk_share: or("FC_AGENT_PARKED_DISK_SHARE", "0.8").parse()?,
            default_resources: match std::env::var("FC_AGENT_DEFAULT_RESOURCES") {
                Ok(json) => serde_json::from_str(&json)
                    .context("FC_AGENT_DEFAULT_RESOURCES must be resource limits JSON")?,
                Err(_) => ResourceLimits::default(),
            },
            images: Images {
                firecracker: work("FC_AGENT_FIRECRACKER", "firecracker"),
                jailer: work("FC_AGENT_JAILER", "jailer"),
                kernel: work("FC_AGENT_KERNEL", "vmlinux"),
                rootfs: work("FC_AGENT_ROOTFS", "rootfs.ext4"),
                slot: work("FC_AGENT_SLOT", "slot.ext4"),
                netns_script: work("FC_AGENT_NETNS_SCRIPT", "netns.sh"),
            },
            guest: GuestSettings {
                dns: or("FC_AGENT_GUEST_DNS", "169.254.169.254"),
                control_plane_url: var("FC_AGENT_CONTROL_PLANE_URL")?,
                otlp_endpoint: std::env::var("FC_AGENT_OTLP_ENDPOINT").ok(),
                code_cache_url: std::env::var("FC_AGENT_CODE_CACHE_URL").ok(),
                boot_args_extra: std::env::var("FC_AGENT_GUEST_BOOT_ARGS").ok(),
            },
            telemetry: match std::env::var("FC_AGENT_PLATFORM_EVENTS_ENDPOINT") {
                Ok(events_endpoint) => Some(TelemetryConfig {
                    events_endpoint,
                    metrics_endpoint: var("FC_AGENT_PLATFORM_METRICS_ENDPOINT")?,
                    token_file: var("FC_AGENT_PLATFORM_TOKEN_FILE")?.into(),
                }),
                Err(_) => None,
            },
        })
    }

    pub fn templates(&self) -> PathBuf {
        self.directory.join("templates")
    }

    pub fn jails(&self) -> PathBuf {
        self.directory.join("jails")
    }

    pub fn parked(&self) -> PathBuf {
        self.directory.join("parked")
    }

    /// Copies of the kernel, root filesystem and empty slot on the local SSD, where jails can
    /// hard-link them.
    pub fn local_images(&self) -> PathBuf {
        self.directory.join("images")
    }

    pub fn stock(&self) -> PathBuf {
        self.directory.join("stock")
    }
}

/// Firecracker runs at most 32 vCPUs in a VM.
fn node_vcpus() -> Result<u32> {
    Ok((std::thread::available_parallelism()?.get() as u32).min(32))
}
