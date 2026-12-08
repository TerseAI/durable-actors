use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result};

use crate::{
    control_plane::{DEFAULT_AUTHORITY_AUDIENCE, DEFAULT_JWT_ISSUER, agent_ticket},
    sandbox::ResourceLimits,
};

pub(super) struct AgentConfig {
    pub bind: String,
    pub tickets: TicketConfig,
    /// The pod's service-account token for [`TOKEN_AUDIENCE`], which says whose certificate the
    /// agent serves with.
    ///
    /// [`TOKEN_AUDIENCE`]: crate::sandbox::firecracker::identity::TOKEN_AUDIENCE
    pub identity_token_file: PathBuf,
    /// The Kubernetes node's name, which the control plane's tickets name.
    pub node: String,
    pub pod_ip: String,
    /// Local SSD: templates, jails and parked databases, which must share one filesystem for
    /// hard links and renames.
    pub directory: PathBuf,
    /// The node's pool of guest memory.
    pub memory_mib: u64,
    /// How many times the pool VMs may hold in all, counted at each VM's full size: VMs hold
    /// less than their size, so more than 1 fits more of them.
    pub memory_overcommit: f64,
    /// Guest memory kept free in the pool: while VMs really hold more than the rest, the agent
    /// takes none. 0 keeps none.
    pub memory_reserve_mib: u64,
    /// VM slots, each with its own network namespace.
    pub slots: u32,
    pub restore_concurrency: usize,
    /// Firecracker processes kept started, jailed and waiting, each on a free slot, so a VM start
    /// only moves files in and loads a snapshot.
    pub warm_vmms: usize,
    /// Pins each slot's VMs to one NUMA node, alternating, so a VM's memory is local to its vCPU.
    pub numa_pin: bool,
    pub guest_pages: GuestPages,
    /// Where the agent fills guest memory, loads all of a restored VM's memory behind it, not
    /// only what it asks for.
    pub preload_memory: bool,
    /// The vCPUs of a VM whose actor has no CPU limit.
    pub uncapped_vcpus: u32,
    pub ready_timeout: Duration,
    /// How long a draining agent's VMs get to go idle before their hosts are stopped.
    pub drain_deadline: Duration,
    pub parked_retention: Duration,
    /// Parked databases are evicted, oldest first, above this share of the disk.
    pub parked_disk_share: f64,
    /// The size of every VM's scratch disk; 0 gives VMs none.
    pub scratch_mib: u64,
    pub default_resources: ResourceLimits,
    pub code: CodeQuota,
    pub io: IoLimits,
    pub images: Images,
    pub guest: GuestSettings,
    pub telemetry: Option<TelemetryConfig>,
}

/// What backs a VM's guest memory and who fills it when the VM is restored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum GuestPages {
    /// 2 MiB pages from the node's pool, which the agent fills from the snapshot.
    Huge,
    /// 4 KiB pages of the node's ordinary memory, which the agent fills from the snapshot: a VM
    /// holds only the pages it was given.
    Small,
    /// 4 KiB pages Firecracker maps from the snapshot's file, which VMs share until they write.
    Shared,
}

impl GuestPages {
    /// `FC_AGENT_GUEST_PAGES`, or the older `FC_AGENT_HUGE_PAGES` where it is not set.
    pub fn from_settings(pages: Option<&str>, huge_pages: Option<&str>) -> Result<Self> {
        match (pages, huge_pages) {
            (Some("huge"), _) | (None, Some("1")) => Ok(Self::Huge),
            (Some("small"), _) => Ok(Self::Small),
            (Some("shared"), _) | (None, _) => Ok(Self::Shared),
            (Some(other), _) => {
                anyhow::bail!("FC_AGENT_GUEST_PAGES must be huge, small or shared, not {other}")
            }
        }
    }

    /// Whether the agent fills guest memory itself, through a userfaultfd.
    pub fn filled_by_agent(self) -> bool {
        self != Self::Shared
    }

    /// Firecracker's `huge_pages` machine setting.
    pub fn machine_setting(self) -> &'static str {
        match self {
            Self::Huge => "2M",
            Self::Small | Self::Shared => "None",
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Huge => "huge",
            Self::Small => "small",
            Self::Shared => "shared",
        }
    }

    /// Small pages are for VMs that hold little, which loading all of a snapshot would undo.
    fn preloads(self) -> &'static str {
        match self {
            Self::Huge => "1",
            Self::Small | Self::Shared => "0",
        }
    }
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
        let set = |name: &str| std::env::var(name).ok();
        let guest_pages = GuestPages::from_settings(
            set("FC_AGENT_GUEST_PAGES").as_deref(),
            set("FC_AGENT_HUGE_PAGES").as_deref(),
        )?;
        let memory_mib = or("FC_AGENT_MEMORY_MIB", "16384").parse()?;
        Ok(Self {
            bind: or("FC_AGENT_BIND", "0.0.0.0:7200"),
            tickets: TicketConfig {
                issuer: or("FC_AGENT_JWT_ISSUER", DEFAULT_JWT_ISSUER),
                audience: agent_ticket::audience(&or(
                    "FC_AGENT_AUTHORITY_JWT_AUDIENCE",
                    DEFAULT_AUTHORITY_AUDIENCE,
                )),
            },
            identity_token_file: var("FC_AGENT_IDENTITY_TOKEN_FILE")?.into(),
            node: var("FC_AGENT_NODE")?,
            pod_ip: var("FC_AGENT_POD_IP")?,
            directory: or("FC_AGENT_DIR", "/var/lib/fc-agent").into(),
            memory_mib,
            memory_overcommit: overcommit(&or("FC_AGENT_MEMORY_OVERCOMMIT", "1"))?,
            memory_reserve_mib: reserve(&or("FC_AGENT_MEMORY_RESERVE_MIB", "0"), memory_mib)?,
            slots: slots(&or("FC_AGENT_SLOTS", "256"))?,
            restore_concurrency: or("FC_AGENT_RESTORE_CONCURRENCY", "128").parse()?,
            warm_vmms: or("FC_AGENT_WARM_VMMS", "128").parse()?,
            numa_pin: or("FC_AGENT_NUMA_PIN", "0") == "1",
            guest_pages,
            preload_memory: or("FC_AGENT_PRELOAD_MEMORY", guest_pages.preloads()) == "1",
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
            scratch_mib: whole("FC_AGENT_SCRATCH_MIB", &or("FC_AGENT_SCRATCH_MIB", "10240"))?,
            default_resources: match std::env::var("FC_AGENT_DEFAULT_RESOURCES") {
                Ok(json) => serde_json::from_str(&json)
                    .context("FC_AGENT_DEFAULT_RESOURCES must be resource limits JSON")?,
                Err(_) => ResourceLimits::default(),
            },
            code: CodeQuota::from_settings(or)?,
            io: IoLimits::from_settings(or)?,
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

    /// Memory VMs may hold in all, counted at each VM's full size.
    pub fn reserved_mib(&self) -> u64 {
        (self.memory_mib as f64 * self.memory_overcommit) as u64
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

    /// Copies of the kernel, root filesystem, empty slot and empty scratch disk on the local SSD,
    /// where jails can hard-link or copy them.
    pub fn local_images(&self) -> PathBuf {
        self.directory.join("images")
    }

    pub fn stock(&self) -> PathBuf {
        self.directory.join("stock")
    }
}

/// What the node keeps of deployments' code on the disk every tenant's VMs and parked databases
/// share.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct CodeQuota {
    /// The least recently used code disks and snapshots go once all of them hold this much.
    pub budget_bytes: u64,
    /// The code disks and snapshots kept for one project, one for each VM size and deployment.
    pub kept_per_project: usize,
    /// The builds one project has running or waiting for their turn.
    pub builds_per_project: usize,
    /// No code build and no VM starts while less than this share of the disk is free.
    pub min_free_disk_share: f64,
}

impl CodeQuota {
    pub fn from_settings(or: impl Fn(&str, &str) -> String) -> Result<Self> {
        let count = |name: &str, default: &str| -> Result<usize> {
            let count = or(name, default).parse()?;
            anyhow::ensure!(count > 0, "{name} must be 1 or more");
            Ok(count)
        };
        let budget = "FC_AGENT_CODE_BUDGET_MIB";
        Ok(Self {
            budget_bytes: whole(budget, &or(budget, "20480"))? * MIB,
            kept_per_project: count("FC_AGENT_CODE_KEPT_PER_PROJECT", "16")?,
            builds_per_project: count("FC_AGENT_CODE_BUILDS_PER_PROJECT", "2")?,
            min_free_disk_share: free_share(&or("FC_AGENT_CODE_MIN_FREE_DISK_SHARE", "0.1"))?,
        })
    }
}

fn free_share(share: &str) -> Result<f64> {
    let share: f64 = share.parse()?;
    anyhow::ensure!(
        (0.0..1.0).contains(&share),
        "FC_AGENT_CODE_MIN_FREE_DISK_SHARE must be 0 or more and less than 1"
    );
    Ok(share)
}

/// What one VM may do to the node's disk and network. Every VM size has the same: an actor's I/O
/// follows its database, not its memory, and one without a CPU limit has all the node's vCPUs.
pub(super) struct IoLimits {
    /// Bytes read from and written to the actor's disk.
    pub slot_bytes: Limit,
    /// Requests to the actor's disk.
    pub slot_ops: Limit,
    pub rx_bytes: Limit,
    pub tx_bytes: Limit,
}

/// A rate a VM may keep up, and what it may use first, before the rate applies. A rate of 0 is
/// no limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Limit {
    pub per_second: u64,
    pub burst: u64,
}

const MIB: u64 = 1 << 20;

impl IoLimits {
    /// `or` reads a setting, or takes the default it is given. The defaults leave a waking actor
    /// room to restore its database: all of one up to 4 GiB before a rate applies.
    pub fn from_settings(or: impl Fn(&str, &str) -> String) -> Result<Self> {
        let limit = |rate: (&str, &str), burst: (&str, &str), unit: u64| -> Result<Limit> {
            Ok(Limit {
                per_second: whole(rate.0, &or(rate.0, rate.1))? * unit,
                burst: whole(burst.0, &or(burst.0, burst.1))? * unit,
            })
        };
        Ok(Self {
            slot_bytes: limit(
                ("FC_AGENT_SLOT_DISK_MIB_PER_S", "128"),
                ("FC_AGENT_SLOT_DISK_BURST_MIB", "4096"),
                MIB,
            )?,
            slot_ops: limit(
                ("FC_AGENT_SLOT_DISK_OPS_PER_S", "32000"),
                ("FC_AGENT_SLOT_DISK_BURST_OPS", "1000000"),
                1,
            )?,
            rx_bytes: limit(
                ("FC_AGENT_NET_RX_MIB_PER_S", "128"),
                ("FC_AGENT_NET_RX_BURST_MIB", "4096"),
                MIB,
            )?,
            tx_bytes: limit(
                ("FC_AGENT_NET_TX_MIB_PER_S", "64"),
                ("FC_AGENT_NET_TX_BURST_MIB", "256"),
                MIB,
            )?,
        })
    }
}

/// Read as a `u32`, so that no number of MiB overflows as bytes.
fn whole(name: &str, value: &str) -> Result<u64> {
    let value: u32 = value
        .parse()
        .with_context(|| format!("{name} must be a whole number"))?;
    Ok(value.into())
}

fn overcommit(ratio: &str) -> Result<f64> {
    let ratio: f64 = ratio.parse()?;
    anyhow::ensure!(
        ratio.is_finite() && ratio >= 1.0,
        "FC_AGENT_MEMORY_OVERCOMMIT must be 1 or more"
    );
    Ok(ratio)
}

fn reserve(reserve_mib: &str, memory_mib: u64) -> Result<u64> {
    let reserve_mib = reserve_mib.parse()?;
    anyhow::ensure!(
        reserve_mib < memory_mib,
        "FC_AGENT_MEMORY_RESERVE_MIB must be less than FC_AGENT_MEMORY_MIB"
    );
    Ok(reserve_mib)
}

/// Slot `n` is reached on ports `20000 + 2n` and `20001 + 2n`, which stay below the ports the
/// node's own connections leave from (32768 and up).
const MAX_SLOTS: u32 = 6383;

fn slots(slots: &str) -> Result<u32> {
    let slots: u32 = slots.parse()?;
    anyhow::ensure!(
        slots <= MAX_SLOTS,
        "FC_AGENT_SLOTS must be at most {MAX_SLOTS}"
    );
    Ok(slots)
}

/// Firecracker runs at most 32 vCPUs in a VM.
fn node_vcpus() -> Result<u32> {
    Ok((std::thread::available_parallelism()?.get() as u32).min(32))
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/config.rs"]
mod tests;
