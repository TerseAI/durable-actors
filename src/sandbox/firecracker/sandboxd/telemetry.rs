//! Reported with `k8s.pod.name` = the sandbox, which the collector already joins with sandbox
//! claims.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use serde_json::{Value, json};

use super::{config::TelemetryConfig, parked::DiskUse};
use crate::{
    actor::ActorKey,
    control_plane::{PlatformTelemetryConfig, platform_telemetry::OtlpPlatformEvents},
    platform_events::{
        PlatformEvents,
        sandboxes::{KillReason, SandboxKill},
    },
    sandbox::firecracker::api::Inventory,
};

pub(super) const USAGE_INTERVAL: Duration = Duration::from_secs(5);
const HUGE_PAGES: &str = "/sys/kernel/mm/hugepages/hugepages-2048kB";

pub(super) struct Telemetry {
    events: Option<Arc<dyn PlatformEvents<SandboxKill>>>,
    metrics: Option<(String, PathBuf)>,
    http: reqwest::Client,
}

pub(super) struct Sample {
    pub sandbox: String,
    pub memory_bytes: u64,
    pub cores: Option<f64>,
}

impl Telemetry {
    pub async fn connect(config: Option<&TelemetryConfig>, node: &str) -> Result<Self> {
        let Some(config) = config else {
            return Ok(Self {
                events: None,
                metrics: None,
                http: reqwest::Client::new(),
            });
        };
        let events = OtlpPlatformEvents::connect(
            &PlatformTelemetryConfig {
                endpoint: config.events_endpoint.clone(),
                token_file: config.token_file.clone(),
            },
            node,
        )?;
        Ok(Self {
            events: Some(Arc::new(events)),
            metrics: Some((config.metrics_endpoint.clone(), config.token_file.clone())),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()?,
        })
    }

    pub fn killed(&self, actor: &ActorKey, sandbox: &str, reason: KillReason) {
        tracing::warn!(
            event = "firecracker_vm_killed",
            sandbox,
            reason = reason.as_str()
        );
        if let Some(events) = &self.events {
            events.record(SandboxKill {
                actor: actor.clone(),
                sandbox_id: sandbox.into(),
                reason,
                at_ms: now_ms(),
            });
        }
    }

    pub async fn usage(&self, samples: Vec<Sample>) -> Result<()> {
        let Some((endpoint, token_file)) = &self.metrics else {
            return Ok(());
        };
        let at = now_ms() * 1_000_000;
        let resources: Vec<Value> = samples
            .into_iter()
            .map(|vm| {
                let memory = json!({"asInt": vm.memory_bytes.to_string()});
                let mut metrics = vec![gauge("container.memory.working_set", at, memory)];
                if let Some(cores) = vm.cores {
                    metrics.push(gauge("container.cpu.usage", at, json!({"asDouble": cores})));
                }
                json!({
                    "resource": {"attributes": [{"key": "k8s.pod.name", "value": {"stringValue": vm.sandbox}}]},
                    "scopeMetrics": [{"metrics": metrics}],
                })
            })
            .collect();
        if resources.is_empty() {
            return Ok(());
        }
        let token = tokio::fs::read_to_string(token_file).await?;
        self.http
            .post(format!("{}/v1/metrics", endpoint.trim_end_matches('/')))
            .bearer_auth(token.trim())
            .json(&json!({"resourceMetrics": resources}))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

/// How many processes the cgroup's memory limit has killed; cells reuse their cgroup, so a VM
/// compares this with the count when it started.
pub(super) fn cpu_usec(cgroup: &Path) -> Option<u64> {
    std::fs::read_to_string(cgroup.join("cpu.stat"))
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("usage_usec "))?
        .trim()
        .parse()
        .ok()
}

pub(super) fn oom_kills(cgroup: &Path) -> u64 {
    std::fs::read_to_string(cgroup.join("memory.events"))
        .ok()
        .and_then(|events| {
            events
                .lines()
                .find_map(|line| line.strip_prefix("oom_kill "))
                .and_then(|count| count.trim().parse().ok())
        })
        .unwrap_or(0)
}

/// What the node has left for VMs, for charts and alerts.
pub(super) fn node_capacity(inventory: &Inventory, cells: u32, disk: &DiskUse) {
    tracing::info!(
        event = "firecracker_node_capacity",
        node = %inventory.node,
        memory_mib = inventory.memory_mib,
        used_mib = inventory.used_mib,
        vms = inventory.vms.len(),
        free_cells = (cells as usize).saturating_sub(inventory.vms.len()),
        huge_pages_total_mib = huge_pages("nr_hugepages") * 2,
        huge_pages_free_mib = huge_pages("free_hugepages") * 2,
        disk_total_bytes = disk.total_bytes,
        disk_used_bytes = disk.used_bytes,
        parked_bytes = disk.parked_bytes,
        draining = inventory.draining,
    );
}

/// 0 on a node without 2 MiB pages.
fn huge_pages(counter: &str) -> u64 {
    std::fs::read_to_string(Path::new(HUGE_PAGES).join(counter))
        .ok()
        .and_then(|pages| pages.trim().parse().ok())
        .unwrap_or(0)
}

fn gauge(name: &str, at_ns: u64, value: Value) -> Value {
    let mut point = json!({"timeUnixNano": at_ns.to_string()});
    if let (Some(point), Some(value)) = (point.as_object_mut(), value.as_object()) {
        point.extend(value.clone());
    }
    json!({"name": name, "gauge": {"dataPoints": [point]}})
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}
