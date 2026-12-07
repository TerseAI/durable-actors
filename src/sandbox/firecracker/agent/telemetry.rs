//! What the platform learns about VMs from outside them: kills, and each VM's CPU and memory in
//! the shape the collector already joins with sandbox claims (`k8s.pod.name` = the sandbox).

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use serde_json::{Value, json};

use super::config::TelemetryConfig;
use crate::{
    actor::ActorKey,
    control_plane::{PlatformTelemetryConfig, platform_telemetry::OtlpPlatformEvents},
    platform_events::{
        PlatformEvents,
        sandboxes::{KillReason, SandboxKill},
    },
};

pub(super) const USAGE_INTERVAL: Duration = Duration::from_secs(5);
/// Google ID tokens last an hour.
const TOKEN_REFRESH: Duration = Duration::from_secs(30 * 60);
const IDENTITY: &str =
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity";

pub(super) struct Telemetry {
    events: Option<Arc<dyn PlatformEvents<SandboxKill>>>,
    metrics: Option<(String, PathBuf)>,
    http: reqwest::Client,
}

/// One VM's usage sample: the sandbox it is and its cgroup.
pub(super) struct Measured<'a> {
    pub sandbox: &'a str,
    pub cgroup: PathBuf,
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
        refresh_token(config).await?;
        tokio::spawn(keep_token_fresh(
            config.token_file.clone(),
            config.audience.clone(),
        ));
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

    /// Sends each VM's CPU, in cores since `previous`, and memory.
    pub async fn usage(&self, samples: Vec<(Measured<'_>, Option<f64>)>) -> Result<()> {
        let Some((endpoint, token_file)) = &self.metrics else {
            return Ok(());
        };
        let at = now_ms() * 1_000_000;
        let resources: Vec<Value> = samples
            .into_iter()
            .filter_map(|(vm, cores)| {
                let memory = read_u64(&vm.cgroup.join("memory.current"))?;
                let mut metrics = vec![gauge("container.memory.working_set", at, json!({"asInt": memory.to_string()}))];
                if let Some(cores) = cores {
                    metrics.push(gauge("container.cpu.usage", at, json!({"asDouble": cores})));
                }
                Some(json!({
                    "resource": {"attributes": [{"key": "k8s.pod.name", "value": {"stringValue": vm.sandbox}}]},
                    "scopeMetrics": [{"metrics": metrics}],
                }))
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

/// Writes the host's Google ID token for the collector to the token file the exporters read.
async fn refresh_token(config: &TelemetryConfig) -> Result<()> {
    write_token(&config.token_file, &config.audience).await
}

async fn keep_token_fresh(file: PathBuf, audience: String) {
    loop {
        tokio::time::sleep(TOKEN_REFRESH).await;
        if let Err(error) = write_token(&file, &audience).await {
            tracing::warn!(error = %format!("{error:#}"), "platform token not refreshed");
        }
    }
}

async fn write_token(file: &Path, audience: &str) -> Result<()> {
    let token = reqwest::Client::new()
        .get(IDENTITY)
        .query(&[("audience", audience), ("format", "full")])
        .header("Metadata-Flavor", "Google")
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let pending = file.with_extension("pending");
    tokio::fs::write(&pending, token).await?;
    tokio::fs::rename(pending, file).await?;
    Ok(())
}

/// CPU time a cgroup has used, in microseconds.
pub(super) fn cpu_usec(cgroup: &Path) -> Option<u64> {
    std::fs::read_to_string(cgroup.join("cpu.stat"))
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("usage_usec "))
        .and_then(|value| value.trim().parse().ok())
}

/// How many processes the cgroup's memory limit has killed; slots reuse their cgroup, so a VM
/// compares this with the count when it started.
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

fn gauge(name: &str, at_ns: u64, value: Value) -> Value {
    let mut point = json!({"timeUnixNano": at_ns.to_string()});
    if let (Some(point), Some(value)) = (point.as_object_mut(), value.as_object()) {
        point.extend(value.clone());
    }
    json!({"name": name, "gauge": {"dataPoints": [point]}})
}

fn read_u64(path: &Path) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}
