use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use aws_lc_rs::digest::{SHA256, digest};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Serialize;

use super::{
    Fleet,
    api::{BuildSnapshot, Inventory},
    size::VmSize,
};
use crate::{
    bucket::Bucket,
    bundle::ActorBundle,
    control_plane::admin::HostLaunchSpec,
    sandbox::{ResourceLimits, secrets::SecretResolver},
};

pub(crate) const MANIFEST: &str = "manifest.json";
const MAX_SIZES_PER_DEPLOYMENT: usize = 8;
const MAX_BUILDS_PER_PASS: usize = 8;
const RESEND_AFTER: Duration = Duration::from_secs(15 * 60);

/// The secret store's revision names the secret values without revealing them.
pub(crate) fn key(project_id: &str, bundle_key: &str, secret_refs: &[String]) -> String {
    let named = format!("{project_id}\0{bundle_key}\0{}", secret_refs.join("\0"));
    URL_SAFE_NO_PAD.encode(digest(&SHA256, named.as_bytes()))
}

pub(crate) fn prefix(runtime: &str, size: VmSize, key: &str) -> String {
    format!("{runtime}/{}/{key}/", size.key())
}

/// `<runtime>/<size>/<key>/`
fn prefix_of(object: &str) -> Option<&str> {
    let end = object.match_indices('/').nth(2)?.0;
    Some(&object[..=end])
}

/// The pool manager lists and deletes snapshots but never reads one: their memory holds secrets.
pub(crate) struct SharedSnapshots {
    bucket: Arc<dyn Bucket>,
    secrets: Arc<dyn SecretResolver>,
    sent: moka::future::Cache<String, ()>,
}

struct Wanted<'a> {
    deployment: &'a HostLaunchSpec,
    resources: ResourceLimits,
    runtime: String,
    vcpus: u32,
}

impl SharedSnapshots {
    pub fn new(bucket: Arc<dyn Bucket>, secrets: Arc<dyn SecretResolver>) -> Self {
        Self {
            bucket,
            secrets,
            sent: moka::future::Cache::builder()
                .max_capacity(16_384)
                .time_to_live(RESEND_AFTER)
                .build(),
        }
    }

    pub async fn reconcile(
        &self,
        fleet: &Fleet,
        deployments: &[HostLaunchSpec],
        defaults: &ResourceLimits,
    ) -> Result<()> {
        let daemons = fleet.survey().await?;
        let complete = !daemons.is_empty() && daemons.len() == fleet.daemons().await?.len();
        let wanted = wanted(deployments, defaults, &daemons);
        let objects = self.bucket.list("").await?;
        let wanted_prefixes = wanted.keys().cloned().collect();
        let (present, deleted, mut failed) = match complete {
            true => self.sweep(&objects, &wanted_prefixes).await,
            false => (manifests(&objects), 0, 0),
        };
        let missing = wanted
            .keys()
            .filter(|prefix| !present.contains(*prefix))
            .count();
        let mut sent = 0;
        for (prefix, wanted) in &wanted {
            if sent == MAX_BUILDS_PER_PASS {
                break;
            }
            if present.contains(prefix)
                || !self
                    .sent
                    .entry(prefix.clone())
                    .or_insert(())
                    .await
                    .is_fresh()
            {
                continue;
            }
            sent += 1;
            if let Err(error) = send(fleet, &daemons, wanted, self.secrets.as_ref()).await {
                failed += 1;
                tracing::warn!(event = "firecracker_deployment_snapshot_request_failed",
                    error = %format!("{error:#}"), project_id = %wanted.deployment.project_id,
                    "deployment snapshot build not requested");
            }
        }
        if missing + deleted + failed > 0 {
            tracing::info!(
                event = "firecracker_deployment_snapshot_reconcile",
                wanted = wanted.len(),
                missing,
                requested = sent,
                deleted,
                failed
            );
        }
        Ok(())
    }

    /// The wanted snapshots present, then how many objects were deleted and how many deletes failed.
    async fn sweep(
        &self,
        objects: &[String],
        wanted: &HashSet<String>,
    ) -> (HashSet<String>, usize, usize) {
        let (mut deleted, mut failed) = (0, 0);
        for object in objects {
            let Some(prefix) = prefix_of(object) else {
                continue;
            };
            if wanted.contains(prefix) {
                continue;
            }
            match self.bucket.delete(object).await {
                Ok(()) => deleted += 1,
                Err(error) => {
                    failed += 1;
                    tracing::warn!(event = "firecracker_snapshot_object_delete_failed",
                        error = %format!("{error:#}"), object, "snapshot object not deleted");
                }
            }
        }
        let mut present = manifests(objects);
        present.retain(|prefix| wanted.contains(prefix));
        (present, deleted, failed)
    }
}

fn manifests(objects: &[String]) -> HashSet<String> {
    objects
        .iter()
        .filter(|object| object.ends_with(MANIFEST))
        .filter_map(|object| prefix_of(object).map(str::to_owned))
        .collect()
}

fn wanted<'a>(
    deployments: &'a [HostLaunchSpec],
    defaults: &ResourceLimits,
    daemons: &HashMap<String, Inventory>,
) -> HashMap<String, Wanted<'a>> {
    let kinds: HashSet<(&str, u32)> = daemons
        .values()
        .filter_map(|inventory| Some((inventory.runtime.as_deref()?, inventory.uncapped_vcpus)))
        .collect();
    let mut wanted = HashMap::new();
    for deployment in deployments {
        let Some(bundle) = deployment
            .code_snapshot
            .as_deref()
            .and_then(|code| ActorBundle::decode(code).ok())
        else {
            continue;
        };
        let key = key(
            &deployment.project_id,
            &bundle.key(),
            &deployment.secret_refs,
        );
        let sizes = deployment.actor_resources(defaults);
        for resources in sizes.into_iter().take(MAX_SIZES_PER_DEPLOYMENT) {
            for &(runtime, vcpus) in &kinds {
                let size = VmSize::of(&resources).uncapped(&resources, vcpus);
                wanted
                    .entry(prefix(runtime, size, &key))
                    .or_insert_with(|| Wanted {
                        deployment,
                        resources: resources.clone(),
                        runtime: runtime.to_owned(),
                        vcpus,
                    });
            }
        }
    }
    wanted
}

async fn send(
    fleet: &Fleet,
    daemons: &HashMap<String, Inventory>,
    wanted: &Wanted<'_>,
    secrets: &dyn SecretResolver,
) -> Result<()> {
    let builder = builder(daemons, &wanted.runtime, wanted.vcpus)
        .context("no sandboxd of its kind serves")?;
    let deployment = wanted.deployment;
    let request = BuildSnapshot {
        project_id: deployment.project_id.clone(),
        code: deployment
            .code_snapshot
            .clone()
            .context("the deployment has no code")?,
        secret_refs: deployment.secret_refs.clone(),
        secrets: secrets
            .resolve(&deployment.project_id, &deployment.secret_refs)
            .await?,
        resources: wanted.resources.clone(),
    };
    fleet.post(builder, "deployment_snapshots", &request).await
}

fn builder<'a>(
    daemons: &'a HashMap<String, Inventory>,
    runtime: &str,
    vcpus: u32,
) -> Option<&'a str> {
    daemons
        .iter()
        .filter(|(_, inventory)| {
            !inventory.draining
                && !inventory.stopping
                && inventory.runtime.as_deref() == Some(runtime)
                && inventory.uncapped_vcpus == vcpus
        })
        .max_by_key(|(_, inventory)| inventory.free_mib())
        .map(|(sandboxd, _)| sandboxd.as_str())
}

impl Fleet {
    async fn post(&self, sandboxd: &str, path: &str, body: &impl Serialize) -> Result<()> {
        self.http
            .post(format!("http://{sandboxd}/{path}"))
            .bearer_auth(self.credentials.current()?)
            .json(body)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/shared_snapshots.rs"]
mod tests;
