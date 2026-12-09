use std::hash::{DefaultHasher, Hash, Hasher};

use anyhow::Result;
use serde::Serialize;

use super::{
    Fleet,
    api::{BuildSnapshot, WantedSnapshot},
};
use crate::{
    bundle::ActorBundle,
    control_plane::admin::HostLaunchSpec,
    sandbox::{ResourceLimits, secrets::SecretResolver},
};

const MAX_BUILDS_PER_PASS: usize = 8;
const MAX_SIZES_PER_DEPLOYMENT: usize = 8;

/// Each missing snapshot goes to the sandboxd its key picks, so asking again reaches one builder.
pub(crate) async fn reconcile(
    fleet: &Fleet,
    deployments: &[HostLaunchSpec],
    defaults: &ResourceLimits,
    secrets: &dyn SecretResolver,
) -> Result<()> {
    let mut daemons: Vec<String> = fleet
        .survey()
        .await?
        .into_iter()
        .filter(|(_, inventory)| !inventory.draining && !inventory.stopping)
        .map(|(sandboxd, _)| sandboxd)
        .collect();
    daemons.sort();
    let Some(coordinator) = daemons.first() else {
        return Ok(());
    };
    let wanted = wanted(deployments, defaults);
    let snapshots: Vec<&WantedSnapshot> = wanted.iter().map(|(snapshot, _)| snapshot).collect();
    let missing: Vec<usize> = fleet
        .post(coordinator, "deployment_snapshots/reconcile", &snapshots)
        .await?
        .json()
        .await?;
    for index in missing.into_iter().take(MAX_BUILDS_PER_PASS) {
        let Some((snapshot, deployment)) = wanted.get(index) else {
            continue;
        };
        let code = deployment.code_snapshot.clone().unwrap_or_default();
        let request = BuildSnapshot {
            project_id: snapshot.project_id.clone(),
            code,
            secret_refs: snapshot.secret_refs.clone(),
            secrets: secrets
                .resolve(&snapshot.project_id, &snapshot.secret_refs)
                .await?,
            resources: snapshot.resources.clone(),
        };
        let builder = builder(&daemons, snapshot);
        fleet
            .post(builder, "deployment_snapshots", &request)
            .await?;
    }
    Ok(())
}

fn wanted<'a>(
    deployments: &'a [HostLaunchSpec],
    defaults: &ResourceLimits,
) -> Vec<(WantedSnapshot, &'a HostLaunchSpec)> {
    let mut wanted = Vec::new();
    for deployment in deployments {
        let Some(code) = deployment.code_snapshot.as_deref() else {
            continue;
        };
        let Ok(bundle) = ActorBundle::decode(code) else {
            continue;
        };
        let bundle_key = bundle.key();
        let sizes = deployment.actor_resources(defaults);
        for resources in sizes.into_iter().take(MAX_SIZES_PER_DEPLOYMENT) {
            let snapshot = WantedSnapshot {
                project_id: deployment.project_id.clone(),
                bundle_key: bundle_key.clone(),
                secret_refs: deployment.secret_refs.clone(),
                resources,
            };
            wanted.push((snapshot, deployment));
        }
    }
    wanted
}

pub(crate) fn builder<'a>(daemons: &'a [String], snapshot: &WantedSnapshot) -> &'a str {
    let score = |sandboxd: &String| {
        let mut hasher = DefaultHasher::new();
        (
            sandboxd,
            &snapshot.project_id,
            &snapshot.bundle_key,
            &snapshot.secret_refs,
        )
            .hash(&mut hasher);
        serde_json::to_vec(&snapshot.resources)
            .unwrap_or_default()
            .hash(&mut hasher);
        hasher.finish()
    };
    daemons
        .iter()
        .max_by_key(|sandboxd| score(sandboxd))
        .map_or("", String::as_str)
}

impl Fleet {
    async fn post(
        &self,
        sandboxd: &str,
        path: &str,
        body: &impl Serialize,
    ) -> Result<reqwest::Response> {
        Ok(self
            .http
            .post(format!("http://{sandboxd}/{path}"))
            .bearer_auth(self.credentials.current()?)
            .json(body)
            .send()
            .await?
            .error_for_status()?)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/sandbox/firecracker/shared_snapshots.rs"]
mod tests;
