use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use futures_util::{FutureExt, StreamExt, stream};
use k8s_openapi::api::core::v1::{Node, Pod};
use kube::{
    Api, Client, ResourceExt,
    api::ListParams,
    runtime::{
        WatchStreamExt,
        reflector::{self, ObjectRef, Store},
        watcher,
    },
};
use tokio_util::sync::CancellationToken;

use super::{ActorJwtIssuer, routes::RedisRoutes};
use crate::{
    actor::ActorKey,
    node_cache::{HandoffSend, ParkedDatabase},
    sandbox::pool::SparePool,
};

/// The nodes that run sandboxes, and so a node cache.
const SANDBOX_NODES: &str = "sandbox.gke.io/runtime=gvisor";
/// The cluster autoscaler's taint on a node it is about to remove.
const AUTOSCALER_DELETION: &str = "ToBeDeletedByClusterAutoscaler";
const ZONE: &str = "topology.kubernetes.io/zone";
const NODE_CACHE_PORT: u16 = 7103;
/// Copies run node cache to node cache; a few at once keep both disks busy.
const CONCURRENT_MOVES: usize = 4;
const SWEEP_EVERY: Duration = Duration::from_secs(5);
/// GKE holds a draining node for its pods' grace periods up to an hour.
const SWEEP_FOR: Duration = Duration::from_secs(3600);

/// Retires a cordoned sandbox node's spares and hands its parked databases to the caches on
/// schedulable nodes, then moves each actor's node hint there, so an upgrade or scale-down does
/// not send every wake that would have reopened a database on that node to a restore from storage.
pub(super) struct NodeHandoff {
    spares: Arc<SparePool>,
    nodes: Api<Node>,
    caches: Api<Pod>,
    cache_selector: String,
    issuer: ActorJwtIssuer,
    routes: RedisRoutes,
    http: reqwest::Client,
}

impl NodeHandoff {
    pub(super) fn new(
        spares: Arc<SparePool>,
        client: Client,
        cache_selector: String,
        issuer: ActorJwtIssuer,
        routes: RedisRoutes,
    ) -> Result<Self> {
        Ok(Self {
            spares,
            nodes: Api::all(client.clone()),
            caches: Api::default_namespaced(client),
            cache_selector,
            issuer,
            routes,
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(600))
                .build()?,
        })
    }

    pub(super) async fn run(self: Arc<Self>, stop: CancellationToken) {
        let (nodes, writer) = reflector::store();
        let changes = watcher(
            self.nodes.clone(),
            watcher::Config::default().labels(SANDBOX_NODES),
        )
        .default_backoff()
        .reflect(writer)
        .applied_objects();
        tokio::pin!(changes);
        let mut handled = HashSet::new();
        loop {
            let node = tokio::select! {
                _ = stop.cancelled() => return,
                node = changes.next() => node,
            };
            match node {
                Some(Ok(node)) if cordoned(&node) => {
                    if handled.insert(node.name_any()) {
                        tokio::spawn(self.clone().hand_off(node.name_any(), nodes.clone()));
                    }
                }
                Some(Ok(node)) => {
                    handled.remove(&node.name_any());
                }
                Some(Err(error)) => tracing::warn!(%error, "sandbox node watch failed"),
                None => return,
            }
        }
    }

    /// Sweeps the node until it is gone: actors still awake on it at the cordon park there when
    /// they idle or are drained, after the first sweep.
    async fn hand_off(self: Arc<Self>, node: String, nodes: Store<Node>) {
        let started = Instant::now();
        let mut spares_retired = Some(self.spares.retire_node(&node).await.unwrap_or_else(|error| {
            tracing::warn!(error = %format!("{error:#}"), node, "cordoned node's spares were not retired");
            0
        }));
        let mut skipped = HashSet::new();
        loop {
            let sweep = Instant::now();
            match self.move_parked(&node, &nodes, &mut skipped).await {
                Ok(Some(moves)) if moves.parked > 0 || spares_retired.is_some() => {
                    moves.log(&node, spares_retired.take().unwrap_or(0), sweep, started);
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), node, "node cache handoff sweep failed");
                }
            }
            if !self.sweep_again(&node, &nodes, started).await {
                break;
            }
        }
    }

    /// Waits to sweep again while the node is still cordoned: a blue-green upgrade cordons the old
    /// pool before the new nodes' caches are ready, and the old nodes stay up until drained.
    async fn sweep_again(&self, node: &str, nodes: &Store<Node>, started: Instant) -> bool {
        if started.elapsed() >= SWEEP_FOR {
            return false;
        }
        tokio::time::sleep(SWEEP_EVERY).await;
        nodes
            .get(&ObjectRef::new(node))
            .is_some_and(|node| cordoned(&node))
    }

    /// Moves what the node parked since the last sweep, leaving out actors whose hints already
    /// named another node. None while the node has no ready cache to send from.
    async fn move_parked(
        &self,
        node: &str,
        nodes: &Store<Node>,
        skipped: &mut HashSet<ActorKey>,
    ) -> Result<Option<Moves>> {
        let mut caches = self.caches_by_node().await?;
        let (Some(source), Some(from)) = (caches.remove(node), nodes.get(&ObjectRef::new(node)))
        else {
            return Ok(None);
        };
        let targets: Vec<(String, String)> = caches
            .into_iter()
            .filter(|(name, _)| {
                nodes
                    .get(&ObjectRef::new(name))
                    .is_some_and(|to| takes_from(&to, &from))
            })
            .collect();
        ensure!(
            !targets.is_empty(),
            "no schedulable node in the zone has a ready cache"
        );
        let ticket = format!("Bearer {}", self.issuer.issue_handoff()?);
        let parked: Vec<ParkedDatabase> = self
            .http
            .get(format!("{source}/handoff/parked"))
            .header(reqwest::header::AUTHORIZATION, &ticket)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let parked: Vec<ParkedDatabase> = parked
            .into_iter()
            .filter(|database| !skipped.contains(&database.actor))
            .collect();
        let mut moves = Moves {
            parked: parked.len(),
            ..Moves::default()
        };
        let outcomes = stream::iter(parked.into_iter().enumerate())
            .map(|(index, database)| {
                let target = &targets[index % targets.len()];
                let actor = database.actor.clone();
                self.move_one(node, &source, target, database, &ticket)
                    .map(|outcome| (actor, outcome))
            })
            .buffer_unordered(CONCURRENT_MOVES)
            .collect::<Vec<_>>()
            .await;
        for (actor, outcome) in outcomes {
            if matches!(outcome, Outcome::Skipped) {
                skipped.insert(actor);
            }
            moves.count(outcome);
        }
        Ok(Some(moves))
    }

    /// Moves one database whose actor would wake on `node` next, then points its hints at the
    /// target, unless the actor woke elsewhere meanwhile.
    async fn move_one(
        &self,
        node: &str,
        source: &str,
        (target_node, target): &(String, String),
        database: ParkedDatabase,
        ticket: &str,
    ) -> Outcome {
        if !self.routes.hints_node(&database.actor, node).await {
            return Outcome::Skipped;
        }
        let sent = self
            .http
            .post(format!("{source}/handoff/send"))
            .header(reqwest::header::AUTHORIZATION, ticket)
            .json(&HandoffSend {
                actor: database.actor.clone(),
                target: target.clone(),
            })
            .send()
            .await;
        match sent.map(|response| response.status()) {
            Ok(status) if status.is_success() => {
                self.routes
                    .move_node(&database.actor, node, target_node)
                    .await;
                Outcome::Moved(database.bytes)
            }
            Ok(reqwest::StatusCode::NOT_FOUND) => Outcome::Skipped,
            Ok(status) => {
                tracing::warn!(%status, node, target_node, "parked database was not handed off");
                Outcome::Failed
            }
            Err(error) => {
                tracing::warn!(%error, node, target_node, "parked database was not handed off");
                Outcome::Failed
            }
        }
    }

    /// Each sandbox node's ready cache, by node name.
    async fn caches_by_node(&self) -> Result<HashMap<String, String>> {
        let pods = self
            .caches
            .list(&ListParams::default().labels(&self.cache_selector))
            .await?;
        Ok(pods
            .into_iter()
            .filter(is_ready)
            .filter_map(|pod| {
                let node = pod.spec?.node_name?;
                let ip = pod.status?.pod_ip?;
                Some((node, format!("http://{ip}:{NODE_CACHE_PORT}")))
            })
            .collect())
    }
}

#[derive(Default)]
struct Moves {
    parked: usize,
    moved: usize,
    failed: usize,
    bytes: u64,
}

enum Outcome {
    Moved(u64),
    Skipped,
    Failed,
}

impl Moves {
    fn log(&self, node: &str, spares_retired: u64, sweep: Instant, cordoned: Instant) {
        tracing::info!(
            event = "node_cache_handoff",
            node,
            spares_retired,
            parked = self.parked,
            moved = self.moved,
            failed = self.failed,
            bytes = self.bytes,
            duration_ms = sweep.elapsed().as_secs_f64() * 1000.0,
            since_cordon_ms = cordoned.elapsed().as_secs_f64() * 1000.0
        );
    }

    fn count(&mut self, outcome: Outcome) {
        match outcome {
            Outcome::Moved(bytes) => {
                self.moved += 1;
                self.bytes += bytes;
            }
            Outcome::Skipped => {}
            Outcome::Failed => self.failed += 1,
        }
    }
}

/// A node that takes no new pods: cordoned for an upgrade or repair, or marked for scale-down.
fn cordoned(node: &Node) -> bool {
    let Some(spec) = node.spec.as_ref() else {
        return false;
    };
    spec.unschedulable == Some(true)
        || spec
            .taints
            .iter()
            .flatten()
            .any(|taint| taint.key == AUTOSCALER_DELETION)
}

/// A schedulable node in the cordoned node's zone. The actors parked there ran in that zone, so
/// their region's spares can be placed in it.
fn takes_from(to: &Node, from: &Node) -> bool {
    !cordoned(to) && to.labels().get(ZONE) == from.labels().get(ZONE)
}

fn is_ready(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|status| status.conditions.as_ref())
        .is_some_and(|conditions| {
            conditions
                .iter()
                .any(|condition| condition.type_ == "Ready" && condition.status == "True")
        })
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/node_handoff.rs"]
mod tests;
