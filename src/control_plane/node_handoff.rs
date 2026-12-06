use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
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
    node_cache::{HandoffSend, ParkedDatabase},
    sandbox::pool::SparePool,
};

/// The nodes that run sandboxes, and so a node cache.
const SANDBOX_NODES: &str = "sandbox.gke.io/runtime=gvisor";
/// The cluster autoscaler's taint on a node it is about to remove.
const AUTOSCALER_DELETION: &str = "ToBeDeletedByClusterAutoscaler";
const NODE_CACHE_PORT: u16 = 7103;
/// Copies run node cache to node cache; a few at once keep both disks busy.
const CONCURRENT_MOVES: usize = 4;
const RETRY_EVERY: Duration = Duration::from_secs(5);
const RETRY_FOR: Duration = Duration::from_secs(600);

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

    async fn hand_off(self: Arc<Self>, node: String, nodes: Store<Node>) {
        let started = Instant::now();
        let spares_retired = self.spares.retire_node(&node).await.unwrap_or_else(|error| {
            tracing::warn!(error = %format!("{error:#}"), node, "cordoned node's spares were not retired");
            0
        });
        let mut moves = Moves::default();
        let mut attempts = 0;
        loop {
            attempts += 1;
            let finished = match self.move_parked(&node, &nodes).await {
                Ok(attempt) => moves.add(attempt),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), node, attempts, "node cache handoff attempt failed");
                    false
                }
            };
            if finished || !self.retry(&node, &nodes, started).await {
                break;
            }
        }
        tracing::info!(
            event = "node_cache_handoff",
            node,
            spares_retired,
            attempts,
            parked = moves.parked,
            moved = moves.moved,
            failed = moves.failed,
            bytes = moves.bytes,
            duration_ms = started.elapsed().as_secs_f64() * 1000.0
        );
    }

    /// Waits to try again while the node is still cordoned: a blue-green upgrade cordons the old
    /// pool before the new nodes' caches are ready, and the old nodes stay up until drained.
    async fn retry(&self, node: &str, nodes: &Store<Node>, started: Instant) -> bool {
        if started.elapsed() >= RETRY_FOR {
            return false;
        }
        tokio::time::sleep(RETRY_EVERY).await;
        nodes
            .get(&ObjectRef::new(node))
            .is_some_and(|node| cordoned(&node))
    }

    async fn move_parked(&self, node: &str, nodes: &Store<Node>) -> Result<Moves> {
        let mut caches = self.caches_by_node().await?;
        let source = caches
            .remove(node)
            .context("the cordoned node has no ready cache")?;
        let targets: Vec<(String, String)> = caches
            .into_iter()
            .filter(|(name, _)| {
                nodes
                    .get(&ObjectRef::new(name))
                    .is_some_and(|n| !cordoned(&n))
            })
            .collect();
        ensure!(!targets.is_empty(), "no schedulable node has a ready cache");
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
        let mut moves = Moves {
            parked: parked.len(),
            ..Moves::default()
        };
        let outcomes = stream::iter(parked.into_iter().enumerate())
            .map(|(index, database)| {
                let target = &targets[index % targets.len()];
                self.move_one(node, &source, target, database, &ticket)
            })
            .buffer_unordered(CONCURRENT_MOVES)
            .collect::<Vec<_>>()
            .await;
        for outcome in outcomes {
            moves.count(outcome);
        }
        Ok(moves)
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
    /// Adds a later attempt, which lists only what earlier attempts left behind; true once none
    /// of its moves failed.
    fn add(&mut self, attempt: Moves) -> bool {
        self.parked = self.parked.max(attempt.parked);
        self.moved += attempt.moved;
        self.bytes += attempt.bytes;
        self.failed = attempt.failed;
        attempt.failed == 0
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
