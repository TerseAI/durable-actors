use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use rusqlite::{Connection, params};
use tokio_util::sync::CancellationToken;

use crate::{
    actor::{ActorArgs, ActorKey, BackgroundTask},
    postgres::PostgresDatabase,
};

use super::{
    ControlPlaneService,
    scheduler::{Claim, Delivery, DueStore, now_ms},
};

pub(super) const MAX_PENDING: usize = 1_000;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct ClaimedTask {
    pub actor: ActorKey,
    pub id: String,
    pub method: String,
    pub args: ActorArgs,
    /// Failed attempts so far.
    pub retry_count: u32,
}

impl Claim for ClaimedTask {
    const KIND: &'static str = "background task";

    fn actor(&self) -> &ActorKey {
        &self.actor
    }

    fn retry_count(&self) -> u32 {
        self.retry_count
    }
}

#[async_trait]
pub(super) trait TaskStore: DueStore<ClaimedTask> {
    /// Fails when the actor already has [`MAX_PENDING`] tasks.
    async fn add(&self, actor: &ActorKey, task: &BackgroundTask, run_at_ms: i64) -> Result<()>;
    async fn cancel(&self, actor: &ActorKey, id: &str) -> Result<()>;
}

pub(super) async fn enqueue(
    store: &dyn TaskStore,
    actor: &ActorKey,
    task: &BackgroundTask,
) -> Result<()> {
    task.validate()?;
    let delay_ms = i64::try_from(task.delay_ms).context("background task delay overflow")?;
    let run_at_ms = now_ms()?
        .checked_add(delay_ms)
        .context("background task delay overflow")?;
    store.add(actor, task, run_at_ms).await
}

pub(super) fn start(
    service: ControlPlaneService,
    store: Arc<dyn TaskStore>,
    poll_interval: Duration,
    stop: CancellationToken,
) {
    let client = super::scheduler::invocation_client();
    let delivery = Arc::new(InvocationDelivery { service, client });
    super::scheduler::start(store, delivery, poll_interval, stop);
}

struct InvocationDelivery {
    service: ControlPlaneService,
    client: reqwest::Client,
}

#[async_trait]
impl Delivery<ClaimedTask> for InvocationDelivery {
    async fn attempt(&self, task: &ClaimedTask) -> Result<()> {
        super::invocation::invoke_task(&self.service, &self.client, task).await
    }
}

fn claimed(
    actor: ActorKey,
    id: String,
    method: String,
    args: &str,
    retry_count: u32,
) -> Result<ClaimedTask> {
    Ok(ClaimedTask {
        actor,
        id,
        method,
        args: serde_json::from_str(args).context("stored background task arguments")?,
        retry_count,
    })
}

pub(super) struct PostgresTaskStore {
    database: PostgresDatabase,
}

impl PostgresTaskStore {
    pub(super) fn new(database: PostgresDatabase) -> Self {
        Self { database }
    }
}

#[async_trait]
impl TaskStore for PostgresTaskStore {
    async fn add(&self, actor: &ActorKey, task: &BackgroundTask, run_at_ms: i64) -> Result<()> {
        let added = self
            .database
            .execute(
                "INSERT INTO durable_actors_task (
                    project_id, actor_name, actor_id, task_id, method, args, run_at_ms
                 )
                 SELECT $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::BIGINT
                 WHERE (
                    SELECT count(*) FROM durable_actors_task
                    WHERE project_id = $1 AND actor_name = $2 AND actor_id = $3
                 ) < $8::BIGINT",
                &[
                    &actor.project_id,
                    &actor.actor_name,
                    &actor.actor_id,
                    &task.id,
                    &task.method,
                    &task.args.text().get(),
                    &run_at_ms,
                    &(MAX_PENDING as i64),
                ],
            )
            .await?;
        ensure_added(added > 0)
    }

    async fn cancel(&self, actor: &ActorKey, id: &str) -> Result<()> {
        self.database
            .execute(
                "DELETE FROM durable_actors_task
                 WHERE project_id = $1 AND actor_name = $2 AND actor_id = $3 AND task_id = $4",
                &[&actor.project_id, &actor.actor_name, &actor.actor_id, &id],
            )
            .await?;
        Ok(())
    }
}

#[async_trait]
impl DueStore<ClaimedTask> for PostgresTaskStore {
    async fn claim_due(
        &self,
        now_ms: i64,
        expired_before_ms: i64,
        limit: usize,
    ) -> Result<Vec<ClaimedTask>> {
        let limit = i64::try_from(limit).context("task batch size overflow")?;
        let client = self.database.connection().await?;
        let statement = client
            .prepare_cached(
                "WITH due AS (
                    SELECT project_id, actor_name, actor_id, task_id
                    FROM durable_actors_task t
                    WHERE run_at_ms <= $1
                      AND (queued_at_ms IS NULL OR queued_at_ms <= $2)
                      AND NOT EXISTS (
                          SELECT 1 FROM durable_actors_organization_suspensions s
                          WHERE s.organization_id = (
                              SELECT organization_id FROM durable_actors_deployment WHERE project_id = t.project_id))
                    ORDER BY run_at_ms
                    LIMIT $3
                    FOR UPDATE SKIP LOCKED
                 )
                 UPDATE durable_actors_task AS task
                 SET queued_at_ms = $1
                 FROM due
                 WHERE task.project_id = due.project_id
                   AND task.actor_name = due.actor_name
                   AND task.actor_id = due.actor_id
                   AND task.task_id = due.task_id
                 RETURNING task.project_id, task.actor_name, task.actor_id, task.task_id,
                           task.method, task.args, task.retry_count",
            )
            .await?;
        client
            .query(&statement, &[&now_ms, &expired_before_ms, &limit])
            .await?
            .into_iter()
            .map(|row| {
                let retry_count: i32 = row.get("retry_count");
                claimed(
                    ActorKey {
                        project_id: row.get("project_id"),
                        actor_name: row.get("actor_name"),
                        actor_id: row.get("actor_id"),
                    },
                    row.get("task_id"),
                    row.get("method"),
                    row.get("args"),
                    u32::try_from(retry_count).context("negative task retry count")?,
                )
            })
            .collect()
    }

    async fn finish(&self, task: &ClaimedTask) -> Result<()> {
        self.cancel(&task.actor, &task.id).await
    }

    async fn retry(&self, task: &ClaimedTask, at_ms: i64) -> Result<()> {
        self.database
            .execute(
                "UPDATE durable_actors_task
                 SET run_at_ms = $5, queued_at_ms = NULL, retry_count = retry_count + 1
                 WHERE project_id = $1 AND actor_name = $2 AND actor_id = $3 AND task_id = $4",
                &[
                    &task.actor.project_id,
                    &task.actor.actor_name,
                    &task.actor.actor_id,
                    &task.id,
                    &at_ms,
                ],
            )
            .await?;
        Ok(())
    }
}

fn ensure_added(added: bool) -> Result<()> {
    ensure!(
        added,
        "an actor holds at most {MAX_PENDING} pending background tasks"
    );
    Ok(())
}

pub(super) struct SqliteTaskStore(Arc<Mutex<Connection>>);

impl SqliteTaskStore {
    pub(super) async fn open(path: PathBuf) -> Result<Self> {
        let connection = tokio::task::spawn_blocking(move || {
            let connection = Connection::open(path).context("open local background tasks")?;
            // The local data-directory lock excludes other runtimes; earlier claims are stale.
            connection.execute_batch(
                "CREATE TABLE IF NOT EXISTS tasks (
                    project_id TEXT NOT NULL, actor_name TEXT NOT NULL, actor_id TEXT NOT NULL,
                    task_id TEXT NOT NULL, method TEXT NOT NULL, args TEXT NOT NULL,
                    run_at_ms INTEGER NOT NULL, queued_at_ms INTEGER,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (project_id, actor_name, actor_id, task_id)
                );
                UPDATE tasks SET queued_at_ms = NULL;",
            )?;
            anyhow::Ok(connection)
        })
        .await??;
        Ok(Self(Arc::new(Mutex::new(connection))))
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let connection = self.0.clone();
        tokio::task::spawn_blocking(move || operation(&connection.lock().unwrap())).await?
    }
}

#[async_trait]
impl TaskStore for SqliteTaskStore {
    async fn add(&self, actor: &ActorKey, task: &BackgroundTask, run_at_ms: i64) -> Result<()> {
        let (actor, task) = (actor.clone(), task.clone());
        self.run(move |connection| {
            let added = connection.execute(
                "INSERT INTO tasks (
                    project_id, actor_name, actor_id, task_id, method, args, run_at_ms
                 )
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7
                 WHERE (
                    SELECT count(*) FROM tasks
                    WHERE project_id = ?1 AND actor_name = ?2 AND actor_id = ?3
                 ) < ?8",
                params![
                    actor.project_id,
                    actor.actor_name,
                    actor.actor_id,
                    task.id,
                    task.method,
                    task.args.text().get(),
                    run_at_ms,
                    MAX_PENDING as i64
                ],
            )?;
            ensure_added(added > 0)
        })
        .await
    }

    async fn cancel(&self, actor: &ActorKey, id: &str) -> Result<()> {
        let (actor, id) = (actor.clone(), id.to_owned());
        self.run(move |connection| {
            connection.execute(
                "DELETE FROM tasks
                 WHERE project_id = ?1 AND actor_name = ?2 AND actor_id = ?3 AND task_id = ?4",
                params![actor.project_id, actor.actor_name, actor.actor_id, id],
            )?;
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl DueStore<ClaimedTask> for SqliteTaskStore {
    async fn claim_due(
        &self,
        now_ms: i64,
        expired_before_ms: i64,
        limit: usize,
    ) -> Result<Vec<ClaimedTask>> {
        let limit = i64::try_from(limit).context("task batch size overflow")?;
        self.run(move |connection| {
            connection
                .prepare(
                    "UPDATE tasks SET queued_at_ms = ?1
                     WHERE rowid IN (
                        SELECT rowid FROM tasks
                        WHERE run_at_ms <= ?1
                          AND (queued_at_ms IS NULL OR queued_at_ms <= ?2)
                        ORDER BY run_at_ms
                        LIMIT ?3
                     )
                     RETURNING project_id, actor_name, actor_id, task_id, method, args,
                               retry_count",
                )?
                .query_map(params![now_ms, expired_before_ms, limit], |row| {
                    Ok((
                        ActorKey {
                            project_id: row.get(0)?,
                            actor_name: row.get(1)?,
                            actor_id: row.get(2)?,
                        },
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, u32>(6)?,
                    ))
                })?
                .map(|row| {
                    let (actor, id, method, args, retry_count) = row?;
                    claimed(actor, id, method, &args, retry_count)
                })
                .collect()
        })
        .await
    }

    async fn finish(&self, task: &ClaimedTask) -> Result<()> {
        self.cancel(&task.actor, &task.id).await
    }

    async fn retry(&self, task: &ClaimedTask, at_ms: i64) -> Result<()> {
        let (actor, id) = (task.actor.clone(), task.id.clone());
        self.run(move |connection| {
            connection.execute(
                "UPDATE tasks
                 SET run_at_ms = ?5, queued_at_ms = NULL, retry_count = retry_count + 1
                 WHERE project_id = ?1 AND actor_name = ?2 AND actor_id = ?3 AND task_id = ?4",
                params![
                    actor.project_id,
                    actor.actor_name,
                    actor.actor_id,
                    id,
                    at_ms
                ],
            )?;
            Ok(())
        })
        .await
    }
}

#[derive(Default)]
pub(super) struct MemoryTaskStore {
    tasks: Mutex<HashMap<(ActorKey, String), MemoryTask>>,
}

struct MemoryTask {
    method: String,
    args: ActorArgs,
    run_at_ms: i64,
    queued_at_ms: Option<i64>,
    retry_count: u32,
}

#[async_trait]
impl TaskStore for MemoryTaskStore {
    async fn add(&self, actor: &ActorKey, task: &BackgroundTask, run_at_ms: i64) -> Result<()> {
        let mut tasks = self.tasks.lock().unwrap();
        let pending = tasks.keys().filter(|(owner, _)| owner == actor).count();
        ensure_added(pending < MAX_PENDING)?;
        tasks.insert(
            (actor.clone(), task.id.clone()),
            MemoryTask {
                method: task.method.clone(),
                args: task.args.clone(),
                run_at_ms,
                queued_at_ms: None,
                retry_count: 0,
            },
        );
        Ok(())
    }

    async fn cancel(&self, actor: &ActorKey, id: &str) -> Result<()> {
        self.tasks
            .lock()
            .unwrap()
            .remove(&(actor.clone(), id.to_owned()));
        Ok(())
    }
}

#[async_trait]
impl DueStore<ClaimedTask> for MemoryTaskStore {
    async fn claim_due(
        &self,
        now_ms: i64,
        expired_before_ms: i64,
        limit: usize,
    ) -> Result<Vec<ClaimedTask>> {
        let mut tasks = self.tasks.lock().unwrap();
        let mut due = tasks
            .iter_mut()
            .filter(|(_, task)| {
                task.run_at_ms <= now_ms
                    && task
                        .queued_at_ms
                        .is_none_or(|queued_at_ms| queued_at_ms <= expired_before_ms)
            })
            .collect::<Vec<_>>();
        due.sort_by_key(|(_, task)| task.run_at_ms);
        Ok(due
            .into_iter()
            .take(limit)
            .map(|((actor, id), task)| {
                task.queued_at_ms = Some(now_ms);
                ClaimedTask {
                    actor: actor.clone(),
                    id: id.clone(),
                    method: task.method.clone(),
                    args: task.args.clone(),
                    retry_count: task.retry_count,
                }
            })
            .collect())
    }

    async fn finish(&self, task: &ClaimedTask) -> Result<()> {
        self.cancel(&task.actor, &task.id).await
    }

    async fn retry(&self, task: &ClaimedTask, at_ms: i64) -> Result<()> {
        if let Some(current) = self
            .tasks
            .lock()
            .unwrap()
            .get_mut(&(task.actor.clone(), task.id.clone()))
        {
            current.run_at_ms = at_ms;
            current.queued_at_ms = None;
            current.retry_count += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/control_plane/tasks.rs"]
mod tests;
