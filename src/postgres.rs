use std::{str::FromStr, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use deadpool_postgres::{Manager, Pool, Runtime};
use futures_util::future::join_all;
use native_tls::TlsConnector;
use postgres_native_tls::MakeTlsConnector;
use tokio_postgres::{Config, NoTls, Row, config::SslMode, types::ToSql};

mod embedded {
    use refinery::embed_migrations;
    embed_migrations!("migrations");
}

#[cfg(test)]
#[path = "../tests/support/postgres.rs"]
pub(crate) mod testing;

pub(crate) const DEFAULT_MAX_CONNECTIONS: usize = 8;

#[derive(Clone)]
pub(crate) struct PostgresDatabase {
    pool: Pool,
    initialized: Arc<tokio::sync::OnceCell<()>>,
}

impl PostgresDatabase {
    pub(crate) async fn connection(&self) -> Result<deadpool_postgres::Object> {
        self.initialize().await?;
        self.pool
            .get()
            .await
            .context("acquire PostgreSQL connection")
    }

    /// Opens every connection the pool may hold, in the background: a burst that finds the pool
    /// empty waits for each connection to be set up.
    pub(crate) fn warm(&self) {
        let database = self.clone();
        tokio::spawn(async move {
            let failed = database.open_all().await;
            if failed > 0 {
                tracing::warn!(
                    event = "postgres_pool_warm_failed",
                    failed,
                    "PostgreSQL pool not fully opened"
                );
            }
        });
    }

    async fn open_all(&self) -> usize {
        let size = self.pool.status().max_size;
        join_all((0..size).map(|_| self.connection()))
            .await
            .iter()
            .filter(|connection| connection.is_err())
            .count()
    }

    #[cfg(test)]
    pub(crate) async fn connect(url: &str) -> Result<Self> {
        let database = Self::lazy(url)?;
        database.initialize().await?;
        Ok(database)
    }

    #[cfg(test)]
    pub(crate) fn lazy(url: &str) -> Result<Self> {
        Self::lazy_with_max_connections(url, DEFAULT_MAX_CONNECTIONS)
    }

    pub(crate) fn lazy_with_max_connections(url: &str, max_connections: usize) -> Result<Self> {
        Ok(Self {
            pool: connection_pool(url, max_connections)?,
            initialized: Arc::new(tokio::sync::OnceCell::new()),
        })
    }

    async fn initialize(&self) -> Result<()> {
        self.initialized
            .get_or_try_init(|| migrate(&self.pool))
            .await?;
        Ok(())
    }

    pub(crate) async fn query_opt(
        &self,
        query: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>> {
        self.initialize().await?;
        let client = self
            .pool
            .get()
            .await
            .context("acquire PostgreSQL connection")?;
        let statement = client.prepare_cached(query).await?;
        Ok(client.query_opt(&statement, params).await?)
    }

    #[cfg(test)]
    pub(crate) async fn query_one(
        &self,
        query: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Row> {
        self.initialize().await?;
        let client = self
            .pool
            .get()
            .await
            .context("acquire PostgreSQL connection")?;
        let statement = client.prepare_cached(query).await?;
        Ok(client.query_one(&statement, params).await?)
    }

    /// Holds a session advisory lock named `name` until the guard drops, or `None` while another
    /// session holds it. The lock's connection leaves the pool, so dropping it ends the session.
    pub(crate) async fn try_advisory_lock(&self, name: &str) -> Result<Option<AdvisoryLock>> {
        let client = deadpool_postgres::Object::take(self.connection().await?);
        let locked: bool = client
            .query_one(
                "SELECT pg_try_advisory_lock(hashtext('durable-actors'), hashtext($1))",
                &[&name],
            )
            .await?
            .get(0);
        Ok(locked.then_some(AdvisoryLock { session: client }))
    }

    pub(crate) async fn query(
        &self,
        query: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>> {
        self.initialize().await?;
        let client = self
            .pool
            .get()
            .await
            .context("acquire PostgreSQL connection")?;
        let statement = client.prepare_cached(query).await?;
        Ok(client.query(&statement, params).await?)
    }

    pub(crate) async fn execute(&self, query: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64> {
        self.initialize().await?;
        let client = self
            .pool
            .get()
            .await
            .context("acquire PostgreSQL connection")?;
        let statement = client.prepare_cached(query).await?;
        Ok(client.execute(&statement, params).await?)
    }
}

pub(crate) struct AdvisoryLock {
    session: deadpool_postgres::ClientWrapper,
}

impl AdvisoryLock {
    /// Whether the session that held the lock ended, which released it.
    pub(crate) fn is_lost(&self) -> bool {
        self.session.is_closed()
    }
}

async fn migrate(pool: &Pool) -> Result<()> {
    let client = pool.get().await.context("connect to PostgreSQL")?;
    // Closing this dedicated session releases the lock even on errors or cancellation.
    let mut client = deadpool_postgres::Object::take(client);
    client
        .query_one(
            "SELECT pg_advisory_lock(hashtext('durable-actors'), hashtext('schema-migrations'))",
            &[],
        )
        .await
        .context("lock durable-actors PostgreSQL migrations")?;
    embedded::migrations::runner()
        .run_async(&mut *client)
        .await
        .context("run durable-actors PostgreSQL migrations")?;
    Ok(())
}

fn connection_pool(url: &str, max_connections: usize) -> Result<Pool> {
    let config = Config::from_str(url).context("parse PostgreSQL connection URL")?;
    let manager = match config.get_ssl_mode() {
        SslMode::Disable => Manager::new(config, NoTls),
        _ => {
            let connector = TlsConnector::builder()
                .build()
                .context("build PostgreSQL TLS connector")?;
            Manager::new(config, MakeTlsConnector::new(connector))
        }
    };
    Ok(Pool::builder(manager)
        .max_size(max_connections)
        .runtime(Runtime::Tokio1)
        .wait_timeout(Some(Duration::from_secs(5)))
        .create_timeout(Some(Duration::from_secs(5)))
        .build()?)
}

#[cfg(test)]
#[path = "../tests/unit/postgres.rs"]
mod tests;
