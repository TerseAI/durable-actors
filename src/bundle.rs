#[cfg(test)]
#[path = "../tests/unit/bundle.rs"]
mod tests;
use std::{
    path::{Component, Path},
    sync::atomic::{AtomicUsize, Ordering},
};

use anyhow::{Context, Result, ensure};
use aws_lc_rs::digest::{Context as Digest, SHA256};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use google_cloud_storage::client::Storage;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

use crate::node_cache::NodeCacheClient;

const MAX_CONCURRENT_DOWNLOADS: usize = 4;
pub(crate) const MARKER: &str = ".durable-actors-bundle";
/// Where a deployment disk holds the project's image.
pub(crate) const ENVIRONMENT: &str = ".environment";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ActorRuntime {
    Typescript,
    Python,
}

impl ActorRuntime {
    pub(crate) fn from_entrypoint(entrypoint: &str) -> Result<Self> {
        if entrypoint.ends_with(".mjs") {
            Ok(Self::Typescript)
        } else if entrypoint.ends_with(".pyz") {
            Ok(Self::Python)
        } else {
            anyhow::bail!("actor entrypoint must be a compiled .mjs or .pyz artifact")
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ActorBundle {
    pub bucket: String,
    pub files: Vec<BundleFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<DeploymentDisk>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BundleFile {
    pub path: String,
    pub object: String,
    pub generation: i64,
    pub sha256: String,
}

/// A squashfs built at deploy time: the files, compiled, with the [`MARKER`], and the project's
/// image under [`ENVIRONMENT`] when it has one.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeploymentDisk {
    pub bucket: String,
    pub object: String,
    pub generation: i64,
    pub sha256: String,
}

impl DeploymentDisk {
    pub async fn download_to(&self, destination: &Path, storage: &Storage) -> Result<()> {
        let bucket = format!("projects/_/buckets/{}", self.bucket);
        let chunks = read(storage, &bucket, &self.object, self.generation).await?;
        write_verified(destination, &self.sha256, chunks).await
    }

    fn validate(&self) -> Result<()> {
        crate::storage::validate_bucket(&self.bucket)?;
        validate_identity(&self.object, self.generation, &self.sha256)
    }
}

impl ActorBundle {
    pub fn encode(&self) -> Result<String> {
        self.validate()?;
        Ok(format!(
            "gcs:{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(self)?)
        ))
    }

    pub fn decode(encoded: &str) -> Result<Self> {
        let value: Self = serde_json::from_slice(
            &URL_SAFE_NO_PAD.decode(
                encoded
                    .strip_prefix("gcs:")
                    .context("GCS artifact reference required")?,
            )?,
        )?;
        value.validate()?;
        Ok(value)
    }

    pub async fn install(
        &self,
        root: &Path,
        storage: &Storage,
        cache: Option<&NodeCacheClient>,
    ) -> Result<usize> {
        self.validate()?;
        if self.installed_in(root).await {
            return Ok(0);
        }
        let bucket = format!("projects/_/buckets/{}", self.bucket);
        let hits = AtomicUsize::new(0);
        futures_util::stream::iter(self.files.iter().map(Ok))
            .try_for_each_concurrent(MAX_CONCURRENT_DOWNLOADS, |file| async {
                let cached = match cache {
                    Some(cache) => install_cached(root, file, cache).await,
                    None => Cached::Unreachable,
                };
                if cached == Cached::Installed {
                    hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                download(root, file, storage, &bucket).await?;
                if let (Some(cache), Cached::Missing) = (cache, cached) {
                    fill_cache(cache.clone(), file.sha256.clone(), root.join(&file.path));
                }
                anyhow::Ok(())
            })
            .await?;
        Ok(hits.into_inner())
    }

    pub fn key(&self) -> String {
        let mut files: Vec<_> = self
            .files
            .iter()
            .map(|file| (&file.path, &file.sha256))
            .collect();
        files.sort();
        let mut hash = Digest::new(&SHA256);
        for (path, sha256) in files {
            hash.update(format!("{path}\0{sha256}\n").as_bytes());
        }
        URL_SAFE_NO_PAD.encode(hash.finish().as_ref())
    }

    pub async fn installed_in(&self, root: &Path) -> bool {
        tokio::fs::read_to_string(root.join(MARKER))
            .await
            .is_ok_and(|marked| marked == self.key())
    }

    pub fn entrypoint(&self) -> Result<&str> {
        let names: Vec<_> = self
            .files
            .iter()
            .filter(|file| matches!(file.path.as_str(), "actors.mjs" | "actors.pyz"))
            .collect();
        ensure!(
            names.len() == 1,
            "actor artifact requires exactly one compiled entrypoint"
        );
        Ok(&names[0].path)
    }

    fn validate(&self) -> Result<()> {
        crate::storage::validate_bucket(&self.bucket)?;
        let mut paths = std::collections::HashSet::new();
        for file in &self.files {
            validate_path(&file.path)?;
            ensure!(paths.insert(&file.path), "duplicate artifact path");
            validate_identity(&file.object, file.generation, &file.sha256)?;
        }
        if let Some(disk) = &self.disk {
            disk.validate()?;
        }
        self.entrypoint()?;
        Ok(())
    }
}

fn validate_identity(object: &str, generation: i64, sha256: &str) -> Result<()> {
    ensure!(
        generation > 0 && !object.is_empty() && URL_SAFE_NO_PAD.decode(sha256)?.len() == 32,
        "invalid artifact identity"
    );
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Cached {
    Installed,
    Missing,
    Unreachable,
}

async fn install_cached(root: &Path, file: &BundleFile, cache: &NodeCacheClient) -> Cached {
    let installed = async {
        let Some(chunks) = cache.code(&file.sha256).await? else {
            return Ok(Cached::Missing);
        };
        install_file(root, file, chunks).await?;
        anyhow::Ok(Cached::Installed)
    };
    installed.await.unwrap_or_else(|error| {
        tracing::warn!(error = %format!("{error:#}"), path = %file.path, "node cache read failed");
        let unreachable = error
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_connect);
        if unreachable {
            Cached::Unreachable
        } else {
            Cached::Missing
        }
    })
}

async fn download(root: &Path, file: &BundleFile, storage: &Storage, bucket: &str) -> Result<()> {
    let chunks = read(storage, bucket, &file.object, file.generation).await?;
    install_file(root, file, chunks).await
}

async fn read(
    storage: &Storage,
    bucket: &str,
    object: &str,
    generation: i64,
) -> Result<impl Stream<Item = Result<Bytes>>> {
    let response = storage
        .read_object(bucket, object)
        .set_generation(generation)
        .send()
        .await?;
    Ok(futures_util::stream::try_unfold(
        response,
        |mut response| async {
            match response.next().await {
                Some(chunk) => Ok(Some((chunk?, response))),
                None => anyhow::Ok(None),
            }
        },
    ))
}

fn fill_cache(cache: NodeCacheClient, digest: String, path: std::path::PathBuf) {
    tokio::spawn(async move {
        if let Err(error) = cache.store_code(&digest, &path).await {
            tracing::warn!(error = %format!("{error:#}"), "node cache fill failed");
        }
    });
}

async fn install_file(
    root: &Path,
    artifact: &BundleFile,
    chunks: impl Stream<Item = Result<Bytes>>,
) -> Result<()> {
    validate_path(&artifact.path)?;
    write_verified(&root.join(&artifact.path), &artifact.sha256, chunks).await
}

async fn write_verified(
    destination: &Path,
    sha256: &str,
    chunks: impl Stream<Item = Result<Bytes>>,
) -> Result<()> {
    let parent = destination.parent().context("artifact parent missing")?;
    tokio::fs::create_dir_all(parent).await?;
    // The executor runs as another user.
    let temporary = tempfile::Builder::new()
        .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o644))
        .tempfile_in(parent)?;
    let mut file = tokio::fs::File::from_std(temporary.reopen()?);
    let mut hash = Digest::new(&SHA256);
    futures_util::pin_mut!(chunks);
    while let Some(chunk) = chunks.try_next().await? {
        hash.update(&chunk);
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    ensure!(
        URL_SAFE_NO_PAD.encode(hash.finish().as_ref()) == sha256,
        "artifact digest mismatch"
    );
    drop(file);
    temporary.persist(destination)?;
    Ok(())
}

pub(crate) fn validate_path(path: &str) -> Result<()> {
    ensure!(
        !path.is_empty()
            && Path::new(path)
                .components()
                .all(|part| matches!(part, Component::Normal(_))),
        "artifact path must stay inside the customer directory"
    );
    ensure!(path != MARKER, "artifact path {MARKER} is reserved");
    ensure!(
        !path.starts_with(ENVIRONMENT),
        "artifact paths starting with {ENVIRONMENT} are reserved"
    );
    Ok(())
}
