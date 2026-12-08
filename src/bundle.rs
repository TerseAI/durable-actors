#[cfg(test)]
#[path = "../tests/unit/bundle.rs"]
mod tests;
use std::{
    os::unix::fs::PermissionsExt,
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
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::node_cache::NodeCacheClient;

const MAX_CONCURRENT_DOWNLOADS: usize = 4;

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
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BundleFile {
    pub path: String,
    pub object: String,
    pub generation: i64,
    pub sha256: String,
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
        let bucket = format!("projects/_/buckets/{}", self.bucket);
        let hits = AtomicUsize::new(0);
        futures_util::stream::iter(self.files.iter().map(Ok))
            .try_for_each_concurrent(MAX_CONCURRENT_DOWNLOADS, |file| async {
                if file.is_installed(root).await {
                    return Ok(());
                }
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

    /// Names the bundle's contents, whichever objects hold them.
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

    /// Names the bundle as one project's: projects that deploy the same files share nothing.
    pub fn key_in(&self, project_id: &str) -> String {
        let mut hash = Digest::new(&SHA256);
        hash.update(format!("{project_id}\0{}", self.key()).as_bytes());
        URL_SAFE_NO_PAD.encode(hash.finish().as_ref())
    }

    /// Whether `root` already holds every file, as a VM whose code is on a disk mounted there
    /// does.
    pub async fn is_installed(&self, root: &Path) -> bool {
        for file in &self.files {
            if !file.is_installed(root).await {
                return false;
            }
        }
        true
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
            ensure!(
                file.generation > 0
                    && !file.object.is_empty()
                    && URL_SAFE_NO_PAD.decode(&file.sha256)?.len() == 32,
                "invalid artifact identity"
            );
        }
        self.entrypoint()?;
        Ok(())
    }
}

impl BundleFile {
    /// Whether the file is in `root` with the bundle's digest.
    async fn is_installed(&self, root: &Path) -> bool {
        let digest = async {
            let mut file = tokio::fs::File::open(root.join(&self.path)).await?;
            let mut hash = Digest::new(&SHA256);
            let mut chunk = vec![0; 64 << 10];
            loop {
                match file.read(&mut chunk).await? {
                    0 => break,
                    read => hash.update(&chunk[..read]),
                }
            }
            std::io::Result::Ok(URL_SAFE_NO_PAD.encode(hash.finish().as_ref()))
        };
        digest.await.is_ok_and(|digest| digest == self.sha256)
    }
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
    let response = storage
        .read_object(bucket, &file.object)
        .set_generation(file.generation)
        .send()
        .await?;
    let chunks = futures_util::stream::try_unfold(response, |mut response| async {
        match response.next().await {
            Some(chunk) => Ok(Some((chunk?, response))),
            None => anyhow::Ok(None),
        }
    });
    install_file(root, file, chunks).await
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
    let destination = root.join(&artifact.path);
    let parent = destination.parent().context("artifact parent missing")?;
    tokio::fs::create_dir_all(parent).await?;
    let temporary = tempfile::NamedTempFile::new_in(parent)?;
    let mut file = tokio::fs::File::from_std(temporary.reopen()?);
    let mut hash = Digest::new(&SHA256);
    futures_util::pin_mut!(chunks);
    while let Some(chunk) = chunks.try_next().await? {
        hash.update(&chunk);
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    ensure!(
        URL_SAFE_NO_PAD.encode(hash.finish().as_ref()) == artifact.sha256,
        "artifact digest mismatch"
    );
    drop(file);
    // A temporary file is 0600, and a VM's executor runs as another user than the host.
    std::fs::set_permissions(temporary.path(), PermissionsExt::from_mode(0o644))?;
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
    Ok(())
}
