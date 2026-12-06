use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, Weak},
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result};

use crate::control_plane::NODE_HINT_RETENTION;

const STAGING: &str = "staging";
pub(super) const PARKED: &str = "actors";
const EXPIRE_EVERY: Duration = Duration::from_secs(600);

pub(super) struct DiskStore {
    root: PathBuf,
    index: Arc<Mutex<Index>>,
}

impl DiskStore {
    /// A directory for files in progress, emptied whenever the cache starts.
    pub fn staging(&self) -> PathBuf {
        self.root.join(STAGING)
    }

    pub async fn open(root: PathBuf, capacity_bytes: u64, max_entries: u64) -> Result<Self> {
        let staging = root.join(STAGING);
        if tokio::fs::try_exists(&staging).await? {
            tokio::fs::remove_dir_all(&staging).await?;
        }
        tokio::fs::create_dir_all(&staging).await?;
        let store = Self {
            index: Arc::new(Mutex::new(Index::new(capacity_bytes, max_entries))),
            root,
        };
        for (key, size, used) in store.existing().await? {
            store.track(&key, size, used).await;
        }
        tokio::spawn(expire_parked(
            store.root.clone(),
            Arc::downgrade(&store.index),
        ));
        Ok(store)
    }

    pub async fn get(&self, key: &str) -> Option<(tokio::fs::File, u64)> {
        let size = self.index().touch(key, SystemTime::now())?;
        match tokio::fs::File::open(self.root.join(key)).await {
            Ok(file) => Some((file, size)),
            Err(_) => {
                self.forget(key).await;
                None
            }
        }
    }

    pub fn stage(&self) -> Result<tempfile::NamedTempFile> {
        Ok(tempfile::NamedTempFile::new_in(self.root.join(STAGING))?)
    }

    pub async fn insert(
        &self,
        key: &str,
        staged: tempfile::NamedTempFile,
        size: u64,
    ) -> Result<()> {
        let path = self.root.join(key);
        tokio::fs::create_dir_all(path.parent().context("cache entry has no parent")?).await?;
        staged.persist(&path)?;
        self.track(key, size, SystemTime::now()).await;
        Ok(())
    }

    /// Counts an entry against the capacity as last used at `used`, evicting the least recently
    /// used past it. `SqliteSlots` tracks the directories it manages here; eviction deletes them
    /// whole.
    pub async fn track(&self, key: &str, size: u64, used: SystemTime) {
        let evicted = self.index().insert(key, size, used);
        delete(&self.root, &self.index, evicted).await;
    }

    /// Stops counting an entry, leaving its files to whoever moved them.
    pub async fn forget(&self, key: &str) {
        self.index().remove(key);
    }

    fn index(&self) -> MutexGuard<'_, Index> {
        lock(&self.index)
    }

    /// Files a previous process left, as last used when written.
    async fn existing(&self) -> Result<Vec<(String, u64, SystemTime)>> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            let mut found = Vec::new();
            let others = |entry: &walkdir::DirEntry| {
                entry.depth() != 1
                    || ![STAGING, PARKED].contains(&entry.file_name().to_str().unwrap_or_default())
            };
            for entry in walkdir::WalkDir::new(&root)
                .min_depth(1)
                .into_iter()
                .filter_entry(others)
            {
                let entry = entry?;
                let key = entry.path().strip_prefix(&root)?;
                if entry.file_type().is_file() {
                    let key = key.to_str().context("cache key is not UTF-8")?.to_owned();
                    let metadata = entry.metadata()?;
                    let modified = metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                    found.push((key, metadata.len(), modified));
                }
            }
            anyhow::Ok(found)
        })
        .await?
    }
}

/// Parked databases go when the node hints that send wakes to them do.
async fn expire_parked(root: PathBuf, index: Weak<Mutex<Index>>) {
    let mut every = tokio::time::interval(EXPIRE_EVERY);
    loop {
        every.tick().await;
        let Some(index) = index.upgrade() else {
            return;
        };
        expire(&root, &index, SystemTime::now() - NODE_HINT_RETENTION).await;
    }
}

/// Deletes parked databases last used before `cutoff`.
async fn expire(root: &Path, index: &Arc<Mutex<Index>>, cutoff: SystemTime) {
    let expired = lock(index).expire(&format!("{PARKED}/"), cutoff);
    delete(root, index, expired).await;
}

/// Deletes the files of entries the index dropped, unless one came back meanwhile.
async fn delete(root: &Path, index: &Arc<Mutex<Index>>, keys: Vec<Arc<str>>) {
    if keys.is_empty() {
        return;
    }
    let (root, index) = (root.to_owned(), index.clone());
    let _ = tokio::task::spawn_blocking(move || {
        for key in keys {
            if lock(&index).contains(&key) {
                continue;
            }
            let path = root.join(&*key);
            let _ = if key.starts_with(PARKED) {
                std::fs::remove_dir_all(path)
            } else {
                std::fs::remove_file(path)
            };
        }
    })
    .await;
}

fn lock(index: &Mutex<Index>) -> MutexGuard<'_, Index> {
    index
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Entries by last use, oldest evicted first. It takes the time an entry was last used, which
/// moka cannot, so a database handed over from another node or found on restart keeps its age.
struct Index {
    entries: HashMap<Arc<str>, Entry>,
    by_use: BTreeSet<(SystemTime, Arc<str>)>,
    weight: u64,
    capacity: u64,
    /// Every entry costs index memory, so small ones are weighed as a share of the capacity.
    min_weight: u64,
}

struct Entry {
    size: u64,
    used: SystemTime,
}

impl Index {
    fn new(capacity: u64, max_entries: u64) -> Self {
        Self {
            entries: HashMap::new(),
            by_use: BTreeSet::new(),
            weight: 0,
            capacity,
            min_weight: capacity.div_ceil(max_entries.max(1)),
        }
    }

    /// Adds or replaces an entry and returns those evicted to fit it, which may include it.
    fn insert(&mut self, key: &str, size: u64, used: SystemTime) -> Vec<Arc<str>> {
        self.remove(key);
        let key: Arc<str> = key.into();
        self.weight += self.weigh(size);
        self.by_use.insert((used, key.clone()));
        self.entries.insert(key, Entry { size, used });
        let mut evicted = Vec::new();
        while self.weight > self.capacity
            && let Some((_, oldest)) = self.by_use.first().cloned()
        {
            self.remove(&oldest);
            evicted.push(oldest);
        }
        evicted
    }

    fn touch(&mut self, key: &str, now: SystemTime) -> Option<u64> {
        let (key, entry) = self.entries.get_key_value(key)?;
        let (key, size, used) = (key.clone(), entry.size, entry.used);
        self.by_use.remove(&(used, key.clone()));
        self.by_use.insert((now, key.clone()));
        self.entries.insert(key, Entry { size, used: now });
        Some(size)
    }

    fn remove(&mut self, key: &str) {
        if let Some((key, entry)) = self.entries.remove_entry(key) {
            self.by_use.remove(&(entry.used, key));
            self.weight -= self.weigh(entry.size);
        }
    }

    fn contains(&self, key: &str) -> bool {
        self.entries.contains_key(key)
    }

    fn expire(&mut self, prefix: &str, cutoff: SystemTime) -> Vec<Arc<str>> {
        let expired: Vec<Arc<str>> = self
            .by_use
            .iter()
            .take_while(|(used, _)| *used < cutoff)
            .filter(|(_, key)| key.starts_with(prefix))
            .map(|(_, key)| key.clone())
            .collect();
        for key in &expired {
            self.remove(key);
        }
        expired
    }

    fn weigh(&self, size: u64) -> u64 {
        size.max(self.min_weight)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/node_cache/store.rs"]
mod tests;
