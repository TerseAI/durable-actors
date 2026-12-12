use super::*;

fn size(memory_mib: u32) -> VmSize {
    VmSize {
        vcpus: 1,
        memory_mib,
    }
}

fn obtained(cache: &mut Cache, root: &Path, memory_mib: u32) -> Arc<OnceCell<PathBuf>> {
    let directory = root.join(size(memory_mib).key());
    std::fs::create_dir_all(&directory).unwrap();
    let cell = cache.used(size(memory_mib));
    cell.set(directory).unwrap();
    cell
}

#[test]
fn the_least_recently_used_size_is_evicted_but_never_a_pinned_one() {
    let root = tempfile::tempdir().unwrap();
    let mut cache = Cache::new(HashSet::from([size(384)]));
    obtained(&mut cache, root.path(), 384);
    let kept = obtained(&mut cache, root.path(), 640);
    obtained(&mut cache, root.path(), 1152);
    cache.used(size(640));
    obtained(&mut cache, root.path(), 2176);

    let evicted = cache.evict(2);

    assert_eq!(evicted.len(), 1);
    assert!(!root.path().join("v1-m1152").exists());
    assert!(cache.current(size(640), &kept).is_some());
    assert!(cache.sizes.contains_key(&size(384)));
    assert!(!cache.sizes.contains_key(&size(1152)));
}

#[test]
fn a_size_still_being_obtained_is_not_evicted() {
    let root = tempfile::tempdir().unwrap();
    let mut cache = Cache::new(HashSet::new());
    cache.used(size(256));
    obtained(&mut cache, root.path(), 640);

    assert!(cache.evict(0).len() == 1);
    assert!(cache.sizes.contains_key(&size(256)));
}

#[test]
fn an_evicted_size_is_obtained_anew() {
    let root = tempfile::tempdir().unwrap();
    let mut cache = Cache::new(HashSet::new());
    let first = obtained(&mut cache, root.path(), 640);
    cache.evict(0);

    assert!(cache.current(size(640), &first).is_none());
    assert!(!cache.used(size(640)).initialized());
}
