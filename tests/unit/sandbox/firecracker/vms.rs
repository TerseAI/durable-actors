use super::*;

#[test]
fn a_host_failure_that_unmounted_parks_and_is_reported() {
    assert_eq!(
        classify(false, Some("failed:1 unmounted"), false),
        Exit::Failed
    );
    assert_eq!(
        classify(false, Some("failed:-9 unmounted"), false),
        Exit::Failed
    );
}

#[test]
fn a_host_failure_that_did_not_unmount_was_killed() {
    assert_eq!(
        classify(false, Some("failed:1"), false),
        Exit::Killed(KillReason::Killed)
    );
}

#[test]
fn running_out_of_memory_in_the_guest_or_on_the_node_is_a_kill() {
    assert_eq!(
        classify(false, Some("out_of_memory unmounted"), false),
        Exit::Killed(KillReason::OutOfMemory)
    );
    assert_eq!(
        classify(false, None, true),
        Exit::Killed(KillReason::OutOfMemory)
    );
}

#[test]
fn a_retired_vm_is_no_kill_even_if_it_ran_out_of_memory() {
    assert_eq!(classify(true, None, true), Exit::Retired);
}

#[test]
fn a_retired_vm_whose_host_stopped_parks_its_database() {
    assert_eq!(
        classify(true, Some("failed:-15 unmounted"), false),
        Exit::Unmounted
    );
    assert_eq!(classify(true, Some("failed:1"), false), Exit::Retired);
}

fn config(directory: &std::path::Path) -> SandboxdConfig {
    use super::super::config::{GuestSettings, Images};
    SandboxdConfig {
        bind: "0.0.0.0:7200".into(),
        control_plane_account: "system:serviceaccount:actors:control-plane".into(),
        node: "node-a".into(),
        pod_ip: "10.0.0.7".into(),
        directory: directory.into(),
        memory_mib: 16384,
        cpu_millis: 16000,
        cells: 4,
        restore_concurrency: 1,
        standby_vmms: 0,
        huge_pages: false,
        uncapped_vcpus: 1,
        ready_timeout: Duration::from_secs(1),
        drain_deadline: Duration::from_secs(900),
        parked_retention: Duration::from_secs(1),
        parked_disk_share: 0.8,
        min_free_disk_share: 0.0,
        base_bucket: None,
        snapshot_bucket: None,
        default_resources: Default::default(),
        images: Images {
            firecracker: "firecracker".into(),
            jailer: "jailer".into(),
            kernel: "vmlinux".into(),
            rootfs: "rootfs.ext4".into(),
            netns_script: "netns.sh".into(),
        },
        guest: GuestSettings {
            dns: "169.254.169.254".into(),
            control_plane_url: "http://10.0.0.2:7100".into(),
            otlp_endpoint: None,
            code_cache_url: None,
            boot_args_extra: None,
        },
        telemetry: None,
    }
}

fn request(name: &str) -> CreateVm {
    CreateVm {
        name: name.into(),
        actor: ActorKey {
            project_id: "project".into(),
            actor_name: "Counter".into(),
            actor_id: name.into(),
        },
        resources: Default::default(),
        reserve_cpu: false,
        code: None,
        secrets: Default::default(),
        secret_refs: Vec::new(),
    }
}

async fn vms(directory: &std::path::Path) -> Result<Arc<Vms>> {
    let telemetry = Telemetry::connect(None, "node-a").await?;
    let bases = ParkedBases::connect(None, directory.join("bases")).await?;
    Ok(Vms::new(
        Arc::new(config(directory)),
        telemetry,
        bases,
        None,
    ))
}

fn running(vms: &Arc<Vms>, name: &str) -> Result<()> {
    let reserved = vms
        .reserve(&request(name), vms.size(&Default::default()))
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let process = tokio::process::Command::new("sleep")
        .arg("60")
        .kill_on_drop(true)
        .spawn()?;
    vms.attach(reserved.id, process, ExitNote::default(), Vec::new())
}

#[tokio::test]
async fn a_sandboxd_short_of_disk_reports_itself_full() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let config = SandboxdConfig {
        min_free_disk_share: 1.0,
        ..config(directory.path())
    };
    let telemetry = Telemetry::connect(None, "node-a").await?;
    let bases = ParkedBases::connect(None, directory.path().join("bases")).await?;
    let vms = Vms::new(Arc::new(config), telemetry, bases, None);

    assert_eq!(vms.inventory().free_mib(), 0);
    assert!(
        vms.reserve(&request("do-actor-one"), vms.size(&Default::default()))
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn a_draining_sandboxd_starts_no_vm_and_has_no_free_memory() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let vms = vms(directory.path()).await?;
    let size = vms.size(&Default::default());

    vms.start_drain();

    let refused = vms.reserve(&request("do-actor-one"), size).err();
    assert_eq!(
        refused.map(|error| error.to_string()).as_deref(),
        Some("the node is draining")
    );
    assert_eq!(vms.inventory().free_mib(), 0);
    Ok(())
}

async fn reserving(directory: &std::path::Path, cpu_millis: u64) -> Result<Arc<Vms>> {
    let config = SandboxdConfig {
        cpu_millis,
        ..config(directory)
    };
    let telemetry = Telemetry::connect(None, "node-a").await?;
    let bases = ParkedBases::connect(None, directory.join("bases")).await?;
    Ok(Vms::new(Arc::new(config), telemetry, bases, None))
}

fn explicit(name: &str) -> CreateVm {
    CreateVm {
        reserve_cpu: true,
        ..request(name)
    }
}

#[tokio::test]
async fn a_node_reserves_its_vms_cpu_requests_until_they_stop() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let vms = reserving(directory.path(), 500).await?;
    let size = vms.size(&Default::default());
    let first = vms
        .reserve(&explicit("do-actor-one"), size)
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    vms.reserve(&explicit("do-actor-two"), size)
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let refused = vms.reserve(&explicit("do-actor-three"), size).err();
    assert_eq!(
        refused.map(|error| error.to_string()).as_deref(),
        Some("the node's VM CPU is all reserved")
    );
    vms.abandon(first.id).await;
    assert_eq!(vms.inventory().reserved_cpu_millis, 250);
    Ok(())
}

#[tokio::test]
async fn a_default_actor_reserves_no_cpu_on_a_node_whose_cpu_is_all_reserved() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let vms = reserving(directory.path(), 250).await?;
    let size = vms.size(&Default::default());
    vms.reserve(&explicit("do-actor-one"), size)
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    vms.reserve(&request("do-actor-two"), size)
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    assert_eq!(vms.inventory().reserved_cpu_millis, 250);
    Ok(())
}

#[tokio::test]
async fn a_retired_vm_whose_host_cannot_be_asked_to_stop_is_killed_at_once() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let vms = vms(directory.path()).await?;
    running(&vms, "do-actor-one")?;
    let retired = tokio::time::timeout(Duration::from_secs(5), vms.retire("do-actor-one"));
    assert_eq!(retired.await?, Retired::Stopped);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_vm_whose_host_was_asked_to_stop_is_killed_once_its_grace_is_over() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let vms = vms(directory.path()).await?;
    running(&vms, "do-actor-one")?;
    let started = tokio::time::Instant::now();
    let Retiring::Running(signals, Some(_)) = vms.retiring("do-actor-one") else {
        anyhow::bail!("the VM was not asked to stop");
    };

    signals.reaped.cancelled().await;

    assert!(started.elapsed() >= STOP_GRACE);
    Ok(())
}

#[test]
fn a_reconcile_names_each_missing_snapshot_once() {
    let prefixes: Vec<String> = ["a", "b", "a", "c"].map(String::from).into();
    let present = HashSet::from(["b".to_owned()]);
    assert_eq!(missing(&prefixes, &present), [0, 3]);
}

/// A bucket whose reads never finish, counting them.
struct Unanswered(std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl crate::bucket::Bucket for Unanswered {
    async fn get(&self, _: &str) -> Result<Option<crate::bucket::BucketObject>> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::future::pending().await
    }
    async fn range(&self, _: &str, _: u64, _: u64) -> Result<Option<crate::bucket::BucketObject>> {
        Ok(None)
    }
    async fn compare_and_swap(
        &self,
        _: &str,
        _: Option<i64>,
        _: crate::payload::Payload,
    ) -> Result<bool> {
        Ok(false)
    }
    async fn list(&self, _: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn a_start_asks_for_its_deployment_snapshot_once_without_waiting_for_it() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let telemetry = Telemetry::connect(None, "node-a").await?;
    let bases = ParkedBases::connect(None, directory.path().join("bases")).await?;
    let bucket = Arc::new(Unanswered(Default::default()));
    let store = SnapshotStore::new(bucket.clone(), "runtime".into());
    let config = Arc::new(config(directory.path()));
    let vms = Vms::new(config, telemetry, bases, Some(store));
    let size = vms.size(&Default::default());

    vms.fetch(size, "key");
    vms.fetch(size, "key");
    while bucket.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    assert_eq!(bucket.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    Ok(())
}
