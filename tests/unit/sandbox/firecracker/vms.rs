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
            digest: "images.sha256".into(),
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
fn standby_vmms_follow_the_node_within_its_cells() {
    use super::super::config::standby_vmms_for;
    assert_eq!(standby_vmms_for(2, 256), 16);
    assert_eq!(standby_vmms_for(8, 256), 32);
    assert_eq!(standby_vmms_for(288, 256), 256);
}

#[tokio::test]
async fn a_budget_is_emptied_when_its_last_lease_drops() {
    let budget = Budget::new(1024);
    let lease = budget.take(512).unwrap();
    assert!(budget.take(768).is_none());
    let emptied = tokio::spawn({
        let budget = budget.clone();
        async move { budget.emptied().await }
    });
    tokio::task::yield_now().await;
    assert!(!emptied.is_finished());
    drop(lease);
    tokio::time::timeout(Duration::from_secs(1), emptied)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(budget.used(), 0);
}

fn of_actor(name: &str) -> CreateVm {
    CreateVm {
        actor: request("actor").actor,
        ..request(name)
    }
}

/// A VM that parks a disk holding `contents` once it exits on its own.
fn stopping(vms: &Arc<Vms>, name: &str, contents: &str) -> Result<()> {
    let reserved = vms
        .reserve(&of_actor(name), vms.size(&Default::default()))
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let slot = {
        let mut state = vms.state.lock().unwrap();
        let vm = state.vm_mut(reserved.id).unwrap();
        vm.furnished = true;
        vm.jail.path(SLOT)
    };
    std::fs::create_dir_all(slot.parent().unwrap())?;
    std::fs::write(slot, contents)?;
    let mut process = tokio::process::Command::new("sh")
        .args(["-c", "sleep 0.1; echo FC_EXIT unmounted"])
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let exit = relay_console(&mut process, name);
    vms.attach(reserved.id, process, exit, Vec::new())
}

fn starting(vms: &Arc<Vms>, name: &str, awaits_disk: bool) -> Result<u64> {
    let reserved = vms
        .reserve(&of_actor(name), vms.size(&Default::default()))
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let mut state = vms.state.lock().unwrap();
    let vm = state.vm_mut(reserved.id).unwrap();
    vm.furnished = true;
    vm.awaits_disk = awaits_disk;
    Ok(reserved.id)
}

#[tokio::test]
async fn a_vm_awaiting_its_disk_gets_the_one_a_stopping_vm_parks() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let vms = vms(directory.path()).await?;
    let actor = of_actor("").actor;
    stopping(&vms, "do-actor-old", "database")?;
    let new = starting(&vms, "do-actor-new", true)?;

    vms.predecessors_exited(new, &actor).await;
    let parked = vms
        .exclusively(&actor, async { vms.take_parked(new, &actor) })
        .await;

    let parked = parked.context("the old VM's disk was not parked")?;
    assert_eq!(std::fs::read_to_string(parked)?, "database");
    Ok(())
}

#[tokio::test]
async fn a_stopping_vm_parks_nothing_once_a_newer_one_has_its_disk() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let vms = vms(directory.path()).await?;
    let actor = of_actor("").actor;
    stopping(&vms, "do-actor-old", "stale")?;
    let new = starting(&vms, "do-actor-new", false)?;

    vms.predecessors_exited(new, &actor).await;
    let parked = vms
        .exclusively(&actor, async { vms.take_parked(new, &actor) })
        .await;

    assert_eq!(parked, None);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_vm_waits_only_briefly_for_one_that_does_not_stop() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let vms = vms(directory.path()).await?;
    running(&vms, "do-actor-old")?;
    let new = vms
        .reserve(
            &CreateVm {
                actor: request("do-actor-old").actor,
                ..request("do-actor-new")
            },
            vms.size(&Default::default()),
        )
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let started = tokio::time::Instant::now();

    vms.predecessors_exited(new.id, &request("do-actor-old").actor)
        .await;

    assert_eq!(started.elapsed(), PREDECESSOR_WAIT);
    Ok(())
}
