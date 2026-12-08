use super::*;
use crate::sandbox::firecracker::agent::config::GuestPages;

#[test]
fn a_clean_idle_exit_parks_the_database() {
    assert_eq!(
        classify(false, Some("idle unmounted"), false),
        Exit::Unmounted
    );
}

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
fn a_vm_that_stopped_without_its_init_saying_why_was_killed() {
    assert_eq!(
        classify(false, None, false),
        Exit::Killed(KillReason::Killed)
    );
}

#[test]
fn a_retired_vm_is_no_kill_even_if_it_ran_out_of_memory() {
    assert_eq!(classify(true, None, true), Exit::Retired);
}

#[test]
fn a_retired_vm_whose_host_stopped_parks_the_database() {
    assert_eq!(
        classify(true, Some("idle unmounted"), false),
        Exit::Unmounted
    );
    assert_eq!(
        classify(true, Some("failed:-15 unmounted"), false),
        Exit::Unmounted
    );
    assert_eq!(classify(true, Some("failed:1"), false), Exit::Retired);
}

#[test]
fn a_vm_killed_for_the_nodes_memory_did_not_run_out_of_its_own() {
    assert_eq!(
        exit_of(Some(Stop::Starved), false, Some("out_of_memory"), true),
        Exit::Killed(KillReason::Evicted)
    );
    assert_eq!(
        exit_of(Some(Stop::Unserved), false, None, false),
        Exit::Killed(KillReason::Killed)
    );
    assert_eq!(
        exit_of(Some(Stop::Starved), true, None, false),
        Exit::Retired
    );
    assert_eq!(
        exit_of(None, false, Some("out_of_memory unmounted"), false),
        Exit::Killed(KillReason::OutOfMemory)
    );
}

fn config() -> AgentConfig {
    use crate::sandbox::firecracker::agent::config::{
        CodeQuota, GuestSettings, Images, IoLimits, TicketConfig,
    };
    AgentConfig {
        bind: "0.0.0.0:7200".into(),
        tickets: TicketConfig {
            issuer: "issuer".into(),
            audience: "authority:firecracker-agent".into(),
        },
        identity_token_file: "/var/run/secrets/identity/token".into(),
        node: "node-a".into(),
        pod_ip: "10.0.0.7".into(),
        directory: "/var/lib/fc-agent".into(),
        memory_mib: 16384,
        cpu_millis: 16000,
        slots: 4,
        restore_concurrency: 1,
        warm_vmms: 0,
        numa_pin: false,
        guest_pages: GuestPages::Shared,
        preload_memory: false,
        uncapped_vcpus: 1,
        ready_timeout: Duration::from_secs(1),
        drain_deadline: Duration::from_secs(900),
        parked_retention: Duration::from_secs(1),
        parked_disk_share: 0.8,
        scratch_mib: 10240,
        default_resources: Default::default(),
        code: CodeQuota::from_settings(|_, default| default.into()).unwrap(),
        io: IoLimits::from_settings(|_, default| default.into()).unwrap(),
        images: Images {
            firecracker: "firecracker".into(),
            jailer: "jailer".into(),
            kernel: "vmlinux".into(),
            rootfs: "rootfs.ext4".into(),
            slot: "slot.ext4".into(),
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
        code: None,
        secrets: Default::default(),
    }
}

#[tokio::test]
async fn a_draining_agent_starts_no_vm_and_reports_no_free_memory() -> Result<()> {
    let vms = Vms::new(
        Arc::new(config()),
        Telemetry::connect(None, "node-a").await?,
    );
    let shape = vms.shape(&Default::default());
    assert_eq!(vms.inventory().free_mib(), 16384);

    vms.drain(Some(Duration::ZERO)).await;
    let refused = vms.reserve(&request("do-actor-one"), shape).err();
    assert_eq!(
        refused.map(|error| error.to_string()).as_deref(),
        Some("the node is draining")
    );
    assert!(vms.inventory().draining);
    assert_eq!(vms.inventory().free_mib(), 0);

    vms.undrain();
    assert!(vms.reserve(&request("do-actor-one"), shape).is_ok());
    assert!(vms.inventory().free_mib() > 0);
    Ok(())
}

async fn vms() -> Result<Arc<Vms>> {
    Ok(Vms::new(
        Arc::new(config()),
        Telemetry::connect(None, "node-a").await?,
    ))
}

/// Reserves a VM and gives it a process whose guest never answers.
fn running(vms: &Vms, name: &str) -> Result<u32> {
    let (slot, _) = vms
        .reserve(&request(name), vms.shape(&Default::default()))
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let process = tokio::process::Command::new("sleep")
        .arg("60")
        .kill_on_drop(true)
        .spawn()?;
    vms.attach(name, process, ExitNote::default(), Vec::new())?;
    Ok(slot)
}

async fn exited(vms: &Vms, slot: u32) -> bool {
    let exited = tokio::time::timeout(Duration::from_secs(5), async {
        while vms.runs_retired(slot) {
            tokio::time::sleep(KILL_POLL).await;
        }
    });
    exited.await.is_ok()
}

#[tokio::test]
async fn retiring_a_vm_the_agent_does_not_run_is_unknown() -> Result<()> {
    assert_eq!(vms().await?.retire("do-actor-one").await, Retired::Unknown);
    Ok(())
}

#[tokio::test]
async fn a_retired_vm_that_cannot_be_asked_to_stop_is_killed_at_once() -> Result<()> {
    let vms = vms().await?;
    running(&vms, "do-actor-one")?;
    let retired = tokio::time::timeout(Duration::from_secs(5), vms.retire("do-actor-one"));
    assert_eq!(retired.await?, Retired::Stopped);
    Ok(())
}

#[tokio::test]
async fn a_vm_asked_to_stop_is_killed_once_its_grace_is_over() -> Result<()> {
    let vms = vms().await?;
    let slot = running(&vms, "do-actor-one")?;
    let (_, asked) = vms.retiring("do-actor-one").context("VM missing")?;
    assert!(asked.is_some());

    vms.kill_overdue(Instant::now() + STOP_GRACE - Duration::from_secs(1));
    assert!(vms.runs_retired(slot));

    vms.kill_overdue(Instant::now() + STOP_GRACE);
    assert!(exited(&vms, slot).await);
    Ok(())
}

#[tokio::test]
async fn a_vm_is_asked_to_stop_only_once() -> Result<()> {
    let vms = vms().await?;
    running(&vms, "do-actor-one")?;
    let asked = |vms: &Vms| {
        vms.retiring("do-actor-one")
            .map(|(_, asked)| asked.is_some())
    };
    assert_eq!(asked(&vms), Some(true));
    assert_eq!(asked(&vms), Some(false));
    Ok(())
}

fn memory_of(vms: &Vms, name: &str) -> Result<Arc<GuestMemory>> {
    let state = vms.state.lock().unwrap();
    Ok(state.vms.get(name).context("VM missing")?.memory.clone())
}

#[tokio::test]
async fn a_vm_whose_guest_waits_on_memory_too_long_is_killed() -> Result<()> {
    let vms = vms().await?;
    running(&vms, "do-actor-one")?;
    let memory = memory_of(&vms, "do-actor-one")?;

    vms.kill_unserved();
    assert_eq!(vms.state.lock().unwrap().vms["do-actor-one"].stopped, None);

    memory.give_up(Stop::Starved);
    vms.kill_unserved();
    let stopped = vms.state.lock().unwrap().vms["do-actor-one"].stopped;
    assert_eq!(stopped, Some(Stop::Starved));
    let reaped = tokio::time::timeout(Duration::from_secs(5), async {
        while !vms.inventory().vms.is_empty() {
            vms.reap().await;
            tokio::time::sleep(KILL_POLL).await;
        }
    });
    reaped.await?;
    assert_eq!(vms.inventory().used_mib, 0);
    Ok(())
}

#[tokio::test]
async fn the_inventory_reports_what_each_vm_holds() -> Result<()> {
    let vms = vms().await?;
    running(&vms, "do-actor-one")?;
    running(&vms, "do-actor-two")?;

    memory_of(&vms, "do-actor-one")?.give(6 << 20);
    memory_of(&vms, "do-actor-two")?.give(2 << 20);

    let inventory = vms.inventory();
    assert_eq!(inventory.held_mib, 8);
    assert_eq!(inventory.vm_held_mib["do-actor-one"], 6);
    assert_eq!(inventory.vm_held_mib["do-actor-two"], 2);
    Ok(())
}

#[tokio::test]
async fn a_node_takes_vms_up_to_its_memory_at_their_full_size() -> Result<()> {
    let config = AgentConfig {
        memory_mib: 768,
        ..config()
    };
    let vms = Vms::new(Arc::new(config), Telemetry::connect(None, "node-a").await?);
    running(&vms, "do-actor-one")?;
    running(&vms, "do-actor-two")?;
    let refused = running(&vms, "do-actor-three").err();
    assert_eq!(
        refused.map(|error| error.to_string()).as_deref(),
        Some("the node's VM memory is full")
    );
    assert_eq!(vms.inventory().free_mib(), 0);
    Ok(())
}

#[tokio::test]
async fn a_node_reserves_its_vms_cpu_requests_until_they_stop() -> Result<()> {
    let config = AgentConfig {
        cpu_millis: 500,
        slots: 8,
        ..config()
    };
    let vms = Vms::new(Arc::new(config), Telemetry::connect(None, "node-a").await?);
    let shape = vms.shape(&Default::default());
    for name in ["do-actor-one", "do-actor-two"] {
        vms.reserve(&request(name), shape)
            .map_err(|error| anyhow::anyhow!("{error}"))?;
    }
    let refused = vms.reserve(&request("do-actor-three"), shape).err();
    assert_eq!(
        refused.map(|error| error.to_string()).as_deref(),
        Some("the node's VM CPU is all reserved")
    );
    assert_eq!(vms.inventory().reserved_cpu_millis, 500);

    vms.abandon("do-actor-one").await;
    assert_eq!(vms.inventory().reserved_cpu_millis, 250);
    assert!(vms.reserve(&request("do-actor-three"), shape).is_ok());
    Ok(())
}

#[tokio::test]
async fn templates_are_prepared_once_per_shape_of_the_nodes_own() -> Result<()> {
    let vms = vms().await?;
    let limited = |cpu_limit_millis, memory_mib| ResourceLimits {
        cpu_millis: 125,
        cpu_limit_millis,
        memory_mib,
        memory_limit_mib: Some(memory_mib),
    };
    let shapes = vms.shapes(&[
        limited(None, 128),
        limited(None, 100),
        limited(Some(4000), 4096),
    ]);
    let shape = |vcpus, memory_mib| VmShape { vcpus, memory_mib };
    assert_eq!(shapes, [shape(1, 256), shape(4, 4224)]);
    Ok(())
}

#[tokio::test]
async fn a_build_vm_counts_against_the_nodes_memory_while_it_runs() -> Result<()> {
    let vms = vms().await?;
    let shape = vms.shape(&Default::default());

    let building = vms.reserve_build(shape)?;
    assert_eq!(vms.inventory().used_mib, u64::from(shape.memory_mib));
    drop(building);
    assert_eq!(vms.inventory().used_mib, 0);

    let full = Vms::new(
        Arc::new(AgentConfig {
            memory_mib: u64::from(shape.memory_mib) - 1,
            ..config()
        }),
        Telemetry::connect(None, "node-a").await?,
    );
    assert!(full.reserve_build(shape).is_err());
    Ok(())
}

#[tokio::test]
async fn a_jail_holds_a_snapshots_memory_only_when_its_firecracker_maps_it() -> Result<()> {
    use crate::sandbox::firecracker::agent::templates::Template;
    let root = tempfile::tempdir()?;
    let template = Template::at(root.path());
    for file in [&template.vmstate, &template.memory] {
        std::fs::write(file, b"")?;
    }
    use GuestPages::{Huge, Shared, Small};
    for (guest_pages, mapped) in [(Huge, false), (Small, false), (Shared, true)] {
        let jail = Jail::placeholder(root.path(), &format!("vm-{}", guest_pages.as_str()), 1);
        std::fs::create_dir_all(&jail.root)?;
        let config = AgentConfig {
            guest_pages,
            ..config()
        };

        template.link(&config, &jail).await?;

        assert!(jail.path("vmstate").exists());
        assert_eq!(jail.path("memory").exists(), mapped);
    }
    Ok(())
}

#[tokio::test]
async fn a_node_short_of_disk_takes_no_vm_and_reports_no_free_memory() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut code = config().code;
    code.min_free_disk_share = 0.999_999;
    let config = AgentConfig {
        directory: directory.path().into(),
        code,
        ..config()
    };
    let vms = Vms::new(Arc::new(config), Telemetry::connect(None, "node-a").await?);

    let refused = vms.reserve(&request("do-actor-one"), vms.shape(&Default::default()));
    assert_eq!(
        refused.err().map(|error| error.to_string()).as_deref(),
        Some("the node's disk is nearly full")
    );
    assert!(vms.inventory().disk_short);
    assert_eq!(vms.inventory().free_mib(), 0);
    Ok(())
}

/// Reserves a VM whose jail holds a written scratch disk and an actor's disk, and gives it a
/// process that has exited with init's exit line `exit`, if any. Returns the scratch disk.
async fn stopped_with_scratch(vms: &Vms, name: &str, exit: Option<&str>) -> Result<PathBuf> {
    let (slot, _) = vms
        .reserve(&request(name), vms.shape(&Default::default()))
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let jail = Jail::placeholder(&vms.config.jails(), &jail_id(slot), slot);
    std::fs::create_dir_all(&jail.root)?;
    std::fs::write(jail.path(disks::SCRATCH), b"written by the actor")?;
    std::fs::write(jail.path("slot.img"), b"")?;
    let mut process = tokio::process::Command::new("echo")
        .arg(
            exit.map(|exit| format!("FC_EXIT {exit}"))
                .unwrap_or_default(),
        )
        .stdout(std::process::Stdio::piped())
        .spawn()?;
    let note = relay_console(&mut process, name);
    process.wait().await?;
    let noted = tokio::time::timeout(Duration::from_secs(5), async {
        while exit.is_some() && note.reason().is_none() {
            tokio::time::sleep(KILL_POLL).await;
        }
    });
    noted.await?;
    vms.attach(name, process, note, Vec::new())?;
    Ok(jail.path(disks::SCRATCH))
}

#[tokio::test]
async fn a_vms_scratch_disk_is_deleted_however_it_stops_and_never_parked() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let config = AgentConfig {
        directory: directory.path().into(),
        slots: 8,
        ..config()
    };
    let vms = Vms::new(Arc::new(config), Telemetry::connect(None, "node-a").await?);
    let cases = [
        ("do-actor-idle", Some("idle unmounted")),
        ("do-actor-failed", Some("failed:1 unmounted")),
        ("do-actor-oom", Some("out_of_memory")),
        ("do-actor-killed", None),
    ];
    let mut disks = Vec::new();
    for (name, exit) in cases {
        disks.push(stopped_with_scratch(&vms, name, exit).await?);
    }
    let retired = stopped_with_scratch(&vms, "do-actor-retired", None).await?;
    vms.retiring("do-actor-retired");
    vms.reap().await;
    let abandoned = stopped_with_scratch(&vms, "do-actor-abandoned", None).await?;
    vms.abandon("do-actor-abandoned").await;

    for disk in disks.iter().chain([&retired, &abandoned]) {
        assert!(!disk.exists(), "{} kept", disk.display());
    }
    let parked = vms.parked.take(&request("do-actor-idle").actor);
    let parked = parked.context("the idle actor's disk was not parked")?;
    let kept: Vec<_> = std::fs::read_dir(parked.parent().context("parked disk")?)?
        .map(|file| Ok(file?.file_name()))
        .collect::<Result<_>>()?;
    assert_eq!(kept, ["slot.img"]);
    Ok(())
}
