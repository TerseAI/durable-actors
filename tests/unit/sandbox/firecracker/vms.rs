use super::*;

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

fn config() -> AgentConfig {
    use crate::sandbox::firecracker::agent::config::{GuestSettings, Images};
    AgentConfig {
        bind: "0.0.0.0:7200".into(),
        token: "token".into(),
        node: "node-a".into(),
        pod_ip: "10.0.0.7".into(),
        directory: "/var/lib/fc-agent".into(),
        memory_mib: 16384,
        slots: 4,
        restore_concurrency: 1,
        warm_vmms: 0,
        numa_pin: false,
        huge_pages: false,
        preload_memory: false,
        uncapped_vcpus: 1,
        ready_timeout: Duration::from_secs(1),
        drain_deadline: Duration::from_secs(900),
        parked_retention: Duration::from_secs(1),
        parked_disk_share: 0.8,
        default_resources: Default::default(),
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
