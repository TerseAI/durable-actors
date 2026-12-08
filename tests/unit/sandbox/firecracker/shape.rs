use super::*;

fn resources(cpu_millis: u32, cpu_limit: Option<u32>, memory_mib: u32) -> ResourceLimits {
    ResourceLimits {
        cpu_millis,
        cpu_limit_millis: cpu_limit,
        memory_mib,
        memory_limit_mib: Some(memory_mib),
    }
}

#[test]
fn the_default_size_fits_one_vcpu_and_its_memory_limit_plus_the_guest() {
    let shape = VmShape::of(&ResourceLimits::default());
    assert_eq!(
        shape,
        VmShape {
            vcpus: 1,
            memory_mib: 384
        }
    );
    assert_eq!(shape.key(), "v1-m384");
}

#[test]
fn cpu_rounds_up_to_whole_vcpus_from_the_limit_when_one_is_set() {
    assert_eq!(VmShape::of(&resources(250, Some(1500), 256)).vcpus, 2);
    assert_eq!(VmShape::of(&resources(2500, None, 256)).vcpus, 3);
}

#[test]
fn memory_rounds_up_to_the_next_step() {
    assert_eq!(VmShape::of(&resources(250, None, 1000)).memory_mib, 1152);
}

#[test]
fn only_an_actor_without_a_cpu_limit_gets_the_nodes_vcpus() {
    let unlimited = resources(250, None, 256);
    assert_eq!(VmShape::of(&unlimited).uncapped(&unlimited, 16).vcpus, 16);
    let limited = resources(250, Some(500), 256);
    assert_eq!(VmShape::of(&limited).uncapped(&limited, 16).vcpus, 1);
}

#[test]
fn the_largest_actors_fit_four_vcpus_and_their_memory_plus_the_guest() {
    let largest = resources(4000, Some(4000), 4096);
    let shape = VmShape::of(&largest).uncapped(&largest, 16);
    assert_eq!(
        shape,
        VmShape {
            vcpus: 4,
            memory_mib: 4224
        }
    );
    assert_eq!(shape.memory_mib % 2, 0, "whole 2 MiB pages");
}

#[test]
fn the_smallest_actors_get_the_nodes_vcpus_and_a_256_mib_vm() {
    let smallest = resources(125, None, 128);
    let shape = VmShape::of(&smallest).uncapped(&smallest, 16);
    assert_eq!(
        shape,
        VmShape {
            vcpus: 16,
            memory_mib: 256
        }
    );
    assert_eq!(executor_memory_max_bytes(&smallest), 128 << 20);
}

#[test]
fn the_executor_cgroup_holds_exactly_the_limit() {
    let limit = 300 * 1024 * 1024;
    assert_eq!(executor_memory_max_bytes(&resources(250, None, 300)), limit);
    let limit_unset = ResourceLimits {
        memory_limit_mib: None,
        ..resources(250, None, 300)
    };
    assert_eq!(executor_memory_max_bytes(&limit_unset), limit);
}
