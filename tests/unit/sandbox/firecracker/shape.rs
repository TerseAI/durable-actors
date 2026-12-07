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
