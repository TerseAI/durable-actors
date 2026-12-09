use super::*;

fn size(memory_mib: u32) -> ResourceLimits {
    ResourceLimits {
        memory_mib,
        memory_limit_mib: Some(memory_mib),
        ..Default::default()
    }
}

#[test]
fn a_sandboxd_is_asked_for_a_bounded_number_of_sizes_those_most_used_first() {
    let deployments = vec![
        vec![size(256), size(1024)],
        vec![size(256), size(512)],
        vec![size(256), size(1024)],
    ];
    assert_eq!(most_used(deployments), [size(256), size(1024), size(512)]);
    let many = (0..40).map(|step| vec![size(256 + 128 * step)]).collect();
    assert_eq!(most_used(many).len(), MAX_SIZES_PER_SANDBOXD);
}
