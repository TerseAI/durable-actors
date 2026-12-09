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

#[test]
fn sizes_that_share_a_size_snapshot_count_once() {
    let uncapped = |cpu_millis| ResourceLimits {
        cpu_millis,
        ..size(512)
    };
    let deployments = vec![vec![uncapped(250)], vec![uncapped(1000)], vec![size(1024)]];
    let sizes = most_used(deployments);
    assert_eq!(sizes.len(), 2);
    assert_eq!(snapshot(&sizes[0]), snapshot(&uncapped(1000)));
}
