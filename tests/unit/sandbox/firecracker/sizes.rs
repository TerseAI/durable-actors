use super::*;

fn size(memory_mib: u32) -> ResourceLimits {
    ResourceLimits {
        memory_mib,
        memory_limit_mib: Some(memory_mib),
        ..Default::default()
    }
}

#[test]
fn an_agent_is_asked_first_for_the_sizes_most_deployments_use() {
    let deployments = vec![
        vec![size(256), size(1024)],
        vec![size(256), size(512)],
        vec![size(256), size(1024)],
    ];
    assert_eq!(most_used(deployments), [size(256), size(1024), size(512)]);
}

#[test]
fn an_agent_is_asked_for_a_bounded_number_of_sizes() {
    let many = |offset: u32| {
        (0..20)
            .map(|step| size(256 + 128 * (offset + step)))
            .collect()
    };
    let deployments = vec![many(0), many(20)];
    let sizes = most_used(deployments);
    assert_eq!(sizes.len(), 2 * MAX_SIZES_PER_DEPLOYMENT);
    assert!(sizes.len() <= MAX_SIZES_PER_AGENT);
}
