use super::*;

fn config() -> CapacityConfig {
    CapacityConfig {
        node_memory_mib: 1000,
        headroom_mib: 500,
        min_nodes: 1,
        max_nodes: 10,
        interval: Duration::from_secs(10),
    }
}

fn agent(node: &str, used_mib: u64, vms: usize, draining: bool) -> (String, Inventory) {
    (
        format!("{node}:7200"),
        Inventory {
            node: node.into(),
            memory_mib: 1000,
            used_mib,
            vms: (0..vms).map(|vm| format!("vm-{vm}")).collect(),
            draining,
        },
    )
}

#[test]
fn nodes_cover_used_memory_plus_headroom_within_bounds() {
    let agents = HashMap::from([agent("a", 900, 3, false), agent("b", 700, 2, false)]);
    assert_eq!(wanted_nodes(&agents, &config()), 3);
    assert_eq!(wanted_nodes(&HashMap::new(), &config()), 1);
}

#[test]
fn growing_wins_over_any_drain() {
    let agents = HashMap::from([agent("a", 900, 3, true)]);
    assert_eq!(Step::next(&agents, 1, 2), Step::Grow);
}

#[test]
fn shrinking_drains_the_emptiest_node_then_removes_it_once_empty() {
    let agents = HashMap::from([agent("a", 900, 3, false), agent("b", 100, 1, false)]);
    assert_eq!(Step::next(&agents, 2, 1), Step::Drain("b:7200".into()));
    let agents = HashMap::from([agent("a", 900, 3, false), agent("b", 100, 1, true)]);
    assert_eq!(Step::next(&agents, 2, 1), Step::Hold);
    let agents = HashMap::from([agent("a", 900, 3, false), agent("b", 0, 0, true)]);
    assert_eq!(Step::next(&agents, 2, 1), Step::Remove("b".into()));
}
