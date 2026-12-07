use super::*;

fn agent(node: &str, memory_mib: u64, used_mib: u64, draining: bool) -> Inventory {
    Inventory {
        node: node.into(),
        memory_mib,
        used_mib,
        vms: Vec::new(),
        draining,
    }
}

#[test]
fn the_actors_last_node_comes_first_when_it_has_room() {
    let agents = HashMap::from([
        ("a:7200".to_owned(), agent("node-a", 1000, 900, false)),
        ("b:7200".to_owned(), agent("node-b", 1000, 0, false)),
    ]);
    assert_eq!(order(&agents, Some("node-a"), 100), ["a:7200", "b:7200"]);
}

#[test]
fn full_or_draining_agents_are_skipped_and_the_emptiest_leads() {
    let agents = HashMap::from([
        ("a:7200".to_owned(), agent("node-a", 1000, 950, false)),
        ("b:7200".to_owned(), agent("node-b", 1000, 500, false)),
        ("c:7200".to_owned(), agent("node-c", 1000, 100, false)),
        ("d:7200".to_owned(), agent("node-d", 1000, 0, true)),
    ]);
    assert_eq!(order(&agents, Some("node-a"), 384), ["c:7200", "b:7200"]);
}
