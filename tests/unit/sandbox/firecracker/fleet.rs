use super::*;

fn agent(node: &str, memory_mib: u64, used_mib: u64) -> Inventory {
    Inventory {
        node: node.into(),
        memory_mib,
        used_mib,
        vms: Vec::new(),
        draining: false,
    }
}

#[test]
fn a_draining_or_leaving_agent_gets_no_vm_but_stays_in_the_fleet() {
    let draining = Inventory {
        draining: true,
        ..agent("node-a", 1000, 0)
    };
    let agents = HashMap::from([
        ("a:7200".to_owned(), draining),
        ("b:7200".to_owned(), agent("node-b", 1000, 0).leaving(true)),
        (
            "c:7200".to_owned(),
            agent("node-c", 1000, 900).leaving(false),
        ),
    ]);
    assert_eq!(order(&agents, Some("node-a"), 100), ["c:7200"]);
    assert_eq!(agents.len(), 3);
}

#[test]
fn the_actors_last_node_comes_first_when_it_has_room() {
    let agents = HashMap::from([
        ("a:7200".to_owned(), agent("node-a", 1000, 900)),
        ("b:7200".to_owned(), agent("node-b", 1000, 0)),
    ]);
    assert_eq!(order(&agents, Some("node-a"), 100), ["a:7200", "b:7200"]);
}

#[test]
fn full_agents_are_skipped_and_the_emptiest_leads() {
    let agents = HashMap::from([
        ("a:7200".to_owned(), agent("node-a", 1000, 950)),
        ("b:7200".to_owned(), agent("node-b", 1000, 500)),
        ("c:7200".to_owned(), agent("node-c", 1000, 100)),
    ]);
    assert_eq!(order(&agents, Some("node-a"), 384), ["c:7200", "b:7200"]);
}

fn vm(agent: &str, name: &str) -> SpareHandle {
    SpareHandle {
        node: String::new(),
        name: name.into(),
        resource_id: format!("{agent}/{name}"),
        route: String::new(),
        canonical_region: String::new(),
        control_route: String::new(),
        control_token: String::new(),
    }
}

#[test]
fn only_a_vm_missing_from_its_agents_inventory_stopped() -> Result<()> {
    let spares = [
        vm("a:7200", "do-actor-live"),
        vm("a:7200", "do-actor-dead"),
        vm("gone:7200", "do-actor-unknown"),
    ];
    let running = HashMap::from([("a:7200", HashSet::from(["do-actor-live".to_owned()]))]);
    assert_eq!(stopped(&spares, &running)?, ["a:7200/do-actor-dead"]);
    Ok(())
}
