use super::*;

const LIMITS: Limits = Limits {
    min_nodes: 2,
    max_nodes: 24,
};

fn agent(node: &str, used_mib: u64, vms: usize) -> (String, Inventory) {
    (
        format!("{node}:7200"),
        Inventory {
            node: node.into(),
            memory_mib: 1000,
            used_mib,
            vms: (0..vms).map(|vm| format!("vm-{vm}")).collect(),
            draining: false,
            ..Default::default()
        },
    )
}

fn observed<const N: usize>(agents: [(String, Inventory); N], replicas: u32) -> Observed {
    Observed {
        agents: HashMap::from(agents),
        replicas,
        draining: None,
    }
}

fn draining_b<const N: usize>(agents: [(String, Inventory); N], replicas: u32) -> Observed {
    Observed {
        draining: Some("b:7200".into()),
        ..observed(agents, replicas)
    }
}

#[test]
fn doubles_the_nodes_at_three_quarters_used() {
    let fleet = observed([agent("a", 800, 3), agent("b", 700, 3)], 2);
    assert_eq!(fleet.step(LIMITS, Duration::ZERO), Step::Grow(4));
    let fleet = observed([agent("a", 800, 3), agent("b", 600, 3)], 2);
    assert_eq!(fleet.step(LIMITS, Duration::ZERO), Step::Hold);
}

fn reserving(node: &str, used_mib: u64, reserved_cpu_millis: u64) -> (String, Inventory) {
    let (address, inventory) = agent(node, used_mib, 3);
    let inventory = Inventory {
        cpu_millis: 16000,
        reserved_cpu_millis,
        ..inventory
    };
    (address, inventory)
}

#[test]
fn grows_at_three_quarters_of_memory_or_of_reserved_cpu() {
    let cpu = [reserving("a", 100, 12000), reserving("b", 100, 12000)];
    assert_eq!(observed(cpu, 2).step(LIMITS, Duration::ZERO), Step::Grow(4));
    let memory = [reserving("a", 800, 0), reserving("b", 700, 0)];
    assert_eq!(
        observed(memory, 2).step(LIMITS, Duration::ZERO),
        Step::Grow(4)
    );
    let neither = [reserving("a", 700, 11000), reserving("b", 700, 11000)];
    assert_eq!(
        observed(neither, 2).step(LIMITS, Duration::ZERO),
        Step::Hold
    );
}

#[test]
fn keeps_a_node_whose_reserved_cpu_one_fewer_could_not_hold() {
    let quiet = [
        reserving("a", 100, 8000),
        reserving("b", 100, 8000),
        reserving("c", 100, 0),
    ];
    assert!(!observed(quiet, 3).low(LIMITS));
    let idle = [
        reserving("a", 100, 1000),
        reserving("b", 100, 0),
        reserving("c", 100, 0),
    ];
    assert!(observed(idle, 3).low(LIMITS));
}

#[test]
fn does_not_grow_again_while_nodes_boot() {
    let fleet = observed([agent("a", 900, 3), agent("b", 900, 3)], 4);
    assert_eq!(fleet.step(LIMITS, Duration::ZERO), Step::Hold);
    let full = [
        agent("a", 1000, 3),
        agent("b", 1000, 3),
        agent("c", 1000, 3),
    ];
    assert_eq!(
        observed(full, 4).step(LIMITS, Duration::ZERO),
        Step::Grow(7)
    );
}

#[test]
fn keeps_the_nodes_within_the_minimum_and_maximum() {
    let fleet = observed([agent("a", 0, 0)], 1);
    assert_eq!(fleet.step(LIMITS, Duration::ZERO), Step::Grow(2));
    assert_eq!(observed([], 0).step(LIMITS, Duration::ZERO), Step::Grow(2));
    let limits = Limits {
        min_nodes: 2,
        max_nodes: 3,
    };
    let fleet = observed([agent("a", 900, 3), agent("b", 900, 3)], 2);
    assert_eq!(fleet.step(limits, Duration::ZERO), Step::Grow(3));
    let full = [agent("a", 900, 3), agent("b", 900, 3), agent("c", 900, 3)];
    assert_eq!(observed(full, 3).step(limits, Duration::ZERO), Step::Hold);
    assert!(!observed([agent("a", 0, 0), agent("b", 0, 0)], 2).low(LIMITS));
}

#[test]
fn drains_the_emptiest_node_only_after_the_low_period() {
    let quiet = [agent("a", 400, 2), agent("b", 100, 1), agent("c", 150, 1)];
    let fleet = observed(quiet, 3);
    assert!(fleet.low(LIMITS));
    assert_eq!(fleet.step(LIMITS, LOW_PERIOD - INTERVAL), Step::Hold);
    assert_eq!(fleet.step(LIMITS, LOW_PERIOD), Step::Drain("b:7200".into()));
    let busier = [agent("a", 400, 2), agent("b", 200, 1), agent("c", 150, 1)];
    assert!(!observed(busier, 3).low(LIMITS));
}

#[test]
fn removes_the_drained_node_once_when_it_is_empty() {
    let busy = [agent("a", 400, 2), agent("b", 100, 1), agent("c", 150, 1)];
    assert_eq!(draining_b(busy, 3).step(LIMITS, LOW_PERIOD), Step::Hold);
    let empty = || [agent("a", 400, 2), agent("b", 0, 0), agent("c", 150, 1)];
    let removed = Step::Remove {
        node: "b".into(),
        nodes: 2,
    };
    assert_eq!(draining_b(empty(), 3).step(LIMITS, LOW_PERIOD), removed);
    assert_eq!(draining_b(empty(), 2).step(LIMITS, LOW_PERIOD), Step::Hold);
}

#[test]
fn growing_wins_over_a_drain() {
    let fleet = draining_b([agent("a", 900, 3), agent("b", 0, 0)], 2);
    assert_eq!(fleet.step(LIMITS, LOW_PERIOD), Step::Grow(3));
}
