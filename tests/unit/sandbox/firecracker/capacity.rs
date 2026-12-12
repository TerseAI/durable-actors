use super::*;

const LIMITS: Limits = Limits {
    min_nodes: 2,
    max_nodes: 24,
};

fn sandboxd(node: &str, used_mib: u64, vms: usize) -> (String, Inventory) {
    (
        format!("{node}:7200"),
        Inventory {
            node: node.into(),
            memory_mib: 1000,
            used_mib,
            cpu_millis: 16000,
            vms: (0..vms).map(|vm| format!("vm-{vm}")).collect(),
            ..Default::default()
        },
    )
}

fn observed<const N: usize>(daemons: [(String, Inventory); N], replicas: u32) -> Observed {
    Observed {
        daemons: HashMap::from(daemons),
        replicas,
        draining: None,
        given_up: false,
    }
}

fn draining_b<const N: usize>(daemons: [(String, Inventory); N], replicas: u32) -> Observed {
    Observed {
        draining: Some("b:7200".into()),
        ..observed(daemons, replicas)
    }
}

#[test]
fn does_not_grow_again_while_nodes_boot() {
    let fleet = observed([sandboxd("a", 900, 3), sandboxd("b", 900, 3)], 4);
    assert_eq!(fleet.step(LIMITS, Duration::ZERO), Step::Hold);
    let full = [
        sandboxd("a", 1000, 3),
        sandboxd("b", 1000, 3),
        sandboxd("c", 1000, 3),
    ];
    assert_eq!(
        observed(full, 4).step(LIMITS, Duration::ZERO),
        Step::Grow(7)
    );
}

#[test]
fn keeps_the_nodes_within_the_minimum_and_maximum() {
    let fleet = observed([sandboxd("a", 0, 0)], 1);
    assert_eq!(fleet.step(LIMITS, Duration::ZERO), Step::Grow(2));
    assert_eq!(observed([], 0).step(LIMITS, Duration::ZERO), Step::Grow(2));
    let limits = Limits {
        min_nodes: 2,
        max_nodes: 3,
    };
    let fleet = observed([sandboxd("a", 900, 3), sandboxd("b", 900, 3)], 2);
    assert_eq!(fleet.step(limits, Duration::ZERO), Step::Grow(3));
    let full = [
        sandboxd("a", 900, 3),
        sandboxd("b", 900, 3),
        sandboxd("c", 900, 3),
    ];
    assert_eq!(observed(full, 3).step(limits, Duration::ZERO), Step::Hold);
    assert!(!observed([sandboxd("a", 0, 0), sandboxd("b", 0, 0)], 2).low(LIMITS));
}

#[test]
fn drains_the_emptiest_node_only_after_the_low_period() {
    let quiet = [
        sandboxd("a", 400, 2),
        sandboxd("b", 100, 1),
        sandboxd("c", 150, 1),
    ];
    let fleet = observed(quiet, 3);
    assert!(fleet.low(LIMITS));
    assert_eq!(fleet.step(LIMITS, LOW_PERIOD - INTERVAL), Step::Hold);
    assert_eq!(fleet.step(LIMITS, LOW_PERIOD), Step::Drain("b:7200".into()));
    let busier = [
        sandboxd("a", 400, 2),
        sandboxd("b", 200, 1),
        sandboxd("c", 150, 1),
    ];
    assert!(!observed(busier, 3).low(LIMITS));
}

#[test]
fn removes_the_drained_node_once_when_it_is_empty() {
    let busy = [
        sandboxd("a", 400, 2),
        sandboxd("b", 100, 1),
        sandboxd("c", 150, 1),
    ];
    assert_eq!(draining_b(busy, 3).step(LIMITS, LOW_PERIOD), Step::Hold);
    let empty = || {
        [
            sandboxd("a", 400, 2),
            sandboxd("b", 0, 0),
            sandboxd("c", 150, 1),
        ]
    };
    let removed = Step::Remove {
        node: "b".into(),
        nodes: 2,
    };
    assert_eq!(draining_b(empty(), 3).step(LIMITS, LOW_PERIOD), removed);
    let given_up = Observed {
        given_up: true,
        ..draining_b(empty(), 3)
    };
    assert_eq!(given_up.step(LIMITS, LOW_PERIOD), Step::Hold);
    assert_eq!(draining_b(empty(), 2).step(LIMITS, LOW_PERIOD), Step::Hold);
}

#[test]
fn a_drain_is_read_back_from_its_sandboxd_but_a_rollout_is_not_one() {
    let (b, mut drained_b) = sandboxd("b", 0, 0);
    drained_b.draining = true;
    let (c, mut stopping_c) = sandboxd("c", 0, 0);
    stopping_c.draining = true;
    stopping_c.stopping = true;
    let daemons = HashMap::from([sandboxd("a", 0, 0), (b, drained_b), (c, stopping_c)]);
    assert_eq!(drained(&daemons), Some("b:7200".into()));
}

#[test]
fn growing_wins_over_a_drain() {
    let fleet = draining_b([sandboxd("a", 900, 3), sandboxd("b", 0, 0)], 2);
    assert_eq!(fleet.step(LIMITS, LOW_PERIOD), Step::Grow(3));
}

#[test]
fn reserved_cpu_grows_and_keeps_nodes_like_memory() {
    let reserving = |node: &str, reserved_cpu_millis| {
        let (address, inventory) = sandboxd(node, 100, 3);
        let inventory = Inventory {
            reserved_cpu_millis,
            ..inventory
        };
        (address, inventory)
    };
    let busy = [reserving("a", 12000), reserving("b", 12000)];
    assert_eq!(
        observed(busy, 2).step(LIMITS, Duration::ZERO),
        Step::Grow(4)
    );
    let quiet = [
        reserving("a", 8000),
        reserving("b", 8000),
        reserving("c", 0),
    ];
    assert!(!observed(quiet, 3).low(LIMITS));
}

#[test]
fn nodes_short_of_disk_count_as_full() {
    let short = |node| {
        let (sandboxd, inventory) = sandboxd(node, 0, 0);
        let inventory = Inventory {
            disk_short: true,
            ..inventory
        };
        (sandboxd, inventory)
    };
    assert_eq!(
        observed([short("a"), short("b")], 2).step(LIMITS, Duration::ZERO),
        Step::Grow(4)
    );
}
