use k8s_openapi::api::core::v1::{NodeSpec, Taint};

use super::*;

#[test]
fn cordoned_or_autoscaler_marked_nodes_hand_off() {
    let node = |spec: NodeSpec| Node {
        spec: Some(spec),
        ..Default::default()
    };
    assert!(!cordoned(&node(NodeSpec::default())));
    assert!(cordoned(&node(NodeSpec {
        unschedulable: Some(true),
        ..Default::default()
    })));
    assert!(cordoned(&node(NodeSpec {
        taints: Some(vec![Taint {
            key: AUTOSCALER_DELETION.into(),
            effect: "NoSchedule".into(),
            ..Default::default()
        }]),
        ..Default::default()
    })));
}

#[test]
fn retried_handoffs_add_up_until_nothing_fails() {
    let mut total = Moves::default();
    assert!(!total.add(Moves {
        parked: 5,
        moved: 3,
        failed: 2,
        bytes: 30,
    }));
    assert!(total.add(Moves {
        parked: 2,
        moved: 2,
        failed: 0,
        bytes: 20,
    }));
    assert_eq!(
        (total.parked, total.moved, total.failed, total.bytes),
        (5, 5, 0, 50)
    );
}
