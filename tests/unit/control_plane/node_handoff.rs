use k8s_openapi::{
    api::core::v1::{NodeSpec, Taint},
    apimachinery::pkg::apis::meta::v1::ObjectMeta,
};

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
fn a_sweep_counts_moves_and_failures_but_not_skips() {
    let mut moves = Moves::default();
    for outcome in [
        Outcome::Moved(30),
        Outcome::Skipped,
        Outcome::Failed,
        Outcome::Moved(20),
    ] {
        moves.count(outcome);
    }
    assert_eq!((moves.moved, moves.failed, moves.bytes), (2, 1, 50));
}

#[test]
fn only_schedulable_nodes_in_the_same_zone_take_databases() {
    let node = |zone: &str, unschedulable: bool| Node {
        metadata: ObjectMeta {
            labels: Some([(ZONE.to_owned(), zone.to_owned())].into()),
            ..Default::default()
        },
        spec: Some(NodeSpec {
            unschedulable: Some(unschedulable),
            ..Default::default()
        }),
        ..Default::default()
    };
    let from = node("us-west4-a", true);
    assert!(takes_from(&node("us-west4-a", false), &from));
    assert!(!takes_from(&node("us-west4-b", false), &from));
    assert!(!takes_from(&node("us-west4-a", true), &from));
}
