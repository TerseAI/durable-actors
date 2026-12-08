use super::*;

fn agent(node: &str, memory_mib: u64, used_mib: u64) -> Inventory {
    Inventory {
        node: node.into(),
        memory_mib,
        used_mib,
        vms: Vec::new(),
        draining: false,
        ..Default::default()
    }
}

#[test]
fn an_inventory_without_held_memory_parses() -> serde_json::Result<()> {
    let inventory: Inventory =
        serde_json::from_str(r#"{"node":"node-a","memoryMib":1000,"usedMib":384,"vms":["a"]}"#)?;
    assert_eq!(inventory.held_mib, 0);
    assert!(inventory.vm_held_mib.is_empty());
    assert_eq!(inventory.free_mib(), 616);
    Ok(())
}

fn size(memory_mib: u64, cpu_millis: u64) -> Size {
    Size {
        memory_mib,
        cpu_millis,
    }
}

#[test]
fn an_agent_without_cpu_for_a_vms_request_gets_no_vm() {
    let reserved = |reserved_cpu_millis| Inventory {
        cpu_millis: 16000,
        reserved_cpu_millis,
        ..agent("node-a", 1000, 0)
    };
    let agents = HashMap::from([
        ("a:7200".to_owned(), reserved(15800)),
        ("b:7200".to_owned(), reserved(15750)),
        ("c:7200".to_owned(), agent("node-c", 1000, 500)),
    ]);
    assert_eq!(order(&agents, None, size(384, 250)), ["b:7200", "c:7200"]);
    assert_eq!(order(&agents, None, size(384, 200)).len(), 3);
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
    assert_eq!(order(&agents, Some("node-a"), size(100, 0)), ["c:7200"]);
    assert_eq!(agents.len(), 3);
}

#[test]
fn the_actors_last_node_comes_first_when_it_has_room() {
    let agents = HashMap::from([
        ("a:7200".to_owned(), agent("node-a", 1000, 900)),
        ("b:7200".to_owned(), agent("node-b", 1000, 0)),
    ]);
    assert_eq!(
        order(&agents, Some("node-a"), size(100, 0)),
        ["a:7200", "b:7200"]
    );
}

#[test]
fn full_agents_are_skipped_and_the_emptiest_leads() {
    let agents = HashMap::from([
        ("a:7200".to_owned(), agent("node-a", 1000, 950)),
        ("b:7200".to_owned(), agent("node-b", 1000, 500)),
        ("c:7200".to_owned(), agent("node-c", 1000, 100)),
    ]);
    assert_eq!(
        order(&agents, Some("node-a"), size(384, 0)),
        ["c:7200", "b:7200"]
    );
}

#[test]
fn only_an_agent_without_room_reports_no_capacity() {
    use reqwest::StatusCode;
    let no_capacity = |status| match declined("a:7200", status, "full".into()) {
        Placement::Unavailable(error) => Some(error.is::<crate::sandbox::NoCapacity>()),
        Placement::Failed(_) => None,
    };
    assert_eq!(no_capacity(StatusCode::SERVICE_UNAVAILABLE), Some(true));
    assert_eq!(no_capacity(StatusCode::INTERNAL_SERVER_ERROR), Some(false));
    assert_eq!(no_capacity(StatusCode::CONFLICT), None);
}

#[test]
fn a_vm_request_carries_a_projects_secrets_and_does_not_show_their_values() -> Result<()> {
    let mut request = CreateVm {
        name: "do-actor-one".into(),
        actor: crate::actor::ActorKey {
            project_id: "project".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        },
        resources: Default::default(),
        code: None,
        secrets: Default::default(),
    };
    assert!(serde_json::to_value(&request)?.get("secrets").is_none());

    request.secrets = serde_json::from_value(serde_json::json!({"API_KEY": "secret-value"}))?;

    let sent = serde_json::to_value(&request)?;
    assert_eq!(sent["secrets"]["API_KEY"], "secret-value");
    assert!(!format!("{request:?}").contains("secret-value"));
    Ok(())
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

#[test]
fn an_agent_short_of_disk_gets_no_vm() {
    let short = Inventory {
        disk_short: true,
        ..agent("node-a", 1000, 0)
    };
    assert_eq!(short.free_mib(), 0);
    let agents = HashMap::from([
        ("a:7200".to_owned(), short),
        ("b:7200".to_owned(), agent("node-b", 1000, 900)),
    ]);
    assert_eq!(order(&agents, Some("node-a"), size(100, 0)), ["b:7200"]);
}
