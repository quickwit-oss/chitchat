#![allow(clippy::bool_assert_comparison)]

mod helpers;

use std::thread;
use std::time::Duration;

use chitchat_test::{ApiResponse, SetKeyValueResponse};
use helpers::{TestNode, spawn_node};

/// Starts a seed node and `num_nodes - 1` nodes seeded with it.
fn setup_nodes(
    num_nodes: usize,
    wait_stabilization_secs: u64,
    seed_requires_dns: bool,
) -> Vec<TestNode> {
    let seed_node = spawn_node("--node_id node_0 --interval_ms 120").unwrap();
    let seed_port = seed_node.listen_addr.port();
    let seed_host_name = if seed_requires_dns {
        "localhost"
    } else {
        "127.0.0.1"
    };
    let mut nodes = vec![seed_node];

    for i in 1..num_nodes {
        let node_id = format!("node_{i}");
        let command_args =
            format!("--seed {seed_host_name}:{seed_port} --node_id {node_id} --interval_ms 50");
        nodes.push(spawn_node(&command_args).unwrap());
    }
    thread::sleep(Duration::from_secs(wait_stabilization_secs));
    nodes
}

fn get_node_info(node_api_endpoint: &str) -> anyhow::Result<ApiResponse> {
    let response = reqwest::blocking::get(node_api_endpoint)?.json::<ApiResponse>()?;
    Ok(response)
}

fn set_kv(node_api_endpoint: &str, key: &str, value: &str) -> anyhow::Result<SetKeyValueResponse> {
    let simple_set_kv = format!("{node_api_endpoint}?key={key}&value={value}");
    let response = reqwest::blocking::get(simple_set_kv)?.json::<SetKeyValueResponse>()?;
    Ok(response)
}
#[test]
fn test_multiple_nodes() {
    let nodes = setup_nodes(5, 5, false);
    assert_eq!(nodes.len(), 5);
    let node_api_url = nodes[1].api_url();

    // Assert that we can set a key.
    let set_kv_response =
        set_kv(&format!("{node_api_url}/set_kv"), "some_key", "some_value").unwrap();
    assert_eq!(set_kv_response.status, true);

    // Check node states through api.
    let info = get_node_info(&node_api_url).unwrap();
    assert_eq!(info.cluster_id, "testing");
    assert_eq!(info.live_nodes.len(), 5);
    assert_eq!(info.dead_nodes.len(), 0);

    assert!(info.cluster_state.node_states.get(3).is_some());
    // Check that "some_key" we set on this local node (localhost:13001) is
    // indeed set to be "some_value"
    let node_state = info.cluster_state.node_states.get(1).unwrap();
    let versioned_value = node_state.get_versioned("some_key").unwrap();
    assert_eq!(versioned_value.value, "some_value");
}

#[test]
fn test_multiple_nodes_with_dns_resolution_for_seed() {
    let nodes = setup_nodes(5, 5, true);
    // Check node states through api.
    let info = get_node_info(&nodes[1].api_url()).unwrap();
    assert!(info.cluster_state.node_states.get(3).is_some());
    assert_eq!(info.cluster_id, "testing");
    assert_eq!(info.live_nodes.len(), 5);
    assert_eq!(info.dead_nodes.len(), 0);
}
