use super::*;
use crate::kafka::client::testing::Broker;
use crate::kafka::store::Topology;
use crate::testing::{FakeCluster, yaml};

fn clusters(clusters: Vec<(&str, config::Cluster)>) -> Clusters {
    let clusters = clusters
        .into_iter()
        .map(|(name, cluster)| (name.to_owned(), cluster))
        .collect();
    Clusters::new(&clusters, &Tuning::default()).unwrap()
}

#[test]
fn new_keeps_config_order_and_each_clusters_switch() {
    let clusters = clusters(vec![
        ("b", yaml("bootstrap_servers: [b:9092]")),
        ("a", yaml("{bootstrap_servers: [a:9092], writable: true}")),
    ]);

    assert_eq!(clusters.names().collect::<Vec<_>>(), vec!["b", "a"]);
    assert!(!clusters.get("b").unwrap().writable);
    assert!(
        clusters.get("a").unwrap().writable,
        "each cluster keeps its own switch"
    );
}

#[tokio::test]
async fn a_cluster_that_is_down_leaves_the_others_up() {
    let up = Broker::start().await;
    let down = Broker::start().await;
    down.crash(0);

    let clusters = clusters(vec![("up", up.config()), ("down", down.config())]);

    let session = |name| Arc::clone(&clusters.get(name).unwrap().session);
    session("up")
        .metadata()
        .await
        .expect("the cluster that is up");
    session("down")
        .metadata()
        .await
        .expect_err("the cluster that is down");
}

#[test]
fn clusters_keep_config_order_and_gate_readiness() {
    let clusters = Clusters::from_sessions(vec![
        FakeCluster::named("prod"),
        FakeCluster::named("staging"),
    ]);

    assert_eq!(
        clusters.names().collect::<Vec<_>>(),
        vec!["prod", "staging"]
    );
    assert!(!clusters.ready());

    let store = |name| Arc::clone(&clusters.get(name).unwrap().store);
    store("prod").topology.commit(Arc::new(Topology::default()));
    assert!(!clusters.ready(), "one cluster is not the whole set");

    store("staging")
        .topology
        .record_poll(Duration::ZERO, Some("connection refused".to_owned()));
    assert!(
        clusters.ready(),
        "a cluster that is down does not hold back the others"
    );
}
