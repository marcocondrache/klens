use super::*;
use crate::kafka::store::tables::Interner;
use crate::testing::{group, metadata, partition, subject, topic, topology};

fn cluster() -> (Topology, SubjectTable) {
    let topology = topology(
        vec![
            topic(
                "orders.created",
                vec![
                    partition(0, vec![1], vec![1]),
                    partition(1, vec![1], vec![1]),
                ],
            ),
            topic("payments", vec![partition(0, vec![1], vec![1])]),
        ],
        vec![group("order-processor", "orders.created", vec![0])],
    );
    let subjects = SubjectTable::assemble(
        vec![subject("orders.created-value", 1, 2)],
        &mut Interner::default(),
    );
    (topology, subjects)
}

fn search(term: &str) -> Vec<SearchHit> {
    let (topology, subjects) = cluster();
    find(Some(&topology), Some(&subjects), term)
}

#[test]
fn a_cluster_without_tables_matches_nothing() {
    assert!(find(None, None, "orders").is_empty());
}

#[test]
fn matches_across_every_entity_kind() {
    let hits = search("order");
    let kinds: Vec<SearchKind> = hits.iter().map(|hit| hit.kind).collect();

    assert_eq!(
        kinds,
        vec![SearchKind::Topic, SearchKind::Group, SearchKind::Subject]
    );
    assert_eq!(hits[0].detail, "2 partitions");
    assert_eq!(hits[1].detail, "Stable");
    assert_eq!(hits[2].detail, "AVRO \u{b7} v2");
}

#[test]
fn brokers_match_on_id_or_host() {
    assert_eq!(search("localhost")[0].kind, SearchKind::Node);
    assert_eq!(search("1")[0].label, "Broker 1");
}

#[test]
fn matching_is_case_insensitive_and_blank_terms_match_nothing() {
    assert_eq!(search("ORDERS.CREATED-VALUE").len(), 1);
    assert!(search("   ").is_empty());
    assert!(search("").is_empty());
}

fn topics(names: &[&str]) -> Topology {
    let topics = names
        .iter()
        .map(|name| topic(name, vec![partition(0, vec![1], vec![1])]))
        .collect();
    Topology::assemble(metadata(topics), Vec::new(), &mut Interner::default())
}

fn labels(topology: &Topology, term: &str) -> Vec<String> {
    find(Some(topology), None, term)
        .into_iter()
        .map(|hit| hit.label)
        .collect()
}

#[test]
fn closer_matches_rank_first() {
    let topology = topics(&["audit.orders", "order-events", "orders", "orders.created"]);
    let hits = labels(&topology, "orders");

    assert_eq!(hits[0], "orders");
    assert_eq!(hits[1], "orders.created");
    assert_eq!(hits.last().map(String::as_str), Some("order-events"));
}

#[test]
fn matches_are_fuzzy_and_forgive_typos_in_longer_needles() {
    let topology = topics(&["billing.invoices", "payments", "user.profile.updated"]);

    assert_eq!(labels(&topology, "upu"), ["user.profile.updated"]);
    assert_eq!(labels(&topology, "invoces"), ["billing.invoices"]);
    assert!(labels(&topology, "pmx").is_empty());
}

#[test]
fn queries_combine_atoms_and_support_exclusions() {
    let topology = topics(&["orders", "payments.refunds", "prod.orders"]);

    assert_eq!(labels(&topology, "pay ref"), ["payments.refunds"]);
    assert_eq!(labels(&topology, "orders !prod"), ["orders"]);
    assert_eq!(labels(&topology, "^prod"), ["prod.orders"]);
    assert!(labels(&topology, "!orders").is_empty());
}

#[test]
fn results_are_capped_to_the_best_matches() {
    let names: Vec<String> = (0..50)
        .map(|id| format!("analytics.orders-{id:02}"))
        .chain(["orders".to_owned()])
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let hits = labels(&topics(&names), "orders");

    assert_eq!(hits.len(), MAX_HITS);
    assert_eq!(hits[0], "orders");
}
