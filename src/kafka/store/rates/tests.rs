use super::*;

#[test]
fn set_reports_whether_the_rate_changed() {
    let rates = RateStore::new();
    let topic: Arc<str> = Arc::from("orders");
    assert!(rates.set(&topic, 0.0), "a first rate is a change");
    assert!(!rates.set(&topic, 0.0));
    assert!(rates.set(&topic, 4.5));
    assert!(
        rates.set(&topic, 0.0),
        "a rate that falls to zero is a change"
    );
}

#[test]
fn retain_follows_table_membership() {
    let rates = RateStore::new();
    rates.set(&Arc::from("orders"), 1.0);
    rates.set(&Arc::from("payments"), 2.0);

    rates.retain(|topic| topic == "orders");

    assert_eq!(rates.get("orders"), Some(1.0));
    assert_eq!(rates.get("payments"), None);
}

#[test]
fn keys_share_the_interned_allocation() {
    let rates = RateStore::new();
    let topic: Arc<str> = Arc::from("orders");
    rates.set(&topic, 1.0);
    rates.set(&topic, 2.0);

    let map = rates.topic_rates.read().unwrap();
    let (key, _) = map.get_key_value("orders").unwrap();
    assert!(Arc::ptr_eq(key, &topic));
}
