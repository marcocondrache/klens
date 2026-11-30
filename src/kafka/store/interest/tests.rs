use super::*;

#[tokio::test(start_paused = true)]
async fn a_lease_keeps_a_group_hot_until_it_is_dropped() {
    let interest = InterestRegistry::new(Duration::from_secs(30));
    let lease = interest.lease_group("billing");

    tokio::time::advance(Duration::from_secs(3_600)).await;
    assert_eq!(
        interest.hot_groups(),
        HashSet::from_iter([Arc::from("billing")])
    );

    drop(lease);
    assert!(interest.hot_groups().is_empty());
}

#[tokio::test(start_paused = true)]
async fn overlapping_leases_release_independently() {
    let interest = InterestRegistry::new(Duration::from_secs(30));
    let first = interest.lease_group("billing");
    let second = interest.lease_group("billing");

    drop(first);
    assert!(interest.is_hot("billing"));

    drop(second);
    assert!(!interest.is_hot("billing"));
}

#[tokio::test(start_paused = true)]
async fn a_touch_expires_after_the_ttl() {
    let interest = InterestRegistry::new(Duration::from_secs(30));
    interest.touch_group(&Arc::from("billing"));
    assert!(interest.is_hot("billing"));

    tokio::time::advance(Duration::from_secs(29)).await;
    assert!(interest.is_hot("billing"));

    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(!interest.is_hot("billing"));
}

#[tokio::test(start_paused = true)]
async fn expired_entries_do_not_accumulate() {
    let interest = InterestRegistry::new(Duration::from_secs(1));
    for index in 0..100 {
        interest.touch_group(&Arc::from(format!("group-{index}")));
    }
    tokio::time::advance(Duration::from_secs(2)).await;

    assert!(interest.hot_groups().is_empty());
    assert!(
        interest.groups.lock().is_empty(),
        "the sweep must reclaim expired entries"
    );
}
