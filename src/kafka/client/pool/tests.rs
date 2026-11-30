use super::*;
use crate::kafka::client::testing::Broker;

#[tokio::test]
async fn a_parked_consumer_is_retired_once_it_idles_past_the_ttl() {
    let broker = Broker::orders(1).await;
    let client = broker.client().await;
    let window = PartitionWindow {
        partition: 0,
        start: 0,
        end: 1,
    };
    let link = client.link().await.unwrap();
    let consumer = link.scans.build("orders", &[window]).await.unwrap();
    let mut idle = ScanPoolInner::new(&ScanTuning::default());
    let mut evicted = Vec::new();

    idle.park("orders", Arc::new(consumer), &mut evicted);
    let parked_at = idle.parked[0].since;

    idle.expire(parked_at + idle.ttl, &mut evicted);
    assert_eq!(
        idle.parked.len(),
        1,
        "a consumer idle for the ttl stays parked"
    );

    idle.expire(
        parked_at + idle.ttl + Duration::from_millis(1),
        &mut evicted,
    );
    assert!(idle.parked.is_empty());
    assert_eq!(evicted.len(), 1);
}
