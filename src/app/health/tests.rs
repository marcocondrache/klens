use axum::http::StatusCode;

use crate::testing::{FakeCluster, TestApp};

#[tokio::test]
async fn ready_is_unavailable_until_topology_has_committed() {
    let app = TestApp::of([FakeCluster::local()]).build();
    assert_eq!(
        app.get("/ready").await.status,
        StatusCode::SERVICE_UNAVAILABLE
    );

    app.ingest().await;

    assert_eq!(app.get("/ready").await.status, StatusCode::NO_CONTENT);
}
