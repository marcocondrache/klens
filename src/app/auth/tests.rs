use axum::http::StatusCode;

use super::login::LOGIN_COOKIE;
use super::testing::{Browser, FakeOidc, FakeRefresh};
use super::*;
use crate::kafka::store::Change;
use crate::testing::{FakeCluster, LogCapture, TestApp, yaml};

#[test]
fn the_session_hash_follows_every_claim_it_binds() {
    use axum_login::AuthUser as _;

    let user = |sub: &str, groups: &[&str], exp| {
        SessionUser::new(
            sub,
            None,
            None,
            groups.iter().map(|g| g.to_string()).collect(),
            exp,
        )
    };
    let base = user("alice", &["ops"], 100);

    assert_eq!(
        base.session_auth_hash(),
        user("alice", &["ops"], 100).session_auth_hash()
    );
    for changed in [
        user("bob", &["ops"], 100),
        user("alice", &["ops", "admin"], 100),
        user("alice", &["ops"], 200),
    ] {
        assert_ne!(base.session_auth_hash(), changed.session_auth_hash());
    }
}

fn user(groups: &[&str]) -> SessionUser {
    SessionUser::new(
        "user-1",
        Some("user@example.com".into()),
        Some("Test User".into()),
        groups.iter().map(|group| (*group).to_owned()).collect(),
        Timestamp::now().as_second() + 3600,
    )
}

fn bound(role_name: &str, privileges: &[config::Privilege], group: &str) -> AccessPolicy {
    let role = config::Role {
        privileges: privileges.to_vec(),
        bindings: vec![config::Binding {
            groups: vec![group.to_owned()],
            clusters: None,
        }],
    };
    AccessPolicy::from_roles(Some(&[(role_name.to_owned(), role)].into_iter().collect()))
}

fn bound_admins() -> AccessPolicy {
    use self::config::Privilege::{Acls, BrokerConfigs, Records, SchemaText, TopicConfigs};
    bound(
        "admin",
        &[Records, TopicConfigs, BrokerConfigs, SchemaText, Acls],
        "klens-admins",
    )
}

fn bound_viewers() -> AccessPolicy {
    bound("viewer", &[], "klens-viewers")
}

#[tokio::test]
async fn health_and_ready_stay_public_when_oidc_enabled() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());

    assert_eq!(browser.get("/health").await.status, StatusCode::NO_CONTENT);
    assert_eq!(
        browser.get("/ready").await.status,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn api_is_open_when_oidc_disabled() {
    let mut browser = Browser::new(AuthState::disabled());

    assert_eq!(browser.get("/api/clusters").await.status, StatusCode::OK);
}

#[tokio::test]
async fn api_unauthorized_without_session() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());

    let page = browser.get("/api/clusters").await;

    assert_eq!(page.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        page.json(),
        serde_json::json!({ "error": "unauthorized", "code": "UNAUTHORIZED" })
    );
}

#[tokio::test]
async fn api_allows_valid_session() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());
    browser.impersonate(&user(&[])).await;

    assert_eq!(browser.get("/api/clusters").await.status, StatusCode::OK);
}

#[tokio::test]
async fn a_session_user_names_no_subject_while_auth_is_off() {
    let mut browser = Browser::new(AuthState::disabled());
    browser.impersonate(&user(&[])).await;

    let whoami = browser.get("/api/whoami").await.json();

    assert!(whoami["subject"].is_null(), "{whoami}");
}

#[tokio::test]
async fn me_reports_disabled_auth() {
    let mut browser = Browser::new(AuthState::disabled());

    let me = browser.get("/api/auth/me").await.json();

    assert_eq!(me["enabled"], false);
    assert!(me["user"].is_null());
}

#[tokio::test]
async fn me_reports_enabled_auth_without_user() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());

    let me = browser.get("/api/auth/me").await.json();

    assert_eq!(me["enabled"], true);
    assert!(me["user"].is_null());
}

#[tokio::test]
async fn login_is_not_found_when_disabled() {
    let mut browser = Browser::new(AuthState::disabled());

    assert_eq!(
        browser.get("/api/auth/login").await.status,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn login_redirects_to_the_provider_without_storing_a_session() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());

    let login = browser.get("/api/auth/login").await;

    assert!(login.status.is_redirection());
    assert!(
        login
            .location()
            .starts_with("https://idp.example/authorize")
    );
    assert!(login.cookie(LOGIN_COOKIE).is_some());
    assert_eq!(login.cookie(SESSION_COOKIE), None);
}

async fn cookies(redirect_uri: &str) -> [String; 2] {
    let auth: config::Auth = yaml(&format!(
        "
            oidc:
              issuer: https://idp.example
              client_id: klens
              client_secret: {{value: secret}}
              redirect_uri: {redirect_uri}
            session:
              login_timeout: 90s
            "
    ));
    let mut browser = Browser::new(AuthState::enabled(Arc::new(FakeOidc::default()), &auth));

    let login = browser.get("/api/auth/login").await;
    let callback = browser.return_from_provider(&login, "test-code").await;

    [
        login.cookie(LOGIN_COOKIE).expect("a login cookie"),
        callback.cookie(SESSION_COOKIE).expect("a session cookie"),
    ]
    .map(str::to_owned)
}

#[tokio::test]
async fn the_cookies_follow_the_auth_config() {
    let [https_login, https_session] = cookies("https://klens.example/api/auth/callback").await;
    let [http_login, http_session] = cookies("http://localhost:8080/api/auth/callback").await;

    for https in [&https_login, &https_session] {
        assert!(https.contains("; Secure"), "{https}");
    }
    for http in [&http_login, &http_session] {
        assert!(!http.contains("; Secure"), "{http}");
    }
    assert!(https_login.contains("Max-Age=90"), "{https_login}");
}

#[tokio::test]
async fn callback_rejects_missing_and_mismatched_state() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());

    let missing = browser
        .get("/api/auth/callback?code=test-code&state=nope")
        .await;
    assert_eq!(missing.location(), "/login?error=auth");

    browser.get("/api/auth/login").await;
    let mismatched = browser
        .get("/api/auth/callback?code=test-code&state=wrong")
        .await;
    assert_eq!(mismatched.location(), "/login?error=auth");
}

#[tokio::test]
async fn callback_sets_session_when_state_matches() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());
    let logs = LogCapture::at(tracing::Level::INFO);

    let callback = browser.log_in("test-code").await;

    assert_eq!(callback.location(), "/login?from=callback");
    assert!(callback.cookie(SESSION_COOKIE).is_some());
    assert_eq!(browser.get("/api/clusters").await.status, StatusCode::OK);
    logs.assert_contains(r#"oidc login succeeded sub="user-1""#);
}

#[tokio::test]
async fn logging_out_ends_the_streams_the_session_opened() {
    let app = TestApp::of([FakeCluster::local()])
        .auth(AuthState::enabled_for_tests())
        .build();
    let mut browser = Browser::serving(app.state().clone());
    browser.log_in("test-code").await;
    let mut updates = browser.open("/api/clusters/local/updates").await;

    app.store().bus.publish(Change::Acls);
    assert_eq!(updates.next().await.name, "acls");

    let logout = browser.post("/api/auth/logout").await;
    app.store().bus.publish(Change::Acls);

    assert_eq!(logout.status, StatusCode::NO_CONTENT);
    assert_eq!(updates.next().await.data["code"], "SESSION_EXPIRED");
}

#[tokio::test]
async fn a_stream_does_not_outlive_its_session_when_the_user_signs_in_again() {
    let app = TestApp::of([FakeCluster::local()])
        .auth(AuthState::enabled_for_tests())
        .build();
    let mut browser = Browser::serving(app.state().clone());
    browser.log_in("test-code").await;
    let mut updates = browser.open("/api/clusters/local/updates").await;

    browser.post("/api/auth/logout").await;
    browser.log_in("test-code").await;
    app.store().bus.publish(Change::Acls);

    assert_eq!(updates.next().await.data["code"], "SESSION_EXPIRED");
}

#[tokio::test]
async fn a_refreshable_session_lasts_until_its_deadline() {
    let mut browser = Browser::new(AuthState::enabled_for_tests_with(
        FakeOidc::refreshing(&FakeRefresh::default()),
        AccessPolicy::Open,
    ));

    let callback = browser.log_in("test-code").await;

    let cookie = callback.cookie(SESSION_COOKIE).expect("a session cookie");
    let max_age: i64 = cookie
        .split("; ")
        .find_map(|attribute| attribute.strip_prefix("Max-Age="))
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or_else(|| panic!("no max age in {cookie}"));
    assert!((3540..=3600).contains(&max_age), "{cookie}");
}

#[tokio::test]
async fn logging_out_forgets_the_refresh_token() {
    let refresh = FakeRefresh::default();
    let auth =
        AuthState::enabled_for_tests_with(FakeOidc::refreshing(&refresh), AccessPolicy::Open);
    let mut browser = Browser::new(auth.clone());
    browser.log_in("test-code").await;

    browser.post("/api/auth/logout").await;

    assert!(auth.backend.live("user-1").await.is_none());
}

#[tokio::test]
async fn a_refresh_token_carries_the_session_past_its_id_token() {
    let refresh = FakeRefresh::default();
    let mut browser = Browser::new(AuthState::enabled_for_tests_with(
        FakeOidc::refreshing(&refresh),
        AccessPolicy::Open,
    ));
    browser.log_in("test-code").await;

    // Each request finds the ID token expired, so the second one passes
    // only with the refresh token the first renewal rotated in.
    assert_eq!(browser.get("/api/clusters").await.status, StatusCode::OK);
    assert_eq!(browser.get("/api/clusters").await.status, StatusCode::OK);

    assert_eq!(
        browser.get("/api/auth/me").await.json()["user"]["sub"],
        "user-1"
    );
    assert_eq!(refresh.renewals(), 3);
}

#[tokio::test]
async fn a_renewal_applies_the_groups_the_provider_reports_now() {
    let refresh = FakeRefresh {
        groups: vec!["klens-viewers".into()],
        id_token_ttl: 3600,
        ..FakeRefresh::default()
    };
    let flow = FakeOidc {
        groups: vec!["klens-admins".into(), "klens-viewers".into()],
        refresh: Some(refresh),
    };
    let roles = yaml(
        "
            admin: {privileges: [records], bindings: [{groups: [klens-admins]}]}
            viewer: {privileges: [], bindings: [{groups: [klens-viewers]}]}
            ",
    );
    let policy = AccessPolicy::from_roles(Some(&roles));
    let mut browser = Browser::new(AuthState::enabled_for_tests_with(flow, policy));
    browser.log_in("test-code").await;

    let whoami = browser.get("/api/whoami").await.json();

    assert_eq!(
        whoami["clusters"][0]["roles"],
        serde_json::json!(["viewer"])
    );
}

#[tokio::test]
async fn a_refused_refresh_ends_the_session() {
    let refresh = FakeRefresh {
        fails: true,
        ..FakeRefresh::default()
    };
    let mut browser = Browser::new(AuthState::enabled_for_tests_with(
        FakeOidc::refreshing(&refresh),
        AccessPolicy::Open,
    ));
    let logs = LogCapture::at(tracing::Level::WARN);
    browser.log_in("test-code").await;

    assert_eq!(
        browser.get("/api/clusters").await.status,
        StatusCode::UNAUTHORIZED
    );
    assert!(browser.get("/api/auth/me").await.json()["user"].is_null());
    logs.assert_contains("oidc refresh failed");
}

#[tokio::test]
async fn an_open_stream_renews_the_sign_in_it_runs_under() {
    let refresh = FakeRefresh::default();
    let app = TestApp::of([FakeCluster::local()])
        .auth(AuthState::enabled_for_tests_with(
            FakeOidc::refreshing(&refresh),
            AccessPolicy::Open,
        ))
        .build();
    let mut browser = Browser::serving(app.state().clone());
    browser.log_in("test-code").await;
    let mut updates = browser.open("/api/clusters/local/updates").await;
    let renewed_to_open = refresh.renewals();

    app.store().bus.publish(Change::Acls);

    assert_eq!(updates.next().await.name, "acls");
    assert!(refresh.renewals() > renewed_to_open);
}

#[tokio::test]
async fn callback_rejects_a_login_signed_by_another_key() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());
    let login = browser.get("/api/auth/login").await;

    browser.restart(AuthState::enabled_for_tests());
    let callback = browser.return_from_provider(&login, "test-code").await;

    assert_eq!(callback.location(), "/login?error=auth");
}

#[tokio::test]
async fn callback_rejects_a_bad_authorization_code() {
    let mut browser = Browser::new(AuthState::enabled_for_tests());

    let callback = browser.log_in("wrong").await;

    assert_eq!(callback.location(), "/login?error=auth");
}

#[tokio::test]
async fn callback_refuses_an_unmatched_group() {
    let mut browser = Browser::new(AuthState::enabled_for_tests_with(
        FakeOidc {
            groups: vec!["other".into()],
            ..FakeOidc::default()
        },
        bound_admins(),
    ));
    let logs = LogCapture::at(tracing::Level::INFO);

    let callback = browser.log_in("test-code").await;

    assert_eq!(callback.location(), "/login?error=forbidden");
    assert_eq!(
        browser.get("/api/clusters").await.status,
        StatusCode::UNAUTHORIZED
    );
    logs.assert_contains(r#"oidc login refused: no matching role sub="user-1""#);
}

#[tokio::test]
async fn me_reports_identity_only() {
    let mut browser = Browser::new(AuthState::enabled_for_tests_with(
        FakeOidc::default(),
        bound_viewers(),
    ));
    browser.impersonate(&user(&["klens-viewers"])).await;

    let me = browser.get("/api/auth/me").await.json();

    assert_eq!(me["enabled"], true);
    assert_eq!(me["user"]["sub"], "user-1");
    assert_eq!(me["user"]["email"], "user@example.com");
    assert!(me["user"]["role"].is_null());
    assert!(me["user"]["clusters"].is_null());
}

#[tokio::test]
async fn whoami_reports_the_bound_roles_per_cluster() {
    let mut browser = Browser::new(AuthState::enabled_for_tests_with(
        FakeOidc::default(),
        bound_viewers(),
    ));
    browser.impersonate(&user(&["klens-viewers"])).await;

    let whoami = browser.get("/api/whoami").await.json();

    assert_eq!(whoami["subject"], "user-1");
    assert_eq!(whoami["clusters"][0]["cluster"], "local");
    assert_eq!(
        whoami["clusters"][0]["roles"],
        serde_json::json!(["viewer"])
    );
    assert_eq!(whoami["clusters"][0]["privileges"], serde_json::json!([]));
}

#[tokio::test]
async fn api_rejects_a_session_without_a_matching_role() {
    let mut browser = Browser::new(AuthState::enabled_for_tests_with(
        FakeOidc::default(),
        bound_admins(),
    ));
    browser.impersonate(&user(&[])).await;

    assert_eq!(
        browser.get("/api/clusters").await.status,
        StatusCode::UNAUTHORIZED
    );
}
