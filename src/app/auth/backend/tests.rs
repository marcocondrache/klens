use openidconnect::RefreshToken;

use super::*;
use crate::app::auth::sign_in::Renewal;
use crate::app::auth::testing::{FakeOidc, FakeRefresh};

fn user(exp: i64) -> SessionUser {
    SessionUser::new("alice", None, None, Vec::new(), exp)
}

fn once(exp: i64) -> SignIn {
    SignIn::new(user(exp), None)
}

async fn live_user(backend: &AuthBackend) -> Option<SessionUser> {
    let sign_in = backend.live("alice").await?;
    Some(sign_in.user.clone())
}

#[tokio::test]
async fn an_expired_user_is_forgotten() {
    let backend = AuthBackend::disabled();
    backend.remember(once(Timestamp::now().as_second())).await;

    assert_eq!(live_user(&backend).await, None);
}

#[tokio::test]
async fn remembering_again_moves_the_expiry() {
    let backend = AuthBackend::disabled();
    let now = Timestamp::now().as_second();
    backend.remember(once(now + 60)).await;
    backend.remember(once(now + 120)).await;
    assert_eq!(live_user(&backend).await, Some(user(now + 120)));

    backend.remember(once(now)).await;
    assert_eq!(live_user(&backend).await, None);
}

/// A backend holding the sign-in the fake provider just issued, whose ID
/// token has expired.
async fn renewing(refresh: &FakeRefresh) -> AuthBackend {
    let flow = FakeOidc::refreshing(refresh);
    let backend = AuthBackend::enabled(Arc::new(flow.clone()));
    let expired = flow
        .authenticate(
            "test-code".to_owned(),
            PkceCodeVerifier::new("verifier".to_owned()),
            Nonce::new_random(),
        )
        .await
        .expect("a sign-in");
    backend.remember(expired).await;
    backend
}

#[tokio::test]
async fn no_renewal_carries_a_sign_in_past_its_deadline() {
    let refresh = FakeRefresh::default();
    let past_deadline = || {
        let now = Timestamp::now().as_second();
        let renewal = Renewal {
            refresh_token: RefreshToken::new("refresh-0".to_owned()),
            deadline: now,
        };
        SignIn::new(user(now), Some(renewal))
    };

    let created = AuthBackend::enabled(Arc::new(FakeOidc::refreshing(&refresh)));
    created.remember(past_deadline()).await;
    let updated = AuthBackend::enabled(Arc::new(FakeOidc::refreshing(&refresh)));
    updated
        .remember(once(Timestamp::now().as_second() + 60))
        .await;
    updated.remember(past_deadline()).await;

    assert_eq!(live_user(&created).await, None);
    assert_eq!(live_user(&updated).await, None);
    assert_eq!(refresh.renewals(), 0);
}

#[tokio::test]
async fn a_refresh_that_answers_for_another_subject_is_refused() {
    let refresh = FakeRefresh {
        subject: Some("mallory"),
        ..FakeRefresh::default()
    };
    let backend = renewing(&refresh).await;

    assert!(backend.live("user-1").await.is_none());
    assert!(backend.live("mallory").await.is_none());
}

#[tokio::test]
async fn concurrent_requests_spend_a_refresh_token_once() {
    let refresh = FakeRefresh {
        id_token_ttl: 3600,
        ..FakeRefresh::default()
    };
    let backend = renewing(&refresh).await;

    let (first, second, third) = tokio::join!(
        backend.live("user-1"),
        backend.live("user-1"),
        backend.live("user-1")
    );

    assert!(first.is_some() && second.is_some() && third.is_some());
    assert_eq!(refresh.renewals(), 1);
}
