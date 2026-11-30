use axum::http::header::{COOKIE, SET_COOKIE};
use axum::response::IntoResponse;
use jiff::SignedDuration;

use super::*;

fn sent_back(jar: SignedCookieJar) -> HeaderMap {
    let response = jar.into_response();
    let set_cookie = response.headers()[SET_COOKIE]
        .to_str()
        .expect("ascii set-cookie");
    let pair = set_cookie.split(';').next().unwrap_or(set_cookie);
    HeaderMap::from_iter([(COOKIE, pair.parse().expect("a cookie header"))])
}

#[test]
fn a_login_lasts_until_its_timeout() {
    let cookie = LoginCookie::new(false, Duration::from_secs(90));
    let started = Timestamp::now();
    let headers = sent_back(cookie.start(
        started,
        &CsrfToken::new_random(),
        &Nonce::new_random(),
        &PkceCodeVerifier::new("verifier".to_owned()),
    ));

    let live_after = |seconds| {
        let now = started + SignedDuration::from_secs(seconds);
        cookie.finish(&headers, now).1.is_some()
    };
    assert!(live_after(89));
    assert!(!live_after(90));
}
