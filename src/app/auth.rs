use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use axum_extra::extract::Query;
use axum_login::AuthManagerLayerBuilder;
use jiff::Timestamp;
use openidconnect::{CsrfToken, Nonce, PkceCodeChallenge};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tower_sessions::cookie::time::Duration;
use tower_sessions::cookie::{Key, SameSite};
use tower_sessions::service::SignedCookie;
use tower_sessions::session::Id;
use tower_sessions::{Expiry, SessionManagerLayer};
use ts_rs::TS;

use super::error::ApiError;
use crate::AppState;
use crate::config;

pub(crate) mod access;
mod backend;
mod login;
mod oidc;
mod sign_in;
mod store;
#[cfg(test)]
pub(crate) mod testing;

use access::{AccessPolicy, EffectiveAccess, Identity};
use backend::{AuthBackend, OidcCredentials};
use login::{LoginCookie, LoginPending};
use oidc::{Oidc, OidcFlow};
use store::ExpiringStore;

const SESSION_COOKIE: &str = "klens_session";

const SESSION_COOKIE_KEY_PREFIX: &str = "klens-session-v1";

type AuthSession = axum_login::AuthSession<AuthBackend>;
type SessionLayer = SessionManagerLayer<ExpiringStore, SignedCookie>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SessionUser {
    pub sub: String,
    pub email: Option<String>,
    pub name: Option<String>,
    pub exp: i64,
    pub groups: Vec<String>,
    auth_hash: [u8; 32],
}

impl SessionUser {
    pub(crate) fn new(
        sub: impl Into<String>,
        email: Option<String>,
        name: Option<String>,
        groups: Vec<String>,
        exp: i64,
    ) -> Self {
        let sub = sub.into();
        let auth_hash = Sha256::digest(format!(
            "{SESSION_COOKIE_KEY_PREFIX}|{sub}|{exp}|{}",
            groups.join("\0")
        ))
        .into();
        Self {
            sub,
            email,
            name,
            groups,
            exp,
            auth_hash,
        }
    }

    /// Keeps the hash of the sign-in these claims renew, so the session that
    /// sign-in opened stays signed in.
    fn renewing(self, previous: &Self) -> Self {
        Self {
            auth_hash: previous.auth_hash,
            ..self
        }
    }
}

#[derive(Clone)]
pub struct AuthState {
    backend: AuthBackend,
    policy: Arc<AccessPolicy>,
    sessions: ExpiringStore,
    session_layer: SessionLayer,
    login_cookie: LoginCookie,
}

impl AuthState {
    pub fn disabled() -> Self {
        let sessions = ExpiringStore::default();
        Self {
            backend: AuthBackend::disabled(),
            policy: Arc::new(AccessPolicy::Open),
            session_layer: session_layer(sessions.clone(), false, Key::generate()),
            sessions,
            login_cookie: LoginCookie::new(false, std::time::Duration::ZERO),
        }
    }

    pub async fn from_config(auth: Option<&config::Auth>) -> anyhow::Result<Self> {
        let Some(auth) = auth else {
            return Ok(Self::disabled());
        };
        let flow = Oidc::discover(&auth.oidc, auth.session.max_age).await?;
        Ok(Self::enabled(Arc::new(flow), auth))
    }

    fn enabled(flow: Arc<dyn OidcFlow>, auth: &config::Auth) -> Self {
        let sessions = ExpiringStore::default();
        let secure = auth.oidc.redirect_uri.url().scheme() == "https";
        Self {
            backend: AuthBackend::enabled(flow),
            policy: Arc::new(AccessPolicy::from_roles(auth.roles.as_ref())),
            session_layer: session_layer(sessions.clone(), secure, Key::generate()),
            sessions,
            login_cookie: LoginCookie::new(secure, auth.session.login_timeout),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.backend.is_enabled()
    }

    fn flow(&self) -> Option<&dyn OidcFlow> {
        self.backend.flow()
    }

    pub(crate) fn layer(
        &self,
    ) -> axum_login::AuthManagerLayer<AuthBackend, ExpiringStore, SignedCookie> {
        AuthManagerLayerBuilder::new(self.backend.clone(), self.session_layer.clone()).build()
    }

    fn access_from_user(&self, user: &SessionUser) -> Option<EffectiveAccess> {
        self.policy.admit(&Identity {
            groups: &user.groups,
        })
    }

    fn access_from_session(&self, session: &AuthSession) -> Option<EffectiveAccess> {
        if !self.is_enabled() {
            return Some(EffectiveAccess::Unrestricted);
        }
        let user = session.user.as_ref()?;
        self.access_from_user(user)
    }

    fn guard(&self, session: &AuthSession) -> SessionGuard {
        let holder = match (&session.user, session.session.id()) {
            (Some(user), Some(id)) if self.is_enabled() => Holder::Session {
                id,
                subject: user.sub.clone(),
            },
            _ => Holder::Nobody,
        };
        SessionGuard {
            auth: self.clone(),
            holder,
        }
    }
}

#[derive(Clone)]
pub struct SessionGuard {
    auth: AuthState,
    holder: Holder,
}

#[derive(Clone)]
enum Holder {
    Nobody,
    Session { id: Id, subject: String },
    Fixed(EffectiveAccess),
}

impl SessionGuard {
    pub(crate) fn fixed(access: EffectiveAccess) -> Self {
        Self {
            auth: AuthState::disabled(),
            holder: Holder::Fixed(access),
        }
    }

    /// Renews the sign-in when its ID token has expired, so a stream outlives
    /// the token as a series of requests would.
    pub async fn revalidate(&self) -> Option<EffectiveAccess> {
        match &self.holder {
            Holder::Nobody => (!self.auth.is_enabled()).then_some(EffectiveAccess::Unrestricted),
            // The subject may have signed in again since this session ended.
            Holder::Session { id, .. } if !self.auth.sessions.contains(id) => None,
            Holder::Session { subject, .. } => {
                let sign_in = self.auth.backend.live(subject).await?;
                self.auth.access_from_user(&sign_in.user)
            }
            Holder::Fixed(access) => Some(access.clone()),
        }
    }

    pub fn subject(&self) -> Option<&str> {
        match &self.holder {
            Holder::Nobody | Holder::Fixed(_) => None,
            Holder::Session { subject, .. } => Some(subject),
        }
    }
}

pub fn router() -> Router<AppState> {
    let router = Router::new()
        .route("/me", get(me))
        .route("/login", get(login))
        .route("/callback", get(callback))
        .route("/logout", post(logout));

    #[cfg(test)]
    let router = router.route("/impersonate", post(testing::impersonate));

    router
}

pub async fn require_session(
    State(state): State<AppState>,
    auth_session: AuthSession,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    if let Some(access) = state.auth.access_from_session(&auth_session) {
        let guard = state.auth.guard(&auth_session);
        if let Some(subject) = guard.subject() {
            tracing::Span::current().record("user", subject);
        }
        let mut request = request;
        request.extensions_mut().insert(access);
        request.extensions_mut().insert(guard);
        return next.run(request).await;
    }

    ApiError::Unauthorized.into_response()
}

#[derive(Serialize, TS)]
pub struct AuthMe {
    enabled: bool,
    user: Option<AuthUser>,
}

#[derive(Serialize, TS)]
pub struct AuthUser {
    sub: String,
    email: Option<String>,
    name: Option<String>,
}

impl From<SessionUser> for AuthUser {
    fn from(user: SessionUser) -> Self {
        Self {
            sub: user.sub,
            email: user.email,
            name: user.name,
        }
    }
}

async fn me(State(state): State<AppState>, auth_session: AuthSession) -> impl IntoResponse {
    let user = auth_session.user.and_then(|user| {
        state.auth.access_from_user(&user)?;
        Some(AuthUser::from(user))
    });
    Json(AuthMe {
        enabled: state.auth.is_enabled(),
        user,
    })
}

async fn login(State(state): State<AppState>) -> Response {
    let Some(flow) = state.auth.flow() else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let (pkce_challenge, pkce_verifier) = PkceCodeChallenge::new_random_sha256();
    let csrf = CsrfToken::new_random();
    let nonce = Nonce::new_random();

    let jar = state
        .auth
        .login_cookie
        .start(Timestamp::now(), &csrf, &nonce, &pkce_verifier);
    let authorize_url = flow.authorize_url(csrf, nonce, pkce_challenge);
    (jar, Redirect::to(authorize_url.as_str())).into_response()
}

#[derive(Debug, Deserialize)]
struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

async fn callback(
    State(state): State<AppState>,
    mut auth_session: AuthSession,
    headers: HeaderMap,
    Query(query): Query<CallbackQuery>,
) -> Response {
    if state.auth.flow().is_none() {
        return StatusCode::NOT_FOUND.into_response();
    }

    let (jar, pending) = state.auth.login_cookie.finish(&headers, Timestamp::now());
    let response = complete_login(&state.auth, &mut auth_session, pending, query).await;
    (jar, response).into_response()
}

async fn complete_login(
    auth: &AuthState,
    auth_session: &mut AuthSession,
    pending: Option<LoginPending>,
    query: CallbackQuery,
) -> Response {
    if query.error.is_some() {
        return login_error(auth_session, LoginFail::Auth).await;
    }

    let Some(pending) = pending else {
        tracing::warn!("oidc callback missing login state");
        return login_error(auth_session, LoginFail::Auth).await;
    };

    let Some(state_param) = query.state.as_deref() else {
        return login_error(auth_session, LoginFail::Auth).await;
    };

    if pending.state != state_param {
        tracing::warn!("oidc callback rejected: state mismatch");
        return login_error(auth_session, LoginFail::Auth).await;
    }

    let Some(code) = query.code else {
        return login_error(auth_session, LoginFail::Auth).await;
    };

    let credentials = OidcCredentials {
        code,
        pkce_verifier: pending.pkce_verifier,
        nonce: pending.nonce,
    };
    let Some(sign_in) = auth.backend.exchange(credentials).await else {
        return login_error(auth_session, LoginFail::Auth).await;
    };
    let user = sign_in.user.clone();

    if auth.access_from_user(&user).is_none() {
        tracing::info!(
            sub = user.sub.as_str(),
            "oidc login refused: no matching role"
        );
        return login_error(auth_session, LoginFail::Forbidden).await;
    }

    let ttl = (sign_in.ends_at() - Timestamp::now().as_second()).max(1);
    auth_session
        .session
        .set_expiry(Some(Expiry::OnInactivity(Duration::seconds(ttl))));

    auth.backend.remember(sign_in).await;

    if let Err(error) = auth_session.login(&user).await {
        tracing::error!(%error, "failed to establish session");
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }

    tracing::info!(sub = user.sub.as_str(), "oidc login succeeded");
    Redirect::to("/login?from=callback").into_response()
}

async fn logout(State(state): State<AppState>, mut auth_session: AuthSession) -> impl IntoResponse {
    let user = match auth_session.logout().await {
        Ok(user) => user,
        Err(error) => {
            tracing::error!(%error, "failed to log out");
            return StatusCode::INTERNAL_SERVER_ERROR;
        }
    };

    if let Some(user) = user {
        state.auth.backend.forget(&user.sub).await;
    }

    StatusCode::NO_CONTENT
}

enum LoginFail {
    Auth,
    Forbidden,
}

async fn login_error(auth_session: &mut AuthSession, fail: LoginFail) -> Response {
    if let Err(error) = auth_session.logout().await {
        tracing::error!(%error, "failed to clear session after login error");
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let location = match fail {
        LoginFail::Auth => "/login?error=auth",
        LoginFail::Forbidden => "/login?error=forbidden",
    };
    Redirect::to(location).into_response()
}

fn session_layer(sessions: ExpiringStore, secure: bool, key: Key) -> SessionLayer {
    SessionManagerLayer::new(sessions)
        .with_name(SESSION_COOKIE)
        .with_http_only(true)
        // Lax so the IdP redirect back to /api/auth/callback still sends the session.
        .with_same_site(SameSite::Lax)
        .with_secure(secure)
        .with_path("/")
        .with_signed(key)
}

#[cfg(test)]
mod tests;
