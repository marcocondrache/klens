use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, Response, header};
use axum::middleware;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures::future::{BoxFuture, Shared, try_join_all};
use futures::{FutureExt, StreamExt};
use tokio::net::TcpListener;
use tower::ServiceBuilder;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::compression::CompressionLayer;
use tower_http::sensitive_headers::{
    SetSensitiveRequestHeadersLayer, SetSensitiveResponseHeadersLayer,
};
use tower_http::trace::TraceLayer;
use tracing::Span;

use crate::telemetry::log_http_completed;

pub mod hosts;
#[cfg(test)]
pub(crate) mod testing;
pub mod web;

/// A router and the address it answers on.
pub struct Listener {
    pub router: Router,
    pub bind: SocketAddr,
}

/// Resolves once klens starts to shut down.
type Shutdown = Shared<BoxFuture<'static, ()>>;

/// Binds every listener before it serves any, so a taken port stops startup
/// instead of leaving klens half up.
pub async fn serve(listeners: impl IntoIterator<Item = Listener>) -> Result<()> {
    serve_until(listeners, shutdown_signal()).await
}

async fn serve_until(
    listeners: impl IntoIterator<Item = Listener>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let mut bound = Vec::new();
    for Listener { router, bind } in listeners {
        let listener = TcpListener::bind(bind)
            .await
            .with_context(|| format!("failed to bind {bind}"))?;
        bound.push((listener, router, bind));
    }

    let shutdown = shutdown.boxed().shared();
    let servers = bound.into_iter().map(|(listener, router, bind)| {
        tracing::info!(bind = %bind, "listening");
        axum::serve(listener, with_layers(router, shutdown.clone()))
            .with_graceful_shutdown(shutdown.clone())
            .into_future()
    });
    try_join_all(servers).await?;

    tracing::info!("server stopped");

    Ok(())
}

fn with_layers(router: Router, shutdown: Shutdown) -> Router {
    let sensitive_headers: Arc<[_]> = Arc::new([
        header::AUTHORIZATION,
        header::COOKIE,
        header::PROXY_AUTHORIZATION,
        header::SET_COOKIE,
    ]);

    let layers = ServiceBuilder::new()
        .layer(CatchPanicLayer::new())
        .layer(SetSensitiveRequestHeadersLayer::from_shared(Arc::clone(
            &sensitive_headers,
        )))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &Request<_>| {
                    tracing::info_span!(
                        "http.request",
                        method = %request.method(),
                        path = request.uri().path(),
                        user = tracing::field::Empty,
                    )
                })
                .on_response(|response: &Response<_>, latency: Duration, _span: &Span| {
                    log_http_completed(response.status().as_u16(), latency);
                })
                .on_failure(()),
        )
        .layer(SetSensitiveResponseHeadersLayer::from_shared(
            sensitive_headers,
        ))
        .layer(CompressionLayer::new())
        .layer(middleware::map_response_with_state(
            shutdown,
            end_on_shutdown,
        ));

    router.layer(layers)
}

/// Graceful shutdown waits for every open response, and an event stream never
/// ends on its own. Ending it lets shutdown finish, and the client reconnects.
async fn end_on_shutdown(
    State(shutdown): State<Shutdown>,
    response: Response<Body>,
) -> Response<Body> {
    let is_event_stream = response
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|value| value.as_bytes().starts_with(b"text/event-stream"));
    if !is_event_stream {
        return response;
    }

    let (parts, body) = response.into_parts();
    let body = body.into_data_stream().take_until(shutdown);
    Response::from_parts(parts, Body::from_stream(body))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("received Ctrl+C"),
        _ = terminate => tracing::info!("received SIGTERM"),
    }

    tracing::info!("starting graceful shutdown");
}

#[cfg(test)]
mod tests;
