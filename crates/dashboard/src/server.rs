//! The HTTP server: routes, the status feed and server-sent events.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::header::{
    CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, HeaderValue, REFERRER_POLICY,
    X_CONTENT_TYPE_OPTIONS,
};
use axum::http::{HeaderName, StatusCode};
use axum::middleware::{from_fn_with_state, map_response};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, middleware};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};
use tokio_stream::wrappers::WatchStream;
use tokio_stream::{Stream, StreamExt};

use crate::control::{Control, ControlError, PartitionRequest};
use crate::guard::{AllowedHosts, check_control, check_host};
use crate::{APP_JS, EVENTS_PATH, INDEX_HTML, STYLE_CSS};

/// Time between snapshots.
pub const SNAPSHOT_INTERVAL: Duration = Duration::from_millis(250);

/// Largest request body; partition requests are tiny.
const MAX_BODY: usize = 4 * 1024;

/// Only this server's own files, no inline code, no framing (which would allow
/// clickjacking the buttons).
const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; \
                   connect-src 'self'; base-uri 'none'; form-action 'none'; \
                   frame-ancestors 'none'";

struct App<C> {
    control: Arc<C>,
    /// The latest snapshot as JSON. One poller feeds every open page.
    feed: watch::Receiver<String>,
}

impl<C> Clone for App<C> {
    fn clone(&self) -> Self {
        Self {
            control: Arc::clone(&self.control),
            feed: self.feed.clone(),
        }
    }
}

/// Binds the listener, refusing any address that other machines could reach.
///
/// # Errors
///
/// Returns an error if `addr` is not loopback or cannot be bound.
pub async fn bind(addr: SocketAddr) -> io::Result<TcpListener> {
    if !addr.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("the dashboard can kill processes, so it only listens on loopback, not {addr}"),
        ));
    }
    TcpListener::bind(addr).await
}

/// Serves the dashboard on a listener from [`bind`] until the future is
/// dropped or the server fails.
///
/// # Errors
///
/// Returns an error if the server fails.
pub async fn serve<C: Control>(listener: TcpListener, control: Arc<C>) -> io::Result<()> {
    let own = AllowedHosts::for_addr(listener.local_addr()?);
    let (sender, feed) = watch::channel(snapshot_json(control.as_ref()).await);
    let app = App {
        control: Arc::clone(&control),
        feed,
    };
    tokio::select! {
        result = async { axum::serve(listener, router(app, own)).await } => result,
        () = publish(control, sender) => Ok(()),
    }
}

/// Polls the cluster and publishes each snapshot. Never returns.
async fn publish<C: Control>(control: Arc<C>, sender: watch::Sender<String>) {
    let mut ticks = interval(SNAPSHOT_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        sender.send_replace(snapshot_json(control.as_ref()).await);
    }
}

async fn snapshot_json<C: Control>(control: &C) -> String {
    serde_json::to_string(&control.snapshot().await).unwrap_or_else(|error| {
        tracing::error!(%error, "cannot encode the snapshot");
        r#"{"nodes":[],"cuts":[]}"#.to_owned()
    })
}

fn router<C: Control>(app: App<C>, own: AllowedHosts) -> Router {
    let actions = Router::new()
        .route("/nodes/{id}/kill", post(kill::<C>))
        .route("/nodes/{id}/restart", post(restart::<C>))
        .route("/partition", post(partition::<C>))
        .route("/heal", post(heal::<C>))
        .route_layer(from_fn_with_state(own.clone(), check_control))
        .layer(DefaultBodyLimit::max(MAX_BODY));
    Router::new()
        .route("/", get(|| file("text/html; charset=utf-8", INDEX_HTML)))
        .route(
            "/app.js",
            get(|| file("text/javascript; charset=utf-8", APP_JS)),
        )
        .route(
            "/style.css",
            get(|| file("text/css; charset=utf-8", STYLE_CSS)),
        )
        .route(EVENTS_PATH, get(events::<C>))
        .merge(actions)
        .with_state(app)
        .layer(middleware::from_fn_with_state(own, check_host))
        .layer(map_response(harden))
}

async fn file(kind: &'static str, body: &'static str) -> impl IntoResponse {
    ([(CONTENT_TYPE, kind)], body)
}

/// Adds the security headers to every response.
async fn harden(mut response: Response) -> Response {
    let headers: [(HeaderName, &'static str); 4] = [
        (CONTENT_SECURITY_POLICY, CSP),
        (X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (REFERRER_POLICY, "no-referrer"),
        (CACHE_CONTROL, "no-store"),
    ];
    for (name, value) in headers {
        response
            .headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    response
}

async fn events<C: Control>(
    State(app): State<App<C>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    Sse::new(WatchStream::new(app.feed).map(|json| Ok(Event::default().data(json))))
}

async fn kill<C: Control>(State(app): State<App<C>>, Path(id): Path<u64>) -> Response {
    act(app, move |control| control.kill(id)).await
}

async fn restart<C: Control>(State(app): State<App<C>>, Path(id): Path<u64>) -> Response {
    act(app, move |control| control.restart(id)).await
}

async fn partition<C: Control>(
    State(app): State<App<C>>,
    Json(request): Json<PartitionRequest>,
) -> Response {
    act(app, move |control| control.partition(&request)).await
}

async fn heal<C: Control>(State(app): State<App<C>>) -> Response {
    act(app, |control| {
        control.heal();
        Ok(())
    })
    .await
}

/// Runs a control action on a thread that may block and maps its result.
async fn act<C: Control>(
    app: App<C>,
    action: impl FnOnce(&C) -> Result<(), ControlError> + Send + 'static,
) -> Response {
    let result = tokio::task::spawn_blocking(move || action(&app.control)).await;
    let error = match result {
        Ok(Ok(())) => return StatusCode::NO_CONTENT.into_response(),
        Ok(Err(error)) => error,
        Err(error) => ControlError::Failed(error.to_string()),
    };
    let status = match error {
        ControlError::NoSuchNode(_) => StatusCode::NOT_FOUND,
        ControlError::Invalid(_) => StatusCode::BAD_REQUEST,
        ControlError::Conflict(_) => StatusCode::CONFLICT,
        ControlError::Failed(_) => {
            tracing::error!(%error, "control action failed");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    (status, format!("{error}\n")).into_response()
}
