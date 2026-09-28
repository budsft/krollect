use std::time::Instant;

use axum::{
    extract::{MatchedPath, Request},
    middleware::Next,
    response::Response,
};
use tracing::Instrument;
use uuid::Uuid;

use crate::error::ErrorCode;

/// Logs response readiness, including time spent waiting for a concurrency permit.
/// Bodies, headers, concrete paths, and query strings are deliberately excluded.
pub async fn log_request(request: Request, next: Next) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
        .unwrap_or("<unmatched>");
    let health = matches!(route, "/health/live" | "/health/ready");
    // Retain context even when only warning/error events are enabled.
    // Spans do not emit log lines; completion events retain their own severity.
    let span = tracing::error_span!("request", request_id = %Uuid::new_v4(),
        method = ?request.method().as_str(), route = ?route);
    async move {
        let started = Instant::now();
        tracing::debug!("request started");
        let response = next.run(request).await;
        let status = response.status().as_u16();
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let error_code = response.extensions().get::<ErrorCode>().map(|code| code.0);
        if response.status().is_server_error() {
            tracing::error!(status, elapsed_ms, error_code, "request completed");
        } else if response.status().is_client_error() {
            tracing::warn!(status, elapsed_ms, error_code, "request completed");
        } else if health {
            tracing::debug!(status, elapsed_ms, "request completed");
        } else {
            tracing::info!(status, elapsed_ms, "request completed");
        }
        response
    }
    .instrument(span)
    .await
}
