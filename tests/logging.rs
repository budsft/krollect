use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex},
};

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use krollect::{AppState, Settings, api, error::ApiError};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::{ServiceBuilder, ServiceExt, limit::ConcurrencyLimitLayer};
use tracing::instrument::WithSubscriber;
use tracing::{Event, Level, Subscriber, dispatcher::Dispatch, field::Field, field::Visit};
use tracing_subscriber::{
    filter::LevelFilter,
    layer::{Context, Layer},
    prelude::*,
    registry::{LookupSpan, Registry},
};
use uuid::Uuid;

struct TestApp {
    router: Router,
    state: AppState,
    _dir: TempDir,
}

async fn app() -> TestApp {
    let dir = tempfile::tempdir().unwrap();
    let database_url = format!("sqlite://{}", dir.path().join("krollect.db").display());
    let settings = Settings {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        database_url,
        asset_dir: dir.path().join("assets"),
        ingest_token_sha256: Some(hex::encode(Sha256::digest(b"ingest-token"))),
        read_token_sha256: Some(hex::encode(Sha256::digest(b"read-token"))),
        admin_token_sha256: None,
        migrate_legacy_achievement_assets: false,
    };
    let state = AppState::from_settings(&settings).await.unwrap();
    TestApp {
        router: api::router(state.clone()),
        state,
        _dir: dir,
    }
}

#[derive(Clone, Debug)]
struct RecordedEvent {
    level: Level,
    fields: BTreeMap<String, String>,
}

#[derive(Clone, Default)]
struct EventCapture(Arc<Mutex<Vec<RecordedEvent>>>);

impl EventCapture {
    fn events(&self) -> Vec<RecordedEvent> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Default)]
struct FieldVisitor(BTreeMap<String, String>);

impl FieldVisitor {
    fn insert(&mut self, field: &Field, value: impl Into<String>) {
        self.0.insert(field.name().to_owned(), value.into());
    }
}

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, value.to_owned());
    }
}

#[derive(Default)]
struct SpanFields(BTreeMap<String, String>);

impl<S> Layer<S> for EventCapture
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: Context<'_, S>,
    ) {
        let mut visitor = FieldVisitor::default();
        attrs.record(&mut visitor);
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(SpanFields(visitor.0));
        }
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        ctx: Context<'_, S>,
    ) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut visitor = FieldVisitor::default();
        values.record(&mut visitor);
        if let Some(fields) = span.extensions_mut().get_mut::<SpanFields>() {
            fields.0.extend(visitor.0);
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let mut fields = BTreeMap::new();
        if let Some(scope) = ctx.event_scope(event) {
            for span in scope.from_root() {
                if let Some(span_fields) = span.extensions().get::<SpanFields>() {
                    fields.extend(span_fields.0.clone());
                }
            }
        }
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        fields.extend(visitor.0);
        self.0.lock().unwrap().push(RecordedEvent {
            level: *event.metadata().level(),
            fields,
        });
    }
}

fn capture(level: LevelFilter) -> (Dispatch, EventCapture) {
    let events = EventCapture::default();
    let subscriber = Registry::default().with(level).with(events.clone());
    (Dispatch::new(subscriber), events)
}

async fn send(router: Router, request: Request<Body>, dispatch: &Dispatch) -> Response {
    router
        .oneshot(request)
        .with_subscriber(dispatch.clone())
        .await
        .unwrap()
}

fn request(method: Method, uri: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .body(body)
        .unwrap()
}

fn value<'a>(event: &'a RecordedEvent, field: &str) -> Option<&'a str> {
    event.fields.get(field).map(|value| value.trim_matches('"'))
}

fn message(event: &RecordedEvent) -> Option<&str> {
    value(event, "message")
}

fn completions(events: &[RecordedEvent]) -> Vec<&RecordedEvent> {
    events
        .iter()
        .filter(|event| message(event) == Some("request completed"))
        .collect()
}

fn assert_completion(
    event: &RecordedEvent,
    level: Level,
    method: &str,
    route: &str,
    status: StatusCode,
) -> Uuid {
    assert_eq!(event.level, level);
    assert_eq!(value(event, "method"), Some(method));
    assert_eq!(value(event, "route"), Some(route));
    assert_eq!(
        value(event, "status"),
        Some(status.as_u16().to_string().as_str())
    );
    let elapsed_ms = value(event, "elapsed_ms")
        .expect("completion should include elapsed_ms")
        .parse::<f64>()
        .expect("elapsed_ms should be numeric");
    assert!(elapsed_ms.is_finite() && elapsed_ms >= 0.0);
    Uuid::parse_str(value(event, "request_id").expect("completion should include request_id"))
        .expect("request_id should be a UUID")
}

#[tokio::test]
async fn scoped_level_filter_keeps_health_requests_debug_only() {
    let app = app().await;
    let (info_dispatch, info_capture) = capture(LevelFilter::INFO);
    let response = send(
        app.router.clone(),
        request(Method::GET, "/health/live", Body::empty()),
        &info_dispatch,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(completions(&info_capture.events()).is_empty());

    let (debug_dispatch, debug_capture) = capture(LevelFilter::DEBUG);
    let response = send(
        app.router,
        request(Method::GET, "/health/live", Body::empty()),
        &debug_dispatch,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let events = debug_capture.events();
    let completed = completions(&events);
    assert_eq!(completed.len(), 1);
    let request_id = assert_completion(
        completed[0],
        Level::DEBUG,
        "GET",
        "/health/live",
        StatusCode::OK,
    );
    assert!(events.iter().any(|event| {
        event.level == Level::DEBUG
            && value(event, "request_id") == Some(request_id.to_string().as_str())
            && message(event) != Some("request completed")
    }));
    assert!(events.iter().all(|event| event.level == Level::DEBUG));
}

#[tokio::test]
async fn restrictive_filters_keep_request_context_without_emitting_extra_events() {
    let app = app().await;
    for filter in [LevelFilter::WARN, LevelFilter::ERROR] {
        let (dispatch, captured) = capture(filter);
        let response = send(
            app.router.clone(),
            request(Method::GET, "/health/live", Body::empty()),
            &dispatch,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            captured.events().is_empty(),
            "context spans must not emit events"
        );
        let response = send(
            app.router.clone(),
            request(Method::GET, "/api/v1/games", Body::empty()),
            &dispatch,
        )
        .await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        if filter == LevelFilter::WARN {
            let records = captured.events();
            let completed = completions(&records);
            assert_eq!(completed.len(), 1);
            assert_completion(
                completed[0],
                Level::WARN,
                "GET",
                "/api/v1/games",
                StatusCode::UNAUTHORIZED,
            );
        } else {
            assert!(captured.events().is_empty());
            let failing = Router::new()
                .route("/failure", get(|| async { ApiError::Internal }))
                .layer(axum::middleware::from_fn(
                    krollect::observability::log_request,
                ));
            let response = send(
                failing,
                request(Method::GET, "/failure", Body::empty()),
                &dispatch,
            )
            .await;
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let records = captured.events();
            let completed = completions(&records);
            assert_eq!(completed.len(), 1);
            assert_completion(
                completed[0],
                Level::ERROR,
                "GET",
                "/failure",
                StatusCode::INTERNAL_SERVER_ERROR,
            );
        }
    }
}

#[tokio::test]
async fn concurrent_progress_requests_keep_completion_and_operation_ids_correlated() {
    let app = app().await;
    let payload = serde_json::json!({
        "source": "steam",
        "sourceGameId": "480",
        "sessions": [],
        "achievements": []
    });
    let make_request = |token: &str| {
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/sync/progress")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap()
    };
    let (dispatch, events) = capture(LevelFilter::INFO);
    let success = app
        .router
        .clone()
        .oneshot(make_request("ingest-token"))
        .with_subscriber(dispatch.clone());
    let rejected = app
        .router
        .clone()
        .oneshot(make_request("read-token"))
        .with_subscriber(dispatch.clone());
    let (success, rejected) = tokio::join!(success, rejected);
    assert_eq!(success.unwrap().status(), StatusCode::OK);
    assert_eq!(rejected.unwrap().status(), StatusCode::FORBIDDEN);

    let records = events.events();
    let completed = completions(&records);
    assert_eq!(completed.len(), 2);
    let success_event = completed
        .iter()
        .find(|event| value(event, "status") == Some("200"))
        .copied()
        .expect("successful request completion");
    let rejected_event = completed
        .iter()
        .find(|event| value(event, "status") == Some("403"))
        .copied()
        .expect("rejected request completion");
    let success_id = assert_completion(
        success_event,
        Level::INFO,
        "POST",
        "/api/v1/sync/progress",
        StatusCode::OK,
    );
    let rejected_id = assert_completion(
        rejected_event,
        Level::WARN,
        "POST",
        "/api/v1/sync/progress",
        StatusCode::FORBIDDEN,
    );
    assert_ne!(success_id, rejected_id);
    assert_eq!(value(rejected_event, "error_code"), Some("forbidden"));

    let progress_events: Vec<_> = records
        .iter()
        .filter(|event| message(event) == Some("progress ingested"))
        .collect();
    assert_eq!(progress_events.len(), 1);
    assert_eq!(progress_events[0].level, Level::INFO);
    assert_eq!(
        value(progress_events[0], "request_id"),
        Some(success_id.to_string().as_str())
    );
    assert!(records.iter().all(|event| event.level != Level::DEBUG));
}

#[tokio::test]
async fn request_logs_use_matched_routes_and_exclude_untrusted_request_data() {
    let app = app().await;
    let (dispatch, capture) = capture(LevelFilter::INFO);

    let mut dynamic = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/games/steam/987654321?token=query-secret")
        .header("authorization", "Bearer read-token")
        .header("x-private-value", "header-secret")
        .body(Body::empty())
        .unwrap();
    dynamic.headers_mut().insert(
        "x-another-private-value",
        "another-header-secret".parse().unwrap(),
    );
    let response = send(app.router.clone(), dynamic, &dispatch).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let unknown = Request::builder()
        .uri("/unmatched/path-secret?token=query-secret")
        .header("x-private-value", "header-secret")
        .body(Body::empty())
        .unwrap();
    let response = send(app.router.clone(), unknown, &dispatch).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let invalid_body = r#"{"source":"steam","sourceGameId":"body-secret","sessions":"body-injection-canary","achievements":[]}"#;
    let malformed = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/sync/progress?token=query-secret")
        .header("authorization", "Bearer ingest-token")
        .header("x-private-value", "header-secret")
        .header("content-type", "application/json")
        .body(Body::from(invalid_body))
        .unwrap();
    let response = send(app.router.clone(), malformed, &dispatch).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let mut large_body = vec![b'x'; 300 * 1024];
    large_body[.."large-body-canary".len()].copy_from_slice(b"large-body-canary");
    let too_large = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/sync/progress?token=query-secret")
        .header("authorization", "Bearer ingest-token")
        .header("x-private-value", "header-secret")
        .header("content-type", "application/json")
        .body(Body::from(large_body))
        .unwrap();
    let response = send(app.router, too_large, &dispatch).await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let records = capture.events();
    let completed = completions(&records);
    assert_eq!(completed.len(), 4);
    let dynamic_event = completed
        .iter()
        .find(|event| value(event, "route") == Some("/api/v1/games/{source}/{source_game_id}"))
        .copied()
        .expect("dynamic route completion");
    assert_completion(
        dynamic_event,
        Level::WARN,
        "GET",
        "/api/v1/games/{source}/{source_game_id}",
        StatusCode::NOT_FOUND,
    );
    let unmatched_event = completed
        .iter()
        .find(|event| value(event, "route") == Some("<unmatched>"))
        .copied()
        .expect("fallback route completion");
    assert_completion(
        unmatched_event,
        Level::WARN,
        "GET",
        "<unmatched>",
        StatusCode::NOT_FOUND,
    );
    let bad_json_event = completed
        .iter()
        .find(|event| value(event, "error_code") == Some("invalid_json"))
        .copied()
        .expect("invalid JSON completion should preserve its stable error code");
    assert_completion(
        bad_json_event,
        Level::WARN,
        "POST",
        "/api/v1/sync/progress",
        StatusCode::BAD_REQUEST,
    );
    let too_large_event = completed
        .iter()
        .find(|event| value(event, "status") == Some("413"))
        .copied()
        .expect("body limit completion");
    assert_completion(
        too_large_event,
        Level::WARN,
        "POST",
        "/api/v1/sync/progress",
        StatusCode::PAYLOAD_TOO_LARGE,
    );
    assert_eq!(
        value(too_large_event, "error_code"),
        Some("payload_too_large")
    );

    let rendered = format!("{records:?}");
    for secret in [
        "path-secret",
        "/api/v1/games/steam/987654321",
        "query-secret",
        "header-secret",
        "another-header-secret",
        "body-secret",
        "body-injection-canary",
        "large-body-canary",
        "ingest-token",
        "read-token",
    ] {
        assert!(
            !rendered.contains(secret),
            "request log output leaked {secret}"
        );
    }
}

#[tokio::test]
async fn server_errors_are_logged_at_error_level_with_the_response_code() {
    let app = app().await;
    tokio::fs::remove_dir(app.state.assets.root())
        .await
        .unwrap();
    let (dispatch, capture) = capture(LevelFilter::INFO);
    let response = send(
        app.router,
        request(Method::GET, "/health/ready", Body::empty()),
        &dispatch,
    )
    .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let records = capture.events();
    let completed = completions(&records);
    assert_eq!(completed.len(), 1);
    assert_eq!(value(completed[0], "error_code"), Some("internal_error"));
    assert_completion(
        completed[0],
        Level::ERROR,
        "GET",
        "/health/ready",
        StatusCode::INTERNAL_SERVER_ERROR,
    );
}

#[tokio::test]
async fn successful_ingestion_and_asset_operations_emit_info_events() {
    let app = app().await;
    let (dispatch, capture) = capture(LevelFilter::INFO);

    let progress = serde_json::json!({
        "source": "steam",
        "sourceGameId": "480",
        "sessions": [],
        "achievements": []
    });
    let response = send(
        app.router.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/sync/progress")
            .header("authorization", "Bearer ingest-token")
            .header("content-type", "application/json")
            .body(Body::from(progress.to_string()))
            .unwrap(),
        &dispatch,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let image = b"\x89PNG\r\n\x1a\nlogging-fixture";
    let hash = hex::encode(Sha256::digest(image));
    let catalog = serde_json::json!({
        "provider": "krotrek",
        "fetchedAt": "2026-09-19T00:00:00Z",
        "completeness": "complete",
        "achievements": [{
            "apiName": "A",
            "displayName": "Achievement A",
            "lockedAssetSha256": hash,
            "lockedAssetMimeType": "image/png"
        }]
    });
    let response = send(
        app.router.clone(),
        Request::builder()
            .method(Method::PUT)
            .uri("/api/v1/games/steam/480/catalogs/english")
            .header("authorization", "Bearer ingest-token")
            .header("content-type", "application/json")
            .body(Body::from(catalog.to_string()))
            .unwrap(),
        &dispatch,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let missing = serde_json::json!({"hashes": [hash]});
    let response = send(
        app.router.clone(),
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/assets/missing")
            .header("authorization", "Bearer ingest-token")
            .header("content-type", "application/json")
            .body(Body::from(missing.to_string()))
            .unwrap(),
        &dispatch,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let response = send(
        app.router,
        Request::builder()
            .method(Method::PUT)
            .uri(format!("/api/v1/assets/{hash}"))
            .header("authorization", "Bearer ingest-token")
            .header("content-type", "image/png")
            .body(Body::from(image.to_vec()))
            .unwrap(),
        &dispatch,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let records = capture.events();
    for expected_message in [
        "progress ingested",
        "catalog ingested",
        "assets reconciled",
        "asset uploaded",
    ] {
        assert!(
            records.iter().any(|event| {
                message(event) == Some(expected_message) && event.level == Level::INFO
            }),
            "missing INFO operation event {expected_message}: {records:?}"
        );
    }
}

#[tokio::test]
async fn database_writer_wait_timeout_is_reported_as_a_request_timeout() {
    let app = app().await;
    let held_permit = app.state.db.writer.clone().acquire_owned().await.unwrap();
    // The request only waits on the held permit, so a paused clock jumps
    // straight to the 30-second request timeout instead of sleeping through it.
    tokio::time::pause();
    let (dispatch, capture) = capture(LevelFilter::INFO);
    let payload = serde_json::json!({
        "source": "steam",
        "sourceGameId": "480",
        "sessions": [],
        "achievements": []
    });
    let response = send(
        app.router,
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/sync/progress")
            .header("authorization", "Bearer ingest-token")
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap(),
        &dispatch,
    )
    .await;
    drop(held_permit);

    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    let records = capture.events();
    let completed = completions(&records);
    assert_eq!(completed.len(), 1);
    assert_eq!(value(completed[0], "error_code"), Some("request_timeout"));
    assert_completion(
        completed[0],
        Level::WARN,
        "POST",
        "/api/v1/sync/progress",
        StatusCode::REQUEST_TIMEOUT,
    );
}

#[tokio::test]
async fn database_busy_uses_its_stable_code_and_server_error_severity() {
    let router = Router::new()
        .route("/busy", get(|| async { ApiError::Busy.into_response() }))
        .layer(axum::middleware::from_fn(
            krollect::observability::log_request,
        ));
    let (dispatch, capture) = capture(LevelFilter::INFO);
    let response = send(
        router,
        request(Method::GET, "/busy", Body::empty()),
        &dispatch,
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

    let records = capture.events();
    let completed = completions(&records);
    assert_eq!(completed.len(), 1);
    assert_eq!(value(completed[0], "error_code"), Some("database_busy"));
    assert_completion(
        completed[0],
        Level::ERROR,
        "GET",
        "/busy",
        StatusCode::SERVICE_UNAVAILABLE,
    );
}

#[tokio::test]
async fn completion_elapsed_time_includes_waiting_for_a_concurrency_permit() {
    async fn delayed() -> StatusCode {
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        StatusCode::OK
    }

    let router = Router::new()
        .route("/slow", get(delayed))
        .with_state(())
        .layer(ServiceBuilder::new().layer(ConcurrencyLimitLayer::new(1)))
        .layer(axum::middleware::from_fn(
            krollect::observability::log_request,
        ));
    let (dispatch, capture) = capture(LevelFilter::INFO);
    let first = router
        .clone()
        .oneshot(request(Method::GET, "/slow", Body::empty()))
        .with_subscriber(dispatch.clone());
    let second = router
        .oneshot(request(Method::GET, "/slow", Body::empty()))
        .with_subscriber(dispatch.clone());
    let started = std::time::Instant::now();
    let (first, second) = tokio::join!(first, second);
    let wall_elapsed = started.elapsed();
    assert_eq!(first.unwrap().status(), StatusCode::OK);
    assert_eq!(second.unwrap().status(), StatusCode::OK);
    assert!(
        wall_elapsed >= std::time::Duration::from_millis(70),
        "the single-permit limiter should serialize both delayed responses: {wall_elapsed:?}"
    );

    let records = capture.events();
    let completed = completions(&records);
    assert_eq!(completed.len(), 2);
    let elapsed: Vec<f64> = completed
        .iter()
        .map(|event| value(event, "elapsed_ms").unwrap().parse().unwrap())
        .collect();
    assert!(
        elapsed.iter().copied().fold(0.0, f64::max) >= 60.0,
        "at least one request should include the queued wait: {elapsed:?}"
    );
}
