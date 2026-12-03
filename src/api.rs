use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, FromRequest, Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tower::{ServiceBuilder, limit::GlobalConcurrencyLimitLayer};
use tower_http::limit::RequestBodyLimitLayer;

use crate::{
    AppState,
    assets::MAX_ASSET_BYTES,
    auth::{Auth, Scope},
    error::{ApiError, ErrorCode},
    models::{
        AchievementState, CatalogRequest, GameSummaryLookupRequest, MAX_ASSET_HASHES,
        MissingAssetsRequest, ProgressRequest, validate_achievement_key, validate_game,
        validate_game_summary_lookup, validate_language, validate_sha256,
    },
};

const MAX_CATALOG_BYTES: usize = 4 * 1024 * 1024;

pub fn router(state: AppState) -> Router {
    // Health probes stay outside the request limit so an overloaded but
    // working server is not reported unhealthy and restarted.
    let health = Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .with_state(state.clone())
        .layer(axum::middleware::from_fn(request_timeout));
    Router::new()
        .route("/openapi.json", get(openapi))
        .route(
            "/api/v1/sync/progress",
            post(sync_progress).layer(RequestBodyLimitLayer::new(256 * 1024)),
        )
        .route(
            "/api/v1/games/{source}/{source_game_id}/catalogs/{language}",
            put(upload_catalog).layer(RequestBodyLimitLayer::new(MAX_CATALOG_BYTES)),
        )
        .route(
            "/api/v1/assets/missing",
            post(missing_assets).layer(RequestBodyLimitLayer::new(256 * 1024)),
        )
        .route(
            "/api/v1/assets/{sha256}",
            put(upload_asset)
                .get(download_asset)
                .layer(RequestBodyLimitLayer::new(MAX_ASSET_BYTES)),
        )
        .route("/api/v1/games", get(list_games))
        .route(
            "/api/v1/games/summaries",
            post(game_summaries).layer(RequestBodyLimitLayer::new(64 * 1024)),
        )
        .route("/api/v1/games/{source}/{source_game_id}", get(game_summary))
        .route(
            "/api/v1/games/{source}/{source_game_id}/progress",
            get(game_progress),
        )
        .route(
            "/api/v1/games/{source}/{source_game_id}/sessions",
            get(game_sessions),
        )
        .route(
            "/api/v1/games/{source}/{source_game_id}/achievements",
            get(game_achievements),
        )
        .route(
            "/api/v1/games/{source}/{source_game_id}/achievement-image",
            get(achievement_image),
        )
        .with_state(state)
        .layer(axum::middleware::from_fn(json_payload_too_large))
        .layer(
            // Router layers wrap each route separately, so the limit must use
            // one shared semaphore to bound the whole API rather than each
            // route on its own.
            ServiceBuilder::new()
                .layer(GlobalConcurrencyLimitLayer::new(256))
                .layer(axum::middleware::from_fn(request_timeout)),
        )
        .merge(health)
        // Keep a Router layer boundary here: FromFn otherwise forwards readiness
        // to the limiter before entering the logger, hiding the permit wait.
        .layer(axum::middleware::from_fn(crate::observability::log_request))
        .layer(DefaultBodyLimit::disable())
}

async fn request_timeout(request: axum::extract::Request, next: Next) -> Response {
    match tokio::time::timeout(std::time::Duration::from_secs(30), next.run(request)).await {
        Ok(response) => response,
        Err(_) => ApiError::RequestTimeout.into_response(),
    }
}

/// Body-limit layers and the `Bytes` extractor answer oversized bodies with a
/// plain-text 413; rewrite those into the structured error envelope.
async fn json_payload_too_large(request: axum::extract::Request, next: Next) -> Response {
    let response = next.run(request).await;
    if response.status() == StatusCode::PAYLOAD_TOO_LARGE
        && response.extensions().get::<ErrorCode>().is_none()
    {
        return ApiError::PayloadTooLarge.into_response();
    }
    response
}

struct ApiJson<T>(T);

impl<S, T> FromRequest<S> for ApiJson<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = ApiError;

    async fn from_request(
        request: axum::extract::Request,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        match axum::Json::<T>::from_request(request, state).await {
            Ok(axum::Json(value)) => Ok(Self(value)),
            Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
                Err(ApiError::PayloadTooLarge)
            }
            Err(rejection) => Err(ApiError::bad_request("invalid_json", rejection.body_text())),
        }
    }
}

async fn live() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        database: None,
        assets: None,
    })
}

async fn ready(State(state): State<AppState>) -> Result<Json<HealthResponse>, ApiError> {
    state.db.ping().await?;
    tokio::fs::metadata(state.assets.root())
        .await
        .map_err(|error| {
            tracing::error!(error = ?error, "asset directory is not ready");
            ApiError::Internal
        })?;
    Ok(Json(HealthResponse {
        status: "ok",
        database: Some("ok"),
        assets: Some("ok"),
    }))
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    database: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assets: Option<&'static str>,
}

async fn openapi() -> Response {
    let mut response = Response::new(Body::from(include_str!("../openapi.json")));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

async fn sync_progress(
    State(state): State<AppState>,
    auth: Auth,
    ApiJson(request): ApiJson<ProgressRequest>,
) -> Result<Json<crate::models::ProgressResponse>, ApiError> {
    auth.require(Scope::Ingest)?;
    let response = state.db.ingest_progress(&request).await?;
    tracing::info!(source = ?request.source, game_id = ?request.source_game_id,
        sessions_inserted = response.sessions.inserted,
        sessions_unchanged = response.sessions.unchanged,
        achievements_inserted = response.achievements.inserted,
        achievements_updated = response.achievements.updated,
        achievements_unchanged = response.achievements.unchanged, "progress ingested");
    Ok(Json(response))
}

async fn upload_catalog(
    State(state): State<AppState>,
    auth: Auth,
    Path((source, source_game_id, language)): Path<(String, String, String)>,
    ApiJson(request): ApiJson<CatalogRequest>,
) -> Result<Json<crate::models::CatalogResponse>, ApiError> {
    auth.require(Scope::Ingest)?;
    let mut response = state
        .db
        .ingest_catalog(&source, &source_game_id, &language, &request)
        .await?;
    // Registered assets only need a cheap presence and size check here; bytes
    // are fully verified on every read and by POST /api/v1/assets/missing.
    let references = state
        .db
        .catalog_asset_refs(&source, &source_game_id, &language, &request.provider)
        .await?;
    let mut missing = Vec::new();
    for (hash, byte_len) in references {
        let present = match byte_len {
            Some(byte_len) => state.assets.is_present(&hash, byte_len).await,
            None => false,
        };
        if !present {
            missing.push(hash);
        }
    }
    response.missing_asset_hashes = missing;
    tracing::info!(source = ?source, game_id = ?source_game_id, language = ?language,
        provider = ?request.provider, revision = response.revision,
        inserted = response.inserted, updated = response.updated, unchanged = response.unchanged,
        missing = response.missing_asset_hashes.len(), "catalog ingested");
    Ok(Json(response))
}

async fn missing_assets(
    State(state): State<AppState>,
    auth: Auth,
    ApiJson(request): ApiJson<MissingAssetsRequest>,
) -> Result<Json<crate::models::MissingAssetsResponse>, ApiError> {
    auth.require(Scope::Ingest)?;
    if request.hashes.len() > MAX_ASSET_HASHES {
        return Err(ApiError::bad_request(
            "too_many_hashes",
            format!("at most {MAX_ASSET_HASHES} hashes may be checked"),
        ));
    }
    for hash in &request.hashes {
        validate_sha256(hash)?;
    }
    let checked = request.hashes.len();
    let mut missing = Vec::new();
    for hash in request.hashes {
        if !state.assets.is_available(&state.db, &hash).await {
            missing.push(hash);
        }
    }
    tracing::info!(checked, missing = missing.len(), "assets reconciled");
    Ok(Json(crate::models::MissingAssetsResponse { missing }))
}

async fn upload_asset(
    State(state): State<AppState>,
    auth: Auth,
    Path(sha256): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    auth.require(Scope::Ingest)?;
    validate_sha256(&sha256)?;
    let mime_type = headers
        .get(header::CONTENT_TYPE)
        .ok_or_else(|| ApiError::bad_request("missing_content_type", "Content-Type is required"))?
        .to_str()
        .map_err(|_| ApiError::bad_request("invalid_content_type", "Content-Type is invalid"))?;
    if mime_type.contains(';') {
        return Err(ApiError::bad_request(
            "invalid_content_type",
            "Content-Type must be a supported image mime type without parameters",
        ));
    }
    state
        .assets
        .put(&state.db, &sha256, mime_type, &body)
        .await?;
    Ok(StatusCode::OK)
}

async fn download_asset(
    State(state): State<AppState>,
    auth: Auth,
    Path(sha256): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    auth.require(Scope::Read)?;
    let (mime_type, bytes) = state.assets.read(&state.db, &sha256).await?;
    let etag = format!("\"{sha256}\"");
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == etag)
    {
        let mut response = StatusCode::NOT_MODIFIED.into_response();
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("private, max-age=31536000, immutable"),
        );
        response.headers_mut().insert(
            header::ETAG,
            HeaderValue::from_str(&etag).map_err(|_| ApiError::Internal)?,
        );
        return Ok(response);
    }
    let mut response = Response::new(Body::from(bytes));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&mime_type).map_err(|_| ApiError::Internal)?,
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=31536000, immutable"),
    );
    response.headers_mut().insert(
        header::ETAG,
        HeaderValue::from_str(&etag).map_err(|_| ApiError::Internal)?,
    );
    Ok(response)
}

#[derive(Debug, Deserialize)]
struct Pagination {
    #[serde(default = "default_limit")]
    limit: i64,
    cursor: Option<String>,
}

fn default_limit() -> i64 {
    50
}

async fn list_games(
    State(state): State<AppState>,
    auth: Auth,
    Query(query): Query<Pagination>,
) -> Result<Json<crate::models::GameListResponse>, ApiError> {
    auth.require(Scope::Read)?;
    if !(1..=100).contains(&query.limit) {
        return Err(ApiError::bad_request(
            "invalid_limit",
            "limit must be between 1 and 100",
        ));
    }
    Ok(Json(
        state
            .db
            .list_games(query.limit, query.cursor.as_deref())
            .await?,
    ))
}

async fn game_summaries(
    State(state): State<AppState>,
    auth: Auth,
    ApiJson(request): ApiJson<GameSummaryLookupRequest>,
) -> Result<Json<crate::models::GameSummaryLookupResponse>, ApiError> {
    auth.require(Scope::Read)?;
    let games = validate_game_summary_lookup(&request)?;
    Ok(Json(state.db.game_summaries(&games).await?))
}

async fn game_summary(
    State(state): State<AppState>,
    auth: Auth,
    Path((source, source_game_id)): Path<(String, String)>,
) -> Result<Json<crate::models::GameSummary>, ApiError> {
    auth.require(Scope::Read)?;
    validate_game(&source, &source_game_id)?;
    Ok(Json(state.db.game_summary(&source, &source_game_id).await?))
}

#[derive(Debug, Deserialize)]
struct LanguageQuery {
    #[serde(default = "default_language")]
    language: String,
}

fn default_language() -> String {
    "english".to_owned()
}

async fn game_progress(
    State(state): State<AppState>,
    auth: Auth,
    Path((source, source_game_id)): Path<(String, String)>,
    Query(query): Query<LanguageQuery>,
) -> Result<Json<crate::models::GameProgressResponse>, ApiError> {
    auth.require(Scope::Read)?;
    validate_game(&source, &source_game_id)?;
    validate_language(&query.language)?;
    Ok(Json(
        state
            .db
            .game_progress(&source, &source_game_id, &query.language)
            .await?,
    ))
}

async fn game_sessions(
    State(state): State<AppState>,
    auth: Auth,
    Path((source, source_game_id)): Path<(String, String)>,
    Query(query): Query<Pagination>,
) -> Result<Json<crate::models::SessionListResponse>, ApiError> {
    auth.require(Scope::Read)?;
    validate_game(&source, &source_game_id)?;
    if !(1..=1000).contains(&query.limit) {
        return Err(ApiError::bad_request(
            "invalid_limit",
            "limit must be between 1 and 1000",
        ));
    }
    Ok(Json(
        state
            .db
            .list_sessions(
                &source,
                &source_game_id,
                query.limit,
                query.cursor.as_deref(),
            )
            .await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AchievementPageQuery {
    #[serde(default = "default_language")]
    language: String,
    #[serde(default = "default_achievement_state")]
    state: AchievementState,
    #[serde(default = "default_achievement_limit")]
    limit: usize,
    cursor: Option<String>,
}

fn default_achievement_state() -> AchievementState {
    AchievementState::Unlocked
}

fn default_achievement_limit() -> usize {
    48
}

async fn game_achievements(
    State(state): State<AppState>,
    auth: Auth,
    Path((source, source_game_id)): Path<(String, String)>,
    Query(query): Query<AchievementPageQuery>,
) -> Result<Json<crate::models::AchievementListResponse>, ApiError> {
    auth.require(Scope::Read)?;
    validate_game(&source, &source_game_id)?;
    validate_language(&query.language)?;
    if !(1..=100).contains(&query.limit) {
        return Err(ApiError::bad_request(
            "invalid_limit",
            "limit must be between 1 and 100",
        ));
    }
    Ok(Json(
        state
            .db
            .achievement_page(
                &source,
                &source_game_id,
                &query.language,
                query.state,
                query.limit,
                query.cursor.as_deref(),
            )
            .await?,
    ))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AchievementImageQuery {
    #[serde(default = "default_language")]
    language: String,
    achievement_key: String,
}

async fn achievement_image(
    State(state): State<AppState>,
    auth: Auth,
    Path((source, source_game_id)): Path<(String, String)>,
    Query(query): Query<AchievementImageQuery>,
) -> Result<Response, ApiError> {
    auth.require(Scope::Read)?;
    validate_game(&source, &source_game_id)?;
    validate_language(&query.language)?;
    validate_achievement_key(&query.achievement_key)?;
    let image = state
        .image_resolver
        .resolve(
            &state.db,
            &state.assets,
            &source,
            &source_game_id,
            &query.language,
            &query.achievement_key,
        )
        .await?;
    let mut response = Response::new(Body::from(image.bytes));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(image.mime_type),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=86400"),
    );
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    Ok(response)
}
