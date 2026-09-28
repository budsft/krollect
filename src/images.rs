use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE};
use serde::Deserialize;
use tokio::sync::Mutex;
use tracing::{Instrument, instrument::WithSubscriber};

use crate::{
    assets::AssetStore,
    db::Database,
    error::ApiError,
    models::{valid_asset_identifier, valid_steam_asset_url},
};

const MAX_IMAGE_BYTES: usize = 512 * 1024;
const MAX_METADATA_BYTES: usize = 4 * 1024 * 1024;
const FAILURE_BACKOFF: Duration = Duration::from_secs(60 * 60);
const SOURCE_REFRESH_AGE_MILLIS: i64 = 30 * 24 * 60 * 60 * 1_000;
const CDN_HOSTS: [&str; 3] = [
    "cdn.cloudflare.steamstatic.com",
    "steamcdn-a.akamaihd.net",
    "shared.akamai.steamstatic.com",
];

#[derive(Debug)]
pub struct ResolvedImage {
    pub mime_type: &'static str,
    pub bytes: Vec<u8>,
}

#[derive(Clone)]
pub struct ImageResolver {
    client: reqwest::Client,
    app_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    failures: Arc<Mutex<HashMap<String, Instant>>>,
    #[cfg(test)]
    upstream_base: Option<String>,
}

impl ImageResolver {
    pub fn new() -> Result<Self, ApiError> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(8))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("krollect/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| ApiError::Internal)?;
        Ok(Self {
            client,
            app_locks: Arc::new(Mutex::new(HashMap::new())),
            failures: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(test)]
            upstream_base: None,
        })
    }

    #[tracing::instrument(level = "debug", skip_all,
        fields(game_id = ?app_id, language = ?language))]
    pub async fn resolve(
        &self,
        db: &Database,
        assets: &AssetStore,
        source: &str,
        app_id: &str,
        language: &str,
        achievement_key: &str,
    ) -> Result<ResolvedImage, ApiError> {
        tracing::debug!("resolving achievement image");
        let mut stored = db
            .achievement_image_source(source, app_id, language, achievement_key)
            .await?;
        if let Some(image) = self
            .try_candidates(
                app_id,
                stored.source_url.as_deref(),
                stored.identifier.as_deref(),
            )
            .await
        {
            self.refresh_if_stale(
                db,
                source,
                app_id,
                language,
                achievement_key,
                stored.refreshed_at,
            );
            return Ok(image);
        }

        let app_lock = {
            let mut locks = self.app_locks.lock().await;
            locks
                .entry(app_id.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        tracing::debug!("waiting for image refresh lock");
        let _guard = app_lock.lock().await;

        // Another request may have repaired the catalog while this request
        // waited on the per-AppID lock.
        stored = db
            .achievement_image_source(source, app_id, language, achievement_key)
            .await?;
        if let Some(image) = self
            .try_candidates(
                app_id,
                stored.source_url.as_deref(),
                stored.identifier.as_deref(),
            )
            .await
        {
            self.refresh_if_stale(
                db,
                source,
                app_id,
                language,
                achievement_key,
                stored.refreshed_at,
            );
            return Ok(image);
        }

        let retry_key = format!("{app_id}:{language}");
        if self
            .failures
            .lock()
            .await
            .get(&retry_key)
            .is_some_and(|failed| failed.elapsed() < FAILURE_BACKOFF)
        {
            tracing::debug!(reason = "failure_backoff", "image refresh skipped");
            return self
                .legacy_asset(db, assets, stored.asset_hash.as_deref())
                .await;
        }

        match self
            .refresh_sources(db, source, app_id, language, false)
            .await
        {
            Ok(()) => {
                self.failures.lock().await.remove(&retry_key);
                let refreshed = db
                    .achievement_image_source(source, app_id, language, achievement_key)
                    .await?;
                if let Some(image) = self
                    .try_candidates(
                        app_id,
                        refreshed.source_url.as_deref(),
                        refreshed.identifier.as_deref(),
                    )
                    .await
                {
                    return Ok(image);
                }
                self.legacy_asset(db, assets, refreshed.asset_hash.as_deref())
                    .await
            }
            Err(()) => {
                self.failures.lock().await.insert(retry_key, Instant::now());
                self.legacy_asset(db, assets, stored.asset_hash.as_deref())
                    .await
            }
        }
    }

    fn refresh_if_stale(
        &self,
        db: &Database,
        source: &str,
        app_id: &str,
        language: &str,
        achievement_key: &str,
        refreshed_at: Option<i64>,
    ) {
        let cutoff = chrono::Utc::now()
            .timestamp_millis()
            .saturating_sub(SOURCE_REFRESH_AGE_MILLIS);
        if refreshed_at.is_some_and(|value| value > cutoff) {
            tracing::debug!(reason = "fresh_metadata", "image refresh skipped");
            return;
        }

        let resolver = self.clone();
        let db = db.clone();
        let source = source.to_owned();
        let app_id = app_id.to_owned();
        let language = language.to_owned();
        let achievement_key = achievement_key.to_owned();
        tracing::debug!("background image refresh scheduled");
        tokio::spawn(
            async move {
                let app_lock = {
                    let mut locks = resolver.app_locks.lock().await;
                    locks
                        .entry(app_id.clone())
                        .or_insert_with(|| Arc::new(Mutex::new(())))
                        .clone()
                };
                let _guard = app_lock.lock().await;

                let Ok(current) = db
                    .achievement_image_source(&source, &app_id, &language, &achievement_key)
                    .await
                else {
                    tracing::debug!(reason = "metadata_unavailable", "image refresh skipped");
                    return;
                };
                let cutoff = chrono::Utc::now()
                    .timestamp_millis()
                    .saturating_sub(SOURCE_REFRESH_AGE_MILLIS);
                if current.refreshed_at.is_some_and(|value| value > cutoff) {
                    tracing::debug!(reason = "fresh_metadata", "image refresh skipped");
                    return;
                }
                let retry_key = format!("{app_id}:{language}");
                if resolver
                    .failures
                    .lock()
                    .await
                    .get(&retry_key)
                    .is_some_and(|failed| failed.elapsed() < FAILURE_BACKOFF)
                {
                    tracing::debug!(reason = "failure_backoff", "image refresh skipped");
                    return;
                }
                if resolver
                    .refresh_sources(&db, &source, &app_id, &language, true)
                    .await
                    .is_ok()
                {
                    resolver.failures.lock().await.remove(&retry_key);
                } else {
                    resolver
                        .failures
                        .lock()
                        .await
                        .insert(retry_key, Instant::now());
                }
            }
            .in_current_span()
            .with_current_subscriber(),
        );
    }

    async fn legacy_asset(
        &self,
        db: &Database,
        assets: &AssetStore,
        hash: Option<&str>,
    ) -> Result<ResolvedImage, ApiError> {
        tracing::debug!(available = hash.is_some(), "trying legacy asset fallback");
        let Some(hash) = hash else {
            return Err(ApiError::not_found(
                "achievement_image_not_found",
                "achievement image was not found",
            ));
        };
        let (mime, bytes) = assets.read(db, hash).await?;
        let mime_type = match mime.as_str() {
            "image/png" => "image/png",
            "image/jpeg" => "image/jpeg",
            "image/webp" => "image/webp",
            "image/gif" => "image/gif",
            "image/avif" => "image/avif",
            _ => {
                return Err(ApiError::not_found(
                    "achievement_image_not_found",
                    "achievement image was not found",
                ));
            }
        };
        Ok(ResolvedImage { mime_type, bytes })
    }

    async fn try_candidates(
        &self,
        app_id: &str,
        source_url: Option<&str>,
        identifier: Option<&str>,
    ) -> Option<ResolvedImage> {
        let identifier = identifier
            .filter(|value| valid_asset_identifier(value))
            .map(ToOwned::to_owned)
            .or_else(|| source_url.and_then(crate::models::asset_identifier))?;
        let mut urls = Vec::new();
        if source_url.is_some_and(|url| valid_steam_asset_url(url, app_id)) {
            urls.push(source_url.unwrap().to_owned());
        }
        for candidate in candidate_urls(app_id, &identifier) {
            if !urls.contains(&candidate) {
                urls.push(candidate);
            }
        }
        for (attempt, url) in urls.into_iter().enumerate() {
            tracing::debug!(attempt = attempt + 1, "trying image candidate");
            if let Ok(image) = self.fetch_image(&url, app_id).await {
                tracing::debug!(bytes = image.bytes.len(), "image candidate resolved");
                return Some(image);
            }
        }
        tracing::debug!("image candidates exhausted");
        None
    }

    async fn fetch_image(&self, url: &str, app_id: &str) -> Result<ResolvedImage, ()> {
        if !valid_steam_asset_url(url, app_id) {
            tracing::debug!(reason = "invalid_source_url", "image candidate rejected");
            return Err(());
        }
        let (headers, bytes) = self.fetch_bytes(url, "steam_cdn", MAX_IMAGE_BYTES).await?;
        let declared = headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .map(str::trim);
        let mime_type = sniff_image(&bytes).ok_or_else(|| {
            tracing::debug!(
                reason = "invalid_image_signature",
                "image candidate rejected"
            );
        })?;
        if declared.is_some_and(|value| value != mime_type) {
            tracing::debug!(reason = "mime_mismatch", "image candidate rejected");
            return Err(());
        }
        Ok(ResolvedImage { mime_type, bytes })
    }

    async fn refresh_official(
        &self,
        db: &Database,
        source: &str,
        app_id: &str,
        language: &str,
    ) -> Result<(), ()> {
        let url = format!(
            "https://api.steampowered.com/IPlayerService/GetGameAchievements/v1/?appid={app_id}&language={language}&format=json"
        );
        let (_, body) = self
            .fetch_bytes(&url, "steam_official", MAX_METADATA_BYTES)
            .await?;
        let values = official_sources(&body, app_id).map_err(|_| {
            tracing::debug!(
                provider = "steam_official",
                reason = "invalid_metadata",
                "provider metadata rejected"
            );
        })?;
        if values.is_empty() {
            tracing::debug!(
                provider = "steam_official",
                reason = "empty_metadata",
                "provider metadata rejected"
            );
            return Err(());
        }
        db.refresh_achievement_image_sources(source, app_id, language, &values)
            .await
            .map_err(|_| {
                tracing::debug!(
                    provider = "steam_official",
                    reason = "database_error",
                    "provider metadata update failed"
                );
            })
    }

    async fn refresh_sources(
        &self,
        db: &Database,
        source: &str,
        app_id: &str,
        language: &str,
        background: bool,
    ) -> Result<(), ()> {
        let span = tracing::error_span!("image_refresh", game_id = ?app_id, language = ?language, background);
        async {
            let started = Instant::now();
            tracing::info!("image metadata refresh started");
            let result = if self
                .refresh_official(db, source, app_id, language)
                .await
                .is_ok()
            {
                Ok(())
            } else {
                tracing::debug!(
                    provider = "steam_hunters",
                    "trying metadata provider fallback"
                );
                self.refresh_steam_hunters(db, source, app_id, language)
                    .await
            };
            let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
            if result.is_ok() {
                tracing::info!(elapsed_ms, "image metadata refresh completed");
            } else {
                tracing::warn!(
                    elapsed_ms,
                    backoff_seconds = FAILURE_BACKOFF.as_secs(),
                    "image metadata refresh failed"
                );
            }
            result
        }
        .instrument(span)
        .await
    }

    async fn refresh_steam_hunters(
        &self,
        db: &Database,
        source: &str,
        app_id: &str,
        language: &str,
    ) -> Result<(), ()> {
        let endpoints = [
            format!("https://steamhunters.com/api/apps/{app_id}/achievements"),
            format!("https://steamhunters.com/api/steam-games/{app_id}/achievements"),
            format!("https://steamhunters.com/apps/{app_id}/achievements.json"),
        ];
        for (attempt, endpoint) in endpoints.into_iter().enumerate() {
            tracing::debug!(
                provider = "steam_hunters",
                attempt = attempt + 1,
                "trying metadata endpoint"
            );
            let Ok(payload) = self.fetch_json(&endpoint).await else {
                continue;
            };
            let values = steam_hunters_sources(&payload, app_id);
            if values.is_empty() {
                tracing::debug!(
                    provider = "steam_hunters",
                    reason = "empty_metadata",
                    "provider metadata rejected"
                );
                continue;
            }
            return db
                .refresh_achievement_image_sources(source, app_id, language, &values)
                .await
                .map_err(|_| {
                    tracing::debug!(
                        provider = "steam_hunters",
                        reason = "database_error",
                        "provider metadata update failed"
                    );
                });
        }
        Err(())
    }

    async fn fetch_json(&self, url: &str) -> Result<serde_json::Value, ()> {
        let (_, body) = self
            .fetch_bytes(url, "steam_hunters", MAX_METADATA_BYTES)
            .await?;
        serde_json::from_slice(&body).map_err(|_| {
            tracing::debug!(
                provider = "steam_hunters",
                reason = "invalid_json",
                "provider metadata rejected"
            );
        })
    }

    async fn fetch_bytes(
        &self,
        url: &str,
        provider: &'static str,
        max_bytes: usize,
    ) -> Result<(reqwest::header::HeaderMap, Vec<u8>), ()> {
        #[cfg(test)]
        let overridden = self.upstream_base.as_ref().map(|base| {
            let original = url::Url::parse(url).unwrap();
            format!("{base}{}", &original[url::Position::BeforePath..])
        });
        #[cfg(test)]
        let url = overridden.as_deref().unwrap_or(url);
        // Only the hostname is logged; reqwest errors may contain the full URL.
        let host = url::Url::parse(url)
            .ok()
            .and_then(|url| url.host_str().map(ToOwned::to_owned));
        let span = tracing::debug_span!("upstream", provider, host = ?host);
        async {
            let started = Instant::now();
            tracing::debug!("upstream request started");
            let response = self.client.get(url).send().await.map_err(|error| {
                tracing::debug!(
                    reason = upstream_error_reason(&error),
                    "upstream request failed"
                );
            })?;
            let status = response.status().as_u16();
            if !response.status().is_success() {
                tracing::debug!(status, reason = "http_status", "upstream request failed");
                return Err(());
            }
            if response
                .headers()
                .get(CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<usize>().ok())
                .is_some_and(|length| length > max_bytes)
            {
                tracing::debug!(status, reason = "body_too_large", "upstream request failed");
                return Err(());
            }
            let headers = response.headers().clone();
            let mut body = Vec::new();
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|error| {
                    tracing::debug!(
                        status,
                        reason = upstream_error_reason(&error),
                        "upstream request failed"
                    );
                })?;
                if body.len().saturating_add(chunk.len()) > max_bytes {
                    tracing::debug!(status, reason = "body_too_large", "upstream request failed");
                    return Err(());
                }
                body.extend_from_slice(&chunk);
            }
            tracing::debug!(
                status,
                bytes = body.len(),
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                "upstream request completed"
            );
            Ok((headers, body))
        }
        .instrument(span)
        .await
    }
}

fn upstream_error_reason(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect_error"
    } else if error.is_body() || error.is_decode() {
        "body_error"
    } else {
        "network_error"
    }
}

fn candidate_urls(app_id: &str, identifier: &str) -> Vec<String> {
    CDN_HOSTS
        .iter()
        .map(|host| {
            format!("https://{host}/steamcommunity/public/images/apps/{app_id}/{identifier}")
        })
        .collect()
}

fn official_sources(body: &[u8], app_id: &str) -> Result<Vec<(String, String, String)>, ()> {
    let payload: OfficialResponse = serde_json::from_slice(body).map_err(|_| ())?;
    Ok(payload
        .response
        .achievements
        .into_iter()
        .filter_map(|achievement| {
            let identifier = normalize_identifier(&achievement.icon)?;
            let source_url = candidate_urls(app_id, &identifier).into_iter().next()?;
            Some((achievement.internal_name, identifier, source_url))
        })
        .collect())
}

fn steam_hunters_sources(root: &serde_json::Value, app_id: &str) -> Vec<(String, String, String)> {
    let nested = [
        root.get("achievements"),
        root.get("data").and_then(|value| value.get("achievements")),
        root.get("results"),
    ]
    .into_iter()
    .flatten()
    .find(|value| value.is_array() || value.is_object());
    let container = nested.unwrap_or(root);
    let entries = container
        .as_array()
        .map(|items| items.iter().map(|value| (None, value)).collect::<Vec<_>>())
        .or_else(|| {
            container.as_object().map(|items| {
                items
                    .iter()
                    .map(|(key, value)| (Some(key.as_str()), value))
                    .collect::<Vec<_>>()
            })
        });

    let mut values = Vec::new();
    if let Some(entries) = entries {
        for (map_key, value) in entries {
            let Some(object) = value.as_object() else {
                continue;
            };
            let api_name = [
                "internal_name",
                "apiname",
                "api_name",
                "apiName",
                "achievement_key",
                "achievementKey",
                "key",
                "achievement_name",
            ]
            .into_iter()
            .find_map(|key| object.get(key).and_then(serde_json::Value::as_str))
            .or(map_key);
            let icon = [
                "icon",
                "icon_url",
                "iconUnlocked",
                "icon_unlocked",
                "unlocked_icon",
            ]
            .into_iter()
            .find_map(|key| object.get(key).and_then(serde_json::Value::as_str));
            if let (Some(api_name), Some(identifier)) =
                (api_name, icon.and_then(identifier_from_value))
            {
                let source_url = format!(
                    "https://{}/steamcommunity/public/images/apps/{app_id}/{identifier}",
                    CDN_HOSTS[0]
                );
                values.push((api_name.to_owned(), identifier, source_url));
            }
        }
    }
    values
}

fn identifier_from_value(value: &str) -> Option<String> {
    crate::models::asset_identifier(value).or_else(|| normalize_identifier(value))
}

fn normalize_identifier(value: &str) -> Option<String> {
    let value = value.trim();
    let candidate = if value.contains('.') {
        value.to_owned()
    } else {
        format!("{value}.jpg")
    };
    valid_asset_identifier(&candidate).then_some(candidate)
}

fn sniff_image(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("image/jpeg")
    } else {
        None
    }
}

#[derive(Deserialize)]
struct OfficialResponse {
    response: OfficialPayload,
}

#[derive(Deserialize)]
struct OfficialPayload {
    #[serde(default)]
    achievements: Vec<OfficialAchievement>,
}

#[derive(Deserialize)]
struct OfficialAchievement {
    internal_name: String,
    icon: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::{
        Router,
        body::Body,
        http::{StatusCode, Uri},
        response::Response,
    };
    use std::{
        io::Write,
        sync::{
            Mutex as StdMutex,
            atomic::{AtomicBool, Ordering},
        },
    };

    #[derive(Clone, Default)]
    struct Capture(Arc<StdMutex<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl Capture {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[tokio::test]
    async fn resolver_logs_attempts_fallbacks_background_refresh_and_backoff() {
        let capture = Capture::default();
        let writer = capture.clone();
        let dispatch = tracing::Dispatch::new(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_env_filter("krollect=debug")
                .with_writer(move || writer.clone())
                .finish(),
        );
        async {
            let dir = tempfile::tempdir().unwrap();
            let settings = crate::Settings {
                database_url: format!("sqlite://{}", dir.path().join("data.db").display()),
                asset_dir: dir.path().join("assets"), ..Default::default()
            };
            let state = crate::AppState::from_settings(&settings).await.unwrap();
            let catalog = serde_json::from_value(serde_json::json!({
                "provider": "krotrek", "fetchedAt": "2026-09-19T00:00:00Z", "completeness": "complete",
                "achievements": [{"apiName": "A", "unlockedAssetSourceUrl":
                    "https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/apps/480/winner.jpg"}]
            })).unwrap();
            state.db.ingest_catalog("steam", "480", "english", &catalog).await.unwrap();
            let healthy = Arc::new(AtomicBool::new(true));
            let images_ready = Arc::new(AtomicBool::new(false));
            let fixture_health = healthy.clone();
            let fixture_images = images_ready.clone();
            let fixture = Router::new().fallback(move |uri: Uri| {
                let healthy = fixture_health.clone();let images_ready = fixture_images.clone();
                async move {
                    if uri.path() == "/large" {
                        return Response::new(Body::from("0123456789"));
                    }
                    if uri.path() == "/invalid-json" {
                        return Response::new(Body::from("invalid-json-body-secret"));
                    }
                    if healthy.load(Ordering::SeqCst) && uri.path().starts_with("/api/apps/") {
                        images_ready.store(true, Ordering::SeqCst);
                        return Response::new(Body::from(r#"{"achievements":[{"apiName":"A","icon":"winner.jpg"}]}"#));
                    }
                    if healthy.load(Ordering::SeqCst) && images_ready.load(Ordering::SeqCst)
                        && uri.path().starts_with("/steamcommunity/") {
                        return Response::builder().header("content-type", "image/png")
                            .body(Body::from(b"\x89PNG\r\n\x1a\nfixture".to_vec())).unwrap();
                    }
                    Response::builder().status(StatusCode::NOT_FOUND).body(Body::empty()).unwrap()
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap(); });
            let mut resolver = ImageResolver::new().unwrap();
            resolver.upstream_base = Some(base.clone());
            let span = tracing::info_span!("request", request_id = "fixture-request");
            async {
                assert!(resolver.resolve(&state.db, &state.assets, "steam", "480", "english", "achievement-query-secret").await.is_err());
                assert!(resolver.resolve(&state.db, &state.assets, "steam", "480", "english", "A").await.is_ok());
                assert!(resolver.resolve(&state.db, &state.assets, "steam", "480", "english", "A").await.is_ok());
                // An available image with stale metadata schedules a background refresh.
                sqlx::query("UPDATE achievement_definitions SET image_source_refreshed_at = NULL")
                    .execute(&state.db.pool).await.unwrap();
                assert!(resolver.resolve(&state.db, &state.assets, "steam", "480", "english", "A").await.is_ok());
                tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        if capture.text().lines().any(|line| line.contains("background=true") && line.contains("image metadata refresh completed")) {break;}
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }).await.unwrap();
                healthy.store(false, Ordering::SeqCst);
                assert!(resolver.resolve(&state.db, &state.assets, "steam", "480", "english", "A").await.is_err());
                let starts = capture.text().matches("image metadata refresh started").count();
                assert!(resolver.resolve(&state.db, &state.assets, "steam", "480", "english", "A").await.is_err());
                assert_eq!(starts, capture.text().matches("image metadata refresh started").count());
                assert!(resolver.fetch_bytes(&format!("{base}/large?secret=hidden-query"), "fixture", 4).await.is_err());
                assert!(resolver.fetch_json(&format!("{base}/invalid-json")).await.is_err());
            }.instrument(span).await;
            server.abort();
            let logs = capture.text();
            for expected in ["status=404", "http_status", "body_too_large", "invalid_json",
                "trying metadata provider fallback", "trying metadata endpoint", "fresh_metadata",
                "failure_backoff", "trying legacy asset fallback", "image metadata refresh failed"] {
                assert!(logs.contains(expected), "missing {expected}: {logs}");
            }
            for line in logs.lines().filter(|line| line.contains("image metadata refresh") || line.contains("upstream request")) {
                assert!(line.contains("request_id=\"fixture-request\""), "missing correlation: {line}");
            }
            assert!(!logs.contains("achievement-query-secret"));
            assert!(!logs.contains("hidden-query"));
            assert!(!logs.contains("invalid-json-body-secret"));
            assert!(!logs.contains("https://"));
        }.with_subscriber(dispatch).await;
    }

    #[test]
    fn validates_signatures_and_identifiers() {
        assert_eq!(sniff_image(b"\x89PNG\r\n\x1a\nrest"), Some("image/png"));
        assert_eq!(sniff_image(&[0xff, 0xd8, 0xff, 0]), Some("image/jpeg"));
        assert_eq!(
            normalize_identifier("winner"),
            Some("winner.jpg".to_owned())
        );
        assert!(normalize_identifier("../winner").is_none());
        let candidates = candidate_urls("480", "winner.jpg");
        assert_eq!(candidates.len(), 3);
        assert!(candidates[1].contains("steamcdn-a.akamaihd.net"));
        let official = official_sources(
            br#"{"response":{"achievements":[{"internal_name":"FIRST_WIN","icon":"winner"}]}}"#,
            "480",
        )
        .unwrap();
        assert_eq!(official[0].0, "FIRST_WIN");
        assert_eq!(official[0].1, "winner.jpg");
        assert!(official[0].2.contains("/apps/480/winner.jpg"));
        let payload = serde_json::json!({"achievements": [{
            "apiName": "FIRST_WIN",
            "iconUnlocked": "https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/apps/480/winner.jpg"
        }]});
        assert_eq!(
            steam_hunters_sources(&payload, "480"),
            vec![(
                "FIRST_WIN".to_owned(),
                "winner.jpg".to_owned(),
                "https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/apps/480/winner.jpg".to_owned()
            )]
        );
    }
}
