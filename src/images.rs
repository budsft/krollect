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
    db::{AchievementImageSource, Database},
    error::ApiError,
    models::{valid_asset_identifier, valid_steam_asset_url},
};

const MAX_IMAGE_BYTES: usize = 512 * 1024;
const MAX_METADATA_BYTES: usize = 4 * 1024 * 1024;
/// Back-off after a failed provider metadata refresh for an AppID and language.
const FAILURE_BACKOFF: Duration = Duration::from_secs(60 * 60);
/// Back-off for one CDN URL after it failed, so a hung CDN host is not retried
/// by every request.
const CANDIDATE_FAILURE_BACKOFF: Duration = Duration::from_secs(60);
/// Total time one request may spend trying CDN candidates in one pass.
const CANDIDATE_BUDGET: Duration = Duration::from_secs(5);
/// Total time one provider metadata refresh may take across all providers.
const REFRESH_BUDGET: Duration = Duration::from_secs(8);
/// Longest a request waits for another request's refresh of the same AppID.
const LOCK_WAIT: Duration = Duration::from_secs(8);
/// Provider metadata checked this recently is not fetched again in the foreground.
const RECENT_REFRESH_MILLIS: i64 = 10 * 60 * 1_000;
const SOURCE_REFRESH_AGE_MILLIS: i64 = 30 * 24 * 60 * 60 * 1_000;
/// Expired entries are pruned from the in-memory maps beyond this size.
const MAX_TRACKED_KEYS: usize = 4096;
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

type FailureMap = Arc<Mutex<HashMap<String, Instant>>>;

#[derive(Clone)]
pub struct ImageResolver {
    client: reqwest::Client,
    app_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    failures: FailureMap,
    candidate_failures: FailureMap,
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
            .map_err(|error| {
                tracing::error!(error = ?error, "could not build image resolver HTTP client");
                ApiError::Internal
            })?;
        Ok(Self {
            client,
            app_locks: Arc::new(Mutex::new(HashMap::new())),
            failures: Arc::new(Mutex::new(HashMap::new())),
            candidate_failures: Arc::new(Mutex::new(HashMap::new())),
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
        let stored = db
            .achievement_image_source(source, app_id, language, achievement_key)
            .await?;
        let urls = source_candidates(app_id, &stored);
        if let Some(image) = self.try_candidates(app_id, &urls, false).await {
            self.refresh_if_stale(db, source, app_id, language, achievement_key, &stored);
            return Ok(image);
        }

        let app_lock = self.app_lock(app_id).await;
        tracing::debug!("waiting for image refresh lock");
        let Ok(_guard) = tokio::time::timeout(LOCK_WAIT, app_lock.lock()).await else {
            tracing::debug!(reason = "lock_wait", "image refresh skipped");
            return self
                .legacy_asset(db, assets, stored.asset_hash.as_deref())
                .await;
        };

        // Another request may have repaired the source while this request
        // waited on the per-AppID lock; unchanged sources were just tried.
        let current = db
            .achievement_image_source(source, app_id, language, achievement_key)
            .await?;
        let current_urls = source_candidates(app_id, &current);
        if current_urls != urls
            && let Some(image) = self.try_candidates(app_id, &current_urls, false).await
        {
            return Ok(image);
        }

        let retry_key = format!("{app_id}:{language}");
        if is_recent(&self.failures, &retry_key, FAILURE_BACKOFF).await {
            tracing::debug!(reason = "failure_backoff", "image refresh skipped");
            return self
                .legacy_asset(db, assets, current.asset_hash.as_deref())
                .await;
        }
        if checked_within(current.resolved_at, RECENT_REFRESH_MILLIS) {
            tracing::debug!(reason = "recent_refresh", "image refresh skipped");
            return self
                .legacy_asset(db, assets, current.asset_hash.as_deref())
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
                // Freshly confirmed metadata earns one more attempt even for
                // URLs that recently failed.
                let refreshed_urls = source_candidates(app_id, &refreshed);
                if let Some(image) = self.try_candidates(app_id, &refreshed_urls, true).await {
                    return Ok(image);
                }
                self.legacy_asset(db, assets, refreshed.asset_hash.as_deref())
                    .await
            }
            Err(()) => {
                record(&self.failures, retry_key, FAILURE_BACKOFF).await;
                self.legacy_asset(db, assets, current.asset_hash.as_deref())
                    .await
            }
        }
    }

    async fn app_lock(&self, app_id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.app_locks.lock().await;
        if locks.len() >= MAX_TRACKED_KEYS {
            // Only this map holds an idle lock, so dropping it is safe.
            locks.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        locks
            .entry(app_id.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn refresh_if_stale(
        &self,
        db: &Database,
        source: &str,
        app_id: &str,
        language: &str,
        achievement_key: &str,
        stored: &AchievementImageSource,
    ) {
        if checked_within(last_checked(stored), SOURCE_REFRESH_AGE_MILLIS) {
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
                let app_lock = resolver.app_lock(&app_id).await;
                let _guard = app_lock.lock().await;

                let Ok(current) = db
                    .achievement_image_source(&source, &app_id, &language, &achievement_key)
                    .await
                else {
                    tracing::debug!(reason = "metadata_unavailable", "image refresh skipped");
                    return;
                };
                if checked_within(last_checked(&current), SOURCE_REFRESH_AGE_MILLIS) {
                    tracing::debug!(reason = "fresh_metadata", "image refresh skipped");
                    return;
                }
                let retry_key = format!("{app_id}:{language}");
                if is_recent(&resolver.failures, &retry_key, FAILURE_BACKOFF).await {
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
                    record(&resolver.failures, retry_key, FAILURE_BACKOFF).await;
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

    /// Tries candidate URLs in order within `CANDIDATE_BUDGET`, skipping URLs
    /// that failed within `CANDIDATE_FAILURE_BACKOFF` unless `retry_failed`.
    async fn try_candidates(
        &self,
        app_id: &str,
        urls: &[String],
        retry_failed: bool,
    ) -> Option<ResolvedImage> {
        let deadline = tokio::time::Instant::now() + CANDIDATE_BUDGET;
        for (attempt, url) in urls.iter().enumerate() {
            if !retry_failed
                && is_recent(&self.candidate_failures, url, CANDIDATE_FAILURE_BACKOFF).await
            {
                tracing::debug!(
                    attempt = attempt + 1,
                    reason = "recent_failure",
                    "image candidate skipped"
                );
                continue;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                tracing::debug!(reason = "candidate_budget", "image candidates abandoned");
                return None;
            }
            tracing::debug!(attempt = attempt + 1, "trying image candidate");
            match tokio::time::timeout(remaining, self.fetch_image(url, app_id)).await {
                Ok(Ok(image)) => {
                    self.candidate_failures.lock().await.remove(url);
                    tracing::debug!(bytes = image.bytes.len(), "image candidate resolved");
                    return Some(image);
                }
                Ok(Err(())) => {}
                Err(_) => tracing::debug!(reason = "timeout", "image candidate rejected"),
            }
            record(
                &self.candidate_failures,
                url.clone(),
                CANDIDATE_FAILURE_BACKOFF,
            )
            .await;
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
            let refresh = async {
                if self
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
                }
            };
            let result = tokio::time::timeout(REFRESH_BUDGET, refresh)
                .await
                .unwrap_or_else(|_| {
                    tracing::debug!(
                        reason = "refresh_budget",
                        "image metadata refresh abandoned"
                    );
                    Err(())
                });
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

/// Ordered, de-duplicated CDN URLs for a stored image source. The newer of
/// the catalog source and the resolver-discovered source is tried first.
fn source_candidates(app_id: &str, stored: &AchievementImageSource) -> Vec<String> {
    let catalog = (stored.source_url.as_deref(), stored.identifier.as_deref());
    let resolved = (
        stored.resolved_source_url.as_deref(),
        stored.resolved_identifier.as_deref(),
    );
    let ordered = if stored.resolved_at > stored.refreshed_at {
        [resolved, catalog]
    } else {
        [catalog, resolved]
    };
    let mut urls = Vec::new();
    for (source_url, identifier) in ordered {
        let Some(identifier) = identifier
            .filter(|value| valid_asset_identifier(value))
            .map(ToOwned::to_owned)
            .or_else(|| source_url.and_then(crate::models::asset_identifier))
        else {
            continue;
        };
        let source_url = source_url.filter(|url| valid_steam_asset_url(url, app_id));
        for url in source_url
            .map(ToOwned::to_owned)
            .into_iter()
            .chain(candidate_urls(app_id, &identifier))
        {
            if !urls.contains(&url) {
                urls.push(url);
            }
        }
    }
    urls
}

/// The latest time a catalog upload or the resolver confirmed the source.
fn last_checked(stored: &AchievementImageSource) -> Option<i64> {
    stored.refreshed_at.max(stored.resolved_at)
}

fn checked_within(checked_at: Option<i64>, window_millis: i64) -> bool {
    let cutoff = crate::models::unix_millis_now().saturating_sub(window_millis);
    checked_at.is_some_and(|value| value > cutoff)
}

async fn is_recent(map: &Mutex<HashMap<String, Instant>>, key: &str, ttl: Duration) -> bool {
    map.lock()
        .await
        .get(key)
        .is_some_and(|failed| failed.elapsed() < ttl)
}

async fn record(map: &Mutex<HashMap<String, Instant>>, key: String, ttl: Duration) {
    let mut map = map.lock().await;
    if map.len() >= MAX_TRACKED_KEYS {
        map.retain(|_, failed| failed.elapsed() < ttl);
    }
    map.insert(key, Instant::now());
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
            // Setup logs go to the capture, so print them if setup fails;
            // otherwise the only clue left is a bare `Internal`.
            let state = match crate::AppState::from_settings(&settings).await {
                Ok(state) => state,
                Err(error) => panic!("setup failed: {error:?}\n{}", capture.text()),
            };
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
                sqlx::query("UPDATE achievement_image_sources SET refreshed_at = 0")
                    .execute(&state.db.pool).await.unwrap();
                assert!(resolver.resolve(&state.db, &state.assets, "steam", "480", "english", "A").await.is_ok());
                tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        if capture.text().lines().any(|line| line.contains("background=true") && line.contains("image metadata refresh completed")) {break;}
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }).await.unwrap();
                // Provider results live in the resolver table; catalog rows keep
                // exactly what the client uploaded.
                let (identifier, resolved_at): (Option<String>, i64) = sqlx::query_as(
                    "SELECT identifier, refreshed_at FROM achievement_image_sources WHERE api_name = 'A'")
                    .fetch_one(&state.db.pool).await.unwrap();
                assert_eq!(identifier.as_deref(), Some("winner.jpg"));
                assert!(resolved_at > 0);
                let catalog_refreshed: Option<i64> = sqlx::query_scalar(
                    "SELECT image_source_refreshed_at FROM achievement_definitions WHERE api_name = 'A'")
                    .fetch_one(&state.db.pool).await.unwrap();
                assert_eq!(catalog_refreshed, None);
                healthy.store(false, Ordering::SeqCst);
                // Metadata checked moments ago is not fetched again.
                let starts = capture.text().matches("image metadata refresh started").count();
                assert!(resolver.resolve(&state.db, &state.assets, "steam", "480", "english", "A").await.is_err());
                assert_eq!(starts, capture.text().matches("image metadata refresh started").count());
                sqlx::query("UPDATE achievement_image_sources SET refreshed_at = 0")
                    .execute(&state.db.pool).await.unwrap();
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
                "failure_backoff", "trying legacy asset fallback", "image metadata refresh failed",
                "recent_refresh", "recent_failure"] {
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
