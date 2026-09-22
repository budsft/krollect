use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE};
use serde::Deserialize;
use tokio::sync::Mutex;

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
        })
    }

    pub async fn resolve(
        &self,
        db: &Database,
        assets: &AssetStore,
        source: &str,
        app_id: &str,
        language: &str,
        achievement_key: &str,
    ) -> Result<ResolvedImage, ApiError> {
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
            return self
                .legacy_asset(db, assets, stored.asset_hash.as_deref())
                .await;
        }

        match self.refresh_sources(db, source, app_id, language).await {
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
            return;
        }

        let resolver = self.clone();
        let db = db.clone();
        let source = source.to_owned();
        let app_id = app_id.to_owned();
        let language = language.to_owned();
        let achievement_key = achievement_key.to_owned();
        tokio::spawn(async move {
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
                return;
            };
            let cutoff = chrono::Utc::now()
                .timestamp_millis()
                .saturating_sub(SOURCE_REFRESH_AGE_MILLIS);
            if current.refreshed_at.is_some_and(|value| value > cutoff) {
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
                return;
            }
            if resolver
                .refresh_sources(&db, &source, &app_id, &language)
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
        });
    }

    async fn legacy_asset(
        &self,
        db: &Database,
        assets: &AssetStore,
        hash: Option<&str>,
    ) -> Result<ResolvedImage, ApiError> {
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
        for url in urls {
            if let Ok(image) = self.fetch_image(&url, app_id).await {
                return Some(image);
            }
        }
        None
    }

    async fn fetch_image(&self, url: &str, app_id: &str) -> Result<ResolvedImage, ()> {
        if !valid_steam_asset_url(url, app_id) {
            return Err(());
        }
        let response = self.client.get(url).send().await.map_err(|_| ())?;
        if !response.status().is_success() {
            return Err(());
        }
        if response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<usize>().ok())
            .is_some_and(|length| length > MAX_IMAGE_BYTES)
        {
            return Err(());
        }
        let declared = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .map(str::trim)
            .map(ToOwned::to_owned);
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| ())?;
            if bytes.len().saturating_add(chunk.len()) > MAX_IMAGE_BYTES {
                return Err(());
            }
            bytes.extend_from_slice(&chunk);
        }
        let mime_type = sniff_image(&bytes).ok_or(())?;
        if declared.as_deref().is_some_and(|value| value != mime_type) {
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
        let response = self.client.get(url).send().await.map_err(|_| ())?;
        if !response.status().is_success()
            || response
                .headers()
                .get(CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<usize>().ok())
                .is_some_and(|length| length > MAX_METADATA_BYTES)
        {
            return Err(());
        }
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| ())?;
            if body.len().saturating_add(chunk.len()) > MAX_METADATA_BYTES {
                return Err(());
            }
            body.extend_from_slice(&chunk);
        }
        let values = official_sources(&body, app_id)?;
        if values.is_empty() {
            return Err(());
        }
        db.refresh_achievement_image_sources(source, app_id, language, &values)
            .await
            .map_err(|_| ())
    }

    async fn refresh_sources(
        &self,
        db: &Database,
        source: &str,
        app_id: &str,
        language: &str,
    ) -> Result<(), ()> {
        if self
            .refresh_official(db, source, app_id, language)
            .await
            .is_ok()
        {
            return Ok(());
        }
        self.refresh_steam_hunters(db, source, app_id, language)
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
        for endpoint in endpoints {
            let Ok(payload) = self.fetch_json(&endpoint).await else {
                continue;
            };
            let values = steam_hunters_sources(&payload, app_id);
            if values.is_empty() {
                continue;
            }
            return db
                .refresh_achievement_image_sources(source, app_id, language, &values)
                .await
                .map_err(|_| ());
        }
        Err(())
    }

    async fn fetch_json(&self, url: &str) -> Result<serde_json::Value, ()> {
        let response = self.client.get(url).send().await.map_err(|_| ())?;
        if !response.status().is_success()
            || response
                .headers()
                .get(CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<usize>().ok())
                .is_some_and(|length| length > MAX_METADATA_BYTES)
        {
            return Err(());
        }
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| ())?;
            if body.len().saturating_add(chunk.len()) > MAX_METADATA_BYTES {
                return Err(());
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|_| ())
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
