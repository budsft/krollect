use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use url::Url;
use uuid::Uuid;

use crate::error::ApiError;

pub const MAX_PROGRESS_ITEMS: usize = 100;
pub const MAX_CATALOG_ITEMS: usize = 10_000;
pub const MAX_ASSET_HASHES: usize = 10_000;
pub const MAX_GAME_SUMMARY_LOOKUPS: usize = 100;
pub const MAX_ACHIEVEMENT_KEY_LEN: usize = 256;
pub const MAX_STRING_LEN: usize = 8 * 1024;

#[derive(Debug, Clone, Deserialize)]
pub struct ProgressRequest {
    pub source: String,
    #[serde(rename = "sourceGameId")]
    pub source_game_id: String,
    #[serde(default)]
    pub sessions: Vec<SessionInput>,
    #[serde(default, alias = "unlocks")]
    pub achievements: Vec<UnlockInput>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionInput {
    #[serde(rename = "sessionId")]
    pub id: Uuid,
    #[serde(rename = "durationSeconds")]
    pub duration_seconds: i64,
    #[serde(rename = "endedAt")]
    pub ended_at: FlexibleTimestamp,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UnlockInput {
    #[serde(rename = "achievementKey")]
    pub achievement_key: String,
    #[serde(rename = "unlockedAt")]
    pub unlocked_at: Option<FlexibleTimestamp>,
}

/// Current wall-clock time in Unix milliseconds.
pub fn unix_millis_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlexibleTimestamp(pub i64);

impl<'de> Deserialize<'de> for FlexibleTimestamp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct TimestampVisitor;
        impl<'de> serde::de::Visitor<'de> for TimestampVisitor {
            type Value = FlexibleTimestamp;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an RFC3339 timestamp or a non-negative Unix timestamp")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                if value < 0 {
                    Err(E::custom("timestamp must be non-negative"))
                } else {
                    Ok(FlexibleTimestamp(value))
                }
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                i64::try_from(value)
                    .map(FlexibleTimestamp)
                    .map_err(|_| E::custom("timestamp is outside the supported range"))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                let parsed = OffsetDateTime::parse(value, &Rfc3339)
                    .map_err(|_| E::custom("timestamp must be RFC3339"))?;
                let millis = i64::try_from(parsed.unix_timestamp_nanos().div_euclid(1_000_000))
                    .map_err(|_| E::custom("timestamp is outside the supported range"))?;
                // Same rule as numeric timestamps; stored times are non-negative.
                self.visit_i64(millis)
            }
        }
        deserializer.deserialize_any(TimestampVisitor)
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCounts {
    pub inserted: usize,
    pub unchanged: usize,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AchievementCounts {
    pub inserted: usize,
    pub updated: usize,
    pub unchanged: usize,
}

#[derive(Debug, Serialize)]
pub struct ProgressResponse {
    pub sessions: SessionCounts,
    pub achievements: AchievementCounts,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CatalogRequest {
    #[serde(alias = "provenance")]
    pub provider: String,
    #[serde(rename = "fetchedAt")]
    pub fetched_at: FlexibleTimestamp,
    pub completeness: CatalogCompleteness,
    #[serde(alias = "definitions")]
    pub achievements: Vec<AchievementDefinitionInput>,
    #[serde(default, rename = "contentDigest")]
    pub content_digest: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CatalogCompleteness {
    #[default]
    Complete,
    Partial,
    Degraded,
}

impl CatalogCompleteness {
    pub fn is_complete(self) -> bool {
        matches!(self, Self::Complete)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct AchievementDefinitionInput {
    #[serde(alias = "apiName")]
    pub api_name: String,
    #[serde(default, alias = "displayName")]
    pub title: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub hidden: Option<bool>,
    #[serde(default)]
    #[serde(alias = "rarityPercent")]
    pub rarity: Option<f64>,
    #[serde(default, rename = "lockedAssetSha256", alias = "locked_asset_hash")]
    pub locked_asset_hash: Option<String>,
    #[serde(
        default,
        rename = "lockedAssetMimeType",
        alias = "locked_asset_mime_type"
    )]
    pub locked_asset_mime_type: Option<String>,
    #[serde(
        default,
        rename = "lockedAssetSourceUrl",
        alias = "locked_asset_source_url"
    )]
    pub locked_asset_source_url: Option<String>,
    #[serde(default, rename = "unlockedAssetSha256", alias = "unlocked_asset_hash")]
    pub unlocked_asset_hash: Option<String>,
    #[serde(
        default,
        rename = "unlockedAssetMimeType",
        alias = "unlocked_asset_mime_type"
    )]
    pub unlocked_asset_mime_type: Option<String>,
    #[serde(
        default,
        rename = "unlockedAssetSourceUrl",
        alias = "unlocked_asset_source_url"
    )]
    pub unlocked_asset_source_url: Option<String>,
    #[serde(
        default,
        rename = "unlockedAssetIdentifier",
        alias = "unlocked_asset_identifier"
    )]
    pub unlocked_asset_identifier: Option<String>,
    #[serde(default)]
    pub locked_asset: Option<AssetReference>,
    #[serde(default)]
    pub unlocked_asset: Option<AssetReference>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AssetReference {
    pub sha256: String,
    pub mime_type: String,
    #[serde(default, rename = "sourceUrl")]
    pub source_url: Option<String>,
}

impl AchievementDefinitionInput {
    pub fn normalized_assets(&self) -> NormalizedAssets {
        let locked_hash = self
            .locked_asset
            .as_ref()
            .map(|asset| asset.sha256.clone())
            .or_else(|| self.locked_asset_hash.clone());
        let locked_mime = self
            .locked_asset
            .as_ref()
            .map(|asset| asset.mime_type.clone())
            .or_else(|| self.locked_asset_mime_type.clone());
        let unlocked_hash = self
            .unlocked_asset
            .as_ref()
            .map(|asset| asset.sha256.clone())
            .or_else(|| self.unlocked_asset_hash.clone());
        let unlocked_mime = self
            .unlocked_asset
            .as_ref()
            .map(|asset| asset.mime_type.clone())
            .or_else(|| self.unlocked_asset_mime_type.clone());
        let locked_source_url = self
            .locked_asset
            .as_ref()
            .and_then(|asset| asset.source_url.clone())
            .or_else(|| self.locked_asset_source_url.clone());
        let unlocked_source_url = self
            .unlocked_asset
            .as_ref()
            .and_then(|asset| asset.source_url.clone())
            .or_else(|| self.unlocked_asset_source_url.clone());
        let unlocked_identifier = self
            .unlocked_asset_identifier
            .clone()
            .or_else(|| unlocked_source_url.as_deref().and_then(asset_identifier));
        NormalizedAssets {
            locked_hash,
            locked_mime,
            unlocked_hash,
            unlocked_mime,
            locked_source_url,
            unlocked_source_url,
            unlocked_identifier,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct NormalizedAssets {
    pub locked_hash: Option<String>,
    pub locked_mime: Option<String>,
    pub unlocked_hash: Option<String>,
    pub unlocked_mime: Option<String>,
    pub locked_source_url: Option<String>,
    pub unlocked_source_url: Option<String>,
    pub unlocked_identifier: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogResponse {
    pub game: GameRef,
    pub provider: String,
    pub language: String,
    pub revision: i64,
    pub inserted: usize,
    pub updated: usize,
    pub unchanged: usize,
    #[serde(rename = "missingAssetHashes")]
    pub missing_asset_hashes: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct GameRef {
    pub source: String,
    pub source_game_id: String,
}

#[derive(Debug, Deserialize)]
pub struct GameSummaryLookupRequest {
    pub games: Vec<GameRef>,
}

#[derive(Debug, Serialize)]
pub struct GameSummaryLookupResponse {
    pub games: Vec<GameSummary>,
}

#[derive(Debug, Deserialize)]
pub struct MissingAssetsRequest {
    pub hashes: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct MissingAssetsResponse {
    #[serde(rename = "missingAssetHashes")]
    pub missing: Vec<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GameSummary {
    pub source: String,
    pub source_game_id: String,
    pub total_playtime_seconds: i64,
    pub last_played_at: Option<i64>,
    pub achievement_count: i64,
    pub unlocked_achievement_count: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GameListResponse {
    pub games: Vec<GameSummary>,
    pub next_cursor: Option<String>,
}

pub fn validate_game_summary_lookup(
    request: &GameSummaryLookupRequest,
) -> Result<Vec<GameRef>, ApiError> {
    if request.games.len() > MAX_GAME_SUMMARY_LOOKUPS {
        return Err(ApiError::bad_request(
            "too_many_games",
            format!("at most {MAX_GAME_SUMMARY_LOOKUPS} games may be requested"),
        ));
    }
    let mut seen = HashSet::new();
    let mut games = Vec::with_capacity(request.games.len());
    for game in &request.games {
        validate_game(&game.source, &game.source_game_id)?;
        if seen.insert((game.source.as_str(), game.source_game_id.as_str())) {
            games.push(game.clone());
        }
    }
    Ok(games)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionView {
    pub id: Uuid,
    pub duration_seconds: i64,
    pub ended_at: i64,
    pub received_at: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionListResponse {
    pub sessions: Vec<SessionView>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AchievementView {
    pub api_name: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub hidden: bool,
    pub rarity: Option<f64>,
    pub unlocked: bool,
    pub unlocked_at: Option<i64>,
    pub locked_asset_hash: Option<String>,
    pub locked_asset_mime_type: Option<String>,
    pub locked_asset_source_url: Option<String>,
    pub unlocked_asset_hash: Option<String>,
    pub unlocked_asset_mime_type: Option<String>,
    pub unlocked_asset_source_url: Option<String>,
    pub unlocked_asset_identifier: Option<String>,
    pub image_available: bool,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AchievementState {
    Unlocked,
    Locked,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AchievementListResponse {
    pub achievements: Vec<AchievementView>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct GameProgressResponse {
    pub game: GameSummary,
    pub sessions: Vec<SessionView>,
    pub achievements: Vec<AchievementView>,
}

pub fn validate_progress(request: &ProgressRequest) -> Result<(), ApiError> {
    if request.sessions.len() > MAX_PROGRESS_ITEMS {
        return Err(ApiError::bad_request(
            "too_many_sessions",
            format!("at most {MAX_PROGRESS_ITEMS} sessions may be sent"),
        ));
    }
    validate_game(&request.source, &request.source_game_id)?;
    if request.achievements.len() > MAX_PROGRESS_ITEMS {
        return Err(ApiError::bad_request(
            "too_many_achievements",
            format!("at most {MAX_PROGRESS_ITEMS} achievements may be sent"),
        ));
    }
    let mut session_ids = HashSet::new();
    for session in &request.sessions {
        if !session_ids.insert(session.id) {
            continue;
        }
        if session.duration_seconds < 0 {
            return Err(ApiError::bad_request(
                "invalid_duration",
                "duration_seconds must be non-negative",
            ));
        }
    }
    for unlock in &request.achievements {
        validate_achievement_key(&unlock.achievement_key)?;
    }
    Ok(())
}

pub fn validate_catalog(
    source: &str,
    source_game_id: &str,
    language: &str,
    request: &CatalogRequest,
) -> Result<(), ApiError> {
    validate_game(source, source_game_id)?;
    validate_language(language)?;
    if request.provider.is_empty() || request.provider.len() > 128 {
        return Err(ApiError::bad_request(
            "invalid_provider",
            "provider is missing or too long",
        ));
    }
    if request.achievements.len() > MAX_CATALOG_ITEMS {
        return Err(ApiError::bad_request(
            "too_many_definitions",
            format!("at most {MAX_CATALOG_ITEMS} definitions may be sent"),
        ));
    }
    let mut names = HashSet::new();
    for definition in &request.achievements {
        validate_achievement_key(&definition.api_name)?;
        if !names.insert(definition.api_name.as_str()) {
            return Err(ApiError::bad_request(
                "duplicate_definition",
                "catalog contains duplicate achievement keys",
            ));
        }
        for value in [&definition.title, &definition.description] {
            if value
                .as_ref()
                .is_some_and(|value| value.len() > MAX_STRING_LEN)
            {
                return Err(ApiError::bad_request(
                    "string_too_long",
                    "catalog text is too long",
                ));
            }
        }
        if definition
            .rarity
            .is_some_and(|rarity| !rarity.is_finite() || !(0.0..=100.0).contains(&rarity))
        {
            return Err(ApiError::bad_request(
                "invalid_rarity",
                "rarity must be finite and between 0 and 100",
            ));
        }
        let assets = definition.normalized_assets();
        validate_asset_ref(assets.locked_hash.as_deref(), assets.locked_mime.as_deref())?;
        validate_asset_ref(
            assets.unlocked_hash.as_deref(),
            assets.unlocked_mime.as_deref(),
        )?;
        for source_url in [assets.locked_source_url, assets.unlocked_source_url]
            .into_iter()
            .flatten()
        {
            if !valid_steam_asset_url(&source_url, source_game_id) {
                return Err(ApiError::bad_request(
                    "invalid_asset_source_url",
                    "asset sourceUrl must be an approved HTTPS Steam achievement image URL",
                ));
            }
        }
        if assets
            .unlocked_identifier
            .as_deref()
            .is_some_and(|value| !valid_asset_identifier(value))
        {
            return Err(ApiError::bad_request(
                "invalid_asset_identifier",
                "unlockedAssetIdentifier is invalid",
            ));
        }
    }
    Ok(())
}

pub fn asset_identifier(source_url: &str) -> Option<String> {
    let url = Url::parse(source_url).ok()?;
    let value = url.path_segments()?.next_back()?;
    valid_asset_identifier(value).then(|| value.to_owned())
}

pub fn valid_asset_identifier(value: &str) -> bool {
    let Some((stem, extension)) = value.rsplit_once('.') else {
        return false;
    };
    !stem.is_empty()
        && stem.len() <= 128
        && stem
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        && matches!(
            extension.to_ascii_lowercase().as_str(),
            "jpg" | "jpeg" | "png"
        )
}

pub fn valid_steam_asset_url(value: &str, app_id: &str) -> bool {
    let Ok(url) = Url::parse(value) else {
        return false;
    };
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return false;
    }
    let allowed_host = url.host_str().is_some_and(|host| {
        matches!(
            host.to_ascii_lowercase().as_str(),
            "cdn.cloudflare.steamstatic.com"
                | "steamcdn-a.akamaihd.net"
                | "shared.akamai.steamstatic.com"
        )
    });
    let segments = url
        .path_segments()
        .map(|segments| segments.collect::<Vec<_>>())
        .unwrap_or_default();
    allowed_host
        && segments.len() == 6
        && segments[..5] == ["steamcommunity", "public", "images", "apps", app_id]
        && valid_asset_identifier(segments[5])
}

pub fn canonical_catalog_digest(request: &CatalogRequest) -> String {
    let mut hasher = Sha256::new();
    hasher.update(request.provider.as_bytes());
    hasher.update([0]);
    hasher.update(request.fetched_at.0.to_be_bytes());
    hasher.update([request.completeness as u8]);
    let mut definitions = request.achievements.clone();
    definitions.sort_by(|left, right| left.api_name.cmp(&right.api_name));
    for definition in &definitions {
        let assets = definition.normalized_assets();
        for field in [
            definition.api_name.as_str(),
            definition.title.as_deref().unwrap_or_default(),
            definition.description.as_deref().unwrap_or_default(),
            assets.locked_hash.as_deref().unwrap_or_default(),
            assets.locked_mime.as_deref().unwrap_or_default(),
            assets.locked_source_url.as_deref().unwrap_or_default(),
            assets.unlocked_hash.as_deref().unwrap_or_default(),
            assets.unlocked_mime.as_deref().unwrap_or_default(),
            assets.unlocked_source_url.as_deref().unwrap_or_default(),
            assets.unlocked_identifier.as_deref().unwrap_or_default(),
        ] {
            hasher.update(field.as_bytes());
            hasher.update([0]);
        }
        hasher.update([definition.hidden.unwrap_or(false) as u8]);
        hasher.update(definition.rarity.unwrap_or(-1.0).to_be_bytes());
    }
    hex::encode(hasher.finalize())
}

fn validate_asset_ref(hash: Option<&str>, mime: Option<&str>) -> Result<(), ApiError> {
    match (hash, mime) {
        (None, None) => Ok(()),
        (Some(hash), Some(mime)) => {
            validate_sha256(hash)?;
            validate_mime(mime)
        }
        _ => Err(ApiError::bad_request(
            "invalid_asset_reference",
            "asset hash and mime_type must be provided together",
        )),
    }
}

pub fn validate_game(source: &str, source_game_id: &str) -> Result<(), ApiError> {
    if source != "steam" {
        return Err(ApiError::bad_request(
            "invalid_source",
            "source must be steam",
        ));
    }
    if source_game_id.is_empty()
        || source_game_id.len() > 20
        || !source_game_id.bytes().all(|byte| byte.is_ascii_digit())
        || source_game_id == "0"
        || source_game_id.starts_with('0')
    {
        return Err(ApiError::bad_request(
            "invalid_source_game_id",
            "source_game_id must be a canonical positive decimal Steam AppID",
        ));
    }
    Ok(())
}

pub fn validate_language(language: &str) -> Result<(), ApiError> {
    if language.is_empty()
        || language.len() > 32
        || !language
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(ApiError::bad_request(
            "invalid_language",
            "language is invalid",
        ));
    }
    Ok(())
}

pub fn validate_achievement_key(key: &str) -> Result<(), ApiError> {
    if key.is_empty() || key.len() > MAX_ACHIEVEMENT_KEY_LEN || key.chars().any(char::is_control) {
        return Err(ApiError::bad_request(
            "invalid_achievement_key",
            "achievement key is empty, too long, or contains a control character",
        ));
    }
    Ok(())
}

pub fn validate_sha256(hash: &str) -> Result<(), ApiError> {
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(ApiError::bad_request(
            "invalid_sha256",
            "sha256 must be 64 lowercase hexadecimal characters",
        ));
    }
    Ok(())
}

pub fn validate_mime(mime: &str) -> Result<(), ApiError> {
    if !matches!(
        mime,
        "image/png" | "image/jpeg" | "image/webp" | "image/gif" | "image/avif"
    ) {
        return Err(ApiError::bad_request(
            "unsupported_mime_type",
            "only supported image mime types may be stored",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(value: serde_json::Value) -> Option<i64> {
        serde_json::from_value::<FlexibleTimestamp>(value)
            .ok()
            .map(|timestamp| timestamp.0)
    }

    #[test]
    fn flexible_timestamps_accept_rfc3339_and_unix_milliseconds() {
        for (input, expected) in [
            ("2026-09-19T00:00:00Z", Some(1_789_776_000_000)),
            ("2026-09-19T00:00:00.123456789Z", Some(1_789_776_000_123)),
            ("2026-09-19T00:00:00.9999Z", Some(1_789_776_000_999)),
            ("2026-09-19T02:00:00+02:00", Some(1_789_776_000_000)),
            ("2026-09-18T17:00:00-07:00", Some(1_789_776_000_000)),
            ("2026-09-19t00:00:00z", Some(1_789_776_000_000)),
            ("1970-01-01T00:00:00Z", Some(0)),
            ("1970-01-01T01:00:00+01:00", Some(0)),
            ("1969-12-31T23:59:59.999Z", None),
            ("1970-01-01T00:00:00+00:01", None),
            ("2026-09-19T00:00Z", None),
            ("2026-09-19T00:00:00", None),
            ("2026-02-30T00:00:00Z", None),
            (" 2026-09-19T00:00:00Z", None),
        ] {
            assert_eq!(parse(serde_json::json!(input)), expected, "{input}");
        }
        assert_eq!(
            parse(serde_json::json!(1_789_776_000_000_u64)),
            Some(1_789_776_000_000)
        );
        assert_eq!(parse(serde_json::json!(-1)), None);
        assert!(unix_millis_now() > 1_789_776_000_000);
    }
}
