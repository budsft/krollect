use std::{cmp::Ordering, collections::BTreeMap, time::Duration};

use chrono::Utc;
use sqlx::{
    Row, Sqlite, SqlitePool, Transaction,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteSynchronous},
};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::{
    error::ApiError,
    models::{
        AchievementCounts, AchievementListResponse, AchievementState, AchievementView,
        CatalogRequest, CatalogResponse, GameListResponse, GameProgressResponse, GameRef,
        GameSummary, GameSummaryLookupResponse, MissingAssetsResponse, ProgressRequest,
        ProgressResponse, SessionCounts, SessionListResponse, SessionView, asset_identifier,
        canonical_catalog_digest, valid_steam_asset_url, validate_catalog, validate_progress,
        validate_sha256,
    },
};

#[derive(Clone)]
pub struct Database {
    pub pool: SqlitePool,
    pub writer: std::sync::Arc<Semaphore>,
}

#[derive(Debug, Clone)]
pub struct AchievementImageSource {
    pub asset_hash: Option<String>,
    pub source_url: Option<String>,
    pub identifier: Option<String>,
    pub refreshed_at: Option<i64>,
}

impl Database {
    pub async fn connect(url: &str) -> Result<Self, ApiError> {
        let options = url
            .parse::<SqliteConnectOptions>()
            .map_err(|error| ApiError::bad_request("invalid_database_url", error.to_string()))?
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .foreign_keys(true)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .min_connections(1)
            .max_connections(8)
            .acquire_timeout(Duration::from_secs(6))
            .connect_with(options)
            .await?;
        sqlx::migrate!("./migrations").run(&pool).await?;
        Ok(Self {
            pool,
            writer: std::sync::Arc::new(Semaphore::new(1)),
        })
    }

    pub async fn ping(&self) -> Result<(), ApiError> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    /// Convert legacy hash-backed definitions when their retained Steam URL
    /// is sufficient for independent recovery. Definitions without a usable
    /// URL remain untouched so their stored bytes stay available.
    pub async fn migrate_recoverable_asset_references(&self) -> Result<u64, ApiError> {
        let _permit = self
            .writer
            .acquire()
            .await
            .map_err(|_| ApiError::Internal)?;
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(
            "SELECT d.rowid AS definition_rowid, g.source_game_id, d.unlocked_asset_source_url
               FROM achievement_definitions d
               JOIN catalogs c ON c.id = d.catalog_id
               JOIN games g ON g.id = c.game_id
              WHERE d.unlocked_asset_source_url IS NOT NULL",
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut migrated = 0;
        for row in rows {
            let rowid: i64 = row.get("definition_rowid");
            let app_id: String = row.get("source_game_id");
            let source_url: String = row.get("unlocked_asset_source_url");
            if !valid_steam_asset_url(&source_url, &app_id) {
                continue;
            }
            let Some(identifier) = asset_identifier(&source_url) else {
                continue;
            };
            let result = sqlx::query(
                "UPDATE achievement_definitions
                    SET unlocked_asset_identifier = ?1,
                        unlocked_asset_hash = NULL, unlocked_asset_mime_type = NULL,
                        locked_asset_hash = NULL, locked_asset_mime_type = NULL
                  WHERE rowid = ?2 AND (
                        unlocked_asset_identifier IS NOT ?1
                        OR unlocked_asset_hash IS NOT NULL
                        OR locked_asset_hash IS NOT NULL
                  )",
            )
            .bind(identifier)
            .bind(rowid)
            .execute(&mut *tx)
            .await?;
            migrated += result.rows_affected();
        }
        tx.commit().await?;
        Ok(migrated)
    }

    pub async fn orphan_asset_hashes(&self) -> Result<Vec<String>, ApiError> {
        let rows = sqlx::query(
            "SELECT a.sha256 FROM assets a
              WHERE NOT EXISTS (
                    SELECT 1 FROM achievement_definitions d
                     WHERE d.unlocked_asset_hash = a.sha256 OR d.locked_asset_hash = a.sha256
              )
              ORDER BY a.sha256",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|row| row.get("sha256")).collect())
    }

    pub async fn delete_orphan_asset_file(
        &self,
        hash: &str,
        path: &std::path::Path,
    ) -> Result<bool, ApiError> {
        validate_sha256(hash)?;
        let _permit = self
            .writer
            .acquire()
            .await
            .map_err(|_| ApiError::Internal)?;
        let mut tx = self.pool.begin().await?;
        let references: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM achievement_definitions
              WHERE unlocked_asset_hash = ?1 OR locked_asset_hash = ?1",
        )
        .bind(hash)
        .fetch_one(&mut *tx)
        .await?;
        if references != 0 {
            tx.rollback().await?;
            return Ok(false);
        }
        match tokio::fs::remove_file(path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(%error, hash, "could not remove orphaned asset bytes");
                tx.rollback().await?;
                return Ok(false);
            }
        }
        sqlx::query("DELETE FROM assets WHERE sha256 = ?1")
            .bind(hash)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    pub async fn ingest_progress(
        &self,
        request: &ProgressRequest,
    ) -> Result<ProgressResponse, ApiError> {
        validate_progress(request)?;
        let _permit = self
            .writer
            .acquire()
            .await
            .map_err(|_| ApiError::Internal)?;
        let mut tx = self.pool.begin().await?;
        let now = Utc::now().timestamp_millis();
        let mut sessions_inserted = 0;
        let mut sessions_unchanged = 0;
        let mut unlocks_inserted = 0;
        let mut unlocks_updated = 0;
        let mut unlocks_unchanged = 0;

        for session in &request.sessions {
            let game_id =
                ensure_game(&mut tx, &request.source, &request.source_game_id, now).await?;
            let existing = sqlx::query(
                "SELECT game_id, duration_seconds, ended_at FROM sessions WHERE id = ?1",
            )
            .bind(session.id.to_string())
            .fetch_optional(&mut *tx)
            .await?;
            match existing {
                None => {
                    sqlx::query(
                        "INSERT INTO sessions(id, game_id, duration_seconds, ended_at, received_at)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                    )
                    .bind(session.id.to_string())
                    .bind(game_id)
                    .bind(session.duration_seconds)
                    .bind(session.ended_at.0)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                    sessions_inserted += 1;
                }
                Some(row) => {
                    let same = row.get::<i64, _>("game_id") == game_id
                        && row.get::<i64, _>("duration_seconds") == session.duration_seconds
                        && row.get::<i64, _>("ended_at") == session.ended_at.0;
                    if !same {
                        return Err(ApiError::conflict(
                            "session_id_reuse",
                            format!(
                                "session {} is already associated with different data",
                                session.id
                            ),
                        ));
                    }
                    sessions_unchanged += 1;
                }
            }
        }

        if !request.sessions.is_empty() {
            let game_id =
                ensure_game(&mut tx, &request.source, &request.source_game_id, now).await?;
            let durations = sqlx::query("SELECT duration_seconds FROM sessions WHERE game_id = ?1")
                .bind(game_id)
                .fetch_all(&mut *tx)
                .await?;
            let mut total = 0_i64;
            for row in durations {
                total = total
                    .checked_add(row.get::<i64, _>("duration_seconds"))
                    .ok_or_else(|| {
                        ApiError::bad_request(
                            "playtime_overflow",
                            "total playtime would exceed the signed 64-bit limit",
                        )
                    })?;
            }
        }

        for unlock in &request.achievements {
            let game_id =
                ensure_game(&mut tx, &request.source, &request.source_game_id, now).await?;
            let existing = sqlx::query(
                "SELECT unlocked_at FROM unlocks WHERE game_id = ?1 AND achievement_key = ?2",
            )
            .bind(game_id)
            .bind(&unlock.achievement_key)
            .fetch_optional(&mut *tx)
            .await?;
            match existing {
                None => {
                    sqlx::query(
                        "INSERT INTO unlocks(game_id, achievement_key, unlocked_at, first_seen_at)
                         VALUES (?1, ?2, ?3, ?4)",
                    )
                    .bind(game_id)
                    .bind(&unlock.achievement_key)
                    .bind(unlock.unlocked_at.map(|time| time.0))
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                    unlocks_inserted += 1;
                }
                Some(row) => {
                    let old = row.get::<Option<i64>, _>("unlocked_at");
                    let new = match (old, unlock.unlocked_at.map(|time| time.0)) {
                        (None, Some(incoming)) => Some(incoming),
                        (Some(existing), Some(incoming)) => Some(existing.min(incoming)),
                        (known, None) => known,
                    };
                    if new != old {
                        sqlx::query(
                            "UPDATE unlocks SET unlocked_at = ?1 WHERE game_id = ?2 AND achievement_key = ?3",
                        )
                        .bind(new)
                        .bind(game_id)
                        .bind(&unlock.achievement_key)
                        .execute(&mut *tx)
                        .await?;
                        unlocks_updated += 1;
                    } else {
                        unlocks_unchanged += 1;
                    }
                }
            }
        }
        tx.commit().await?;
        Ok(ProgressResponse {
            sessions: SessionCounts {
                inserted: sessions_inserted,
                unchanged: sessions_unchanged,
            },
            achievements: AchievementCounts {
                inserted: unlocks_inserted,
                updated: unlocks_updated,
                unchanged: unlocks_unchanged,
            },
        })
    }

    pub async fn ingest_catalog(
        &self,
        source: &str,
        source_game_id: &str,
        language: &str,
        request: &CatalogRequest,
    ) -> Result<CatalogResponse, ApiError> {
        validate_catalog(source, source_game_id, language, request)?;
        let _permit = self
            .writer
            .acquire()
            .await
            .map_err(|_| ApiError::Internal)?;
        let now = Utc::now().timestamp_millis();
        let mut tx = self.pool.begin().await?;
        let game_id = ensure_game(&mut tx, source, source_game_id, now).await?;
        let existing = sqlx::query(
            "SELECT id, revision, content_digest, complete, fetched_at FROM catalogs
             WHERE game_id = ?1 AND language = ?2 AND provider = ?3",
        )
        .bind(game_id)
        .bind(language)
        .bind(&request.provider)
        .fetch_optional(&mut *tx)
        .await?;

        let canonical_digest = canonical_catalog_digest(request);
        if let Some(claimed) = request.content_digest.as_deref() {
            crate::models::validate_sha256(claimed)?;
            if claimed != canonical_digest {
                return Err(ApiError::bad_request(
                    "catalog_digest_mismatch",
                    "contentDigest does not match the normalized catalog",
                ));
            }
        }
        let (catalog_id, old_revision, old_complete, assigned_revision) = if let Some(row) =
            existing
        {
            let old_revision = row.get::<i64, _>("revision");
            let old_digest = row.get::<String, _>("content_digest");
            let fetched_at = request.fetched_at.0;
            let old_fetched_at = row.get::<i64, _>("fetched_at");
            if fetched_at < old_fetched_at {
                return Err(ApiError::conflict(
                    "stale_catalog",
                    "catalog revision is older than the stored revision",
                ));
            }
            if fetched_at == old_fetched_at && canonical_digest != old_digest {
                return Err(ApiError::conflict(
                    "catalog_revision_conflict",
                    "catalog revision already exists with different content",
                ));
            }
            let assigned_revision = if canonical_digest == old_digest {
                old_revision
            } else {
                old_revision + 1
            };
            let old_complete = row.get::<i64, _>("complete") != 0;
            let catalog_id = row.get::<i64, _>("id");
            if assigned_revision != old_revision || fetched_at != old_fetched_at {
                sqlx::query(
                    "UPDATE catalogs SET fetched_at = ?1, complete = ?2, content_digest = ?3, revision = ?4
                     WHERE id = ?5",
                )
                .bind(fetched_at)
                .bind((old_complete || request.completeness.is_complete()) as i64)
                .bind(&canonical_digest)
                .bind(assigned_revision)
                .bind(catalog_id)
                .execute(&mut *tx)
                .await?;
            }
            if assigned_revision != old_revision && request.completeness.is_complete() {
                sqlx::query("DELETE FROM achievement_definitions WHERE catalog_id = ?1")
                    .bind(catalog_id)
                    .execute(&mut *tx)
                    .await?;
            }
            (catalog_id, old_revision, old_complete, assigned_revision)
        } else {
            let result = sqlx::query(
                "INSERT INTO catalogs(game_id, language, provider, fetched_at, complete, content_digest, revision)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            )
            .bind(game_id)
            .bind(language)
            .bind(&request.provider)
            .bind(request.fetched_at.0)
            .bind(request.completeness.is_complete() as i64)
            .bind(&canonical_digest)
            .bind(0_i64)
            .execute(&mut *tx)
            .await?;
            (result.last_insert_rowid(), -1, false, 0)
        };

        let mut inserted = 0;
        let mut updated = 0;
        let mut unchanged = 0;
        for definition in &request.achievements {
            let assets = definition.normalized_assets();
            let existing = sqlx::query(
                    "SELECT title, description, hidden, rarity, locked_asset_hash, locked_asset_mime_type,
                        locked_asset_source_url, unlocked_asset_hash, unlocked_asset_mime_type,
                        unlocked_asset_source_url, unlocked_asset_identifier
                 FROM achievement_definitions WHERE catalog_id = ?1 AND api_name = ?2",
            )
            .bind(catalog_id)
            .bind(&definition.api_name)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(row) = existing {
                let stored_title = row.get::<Option<String>, _>("title");
                let stored_description = row.get::<Option<String>, _>("description");
                let stored_hidden = row.get::<i64, _>("hidden") != 0;
                let stored_rarity = row.get::<Option<f64>, _>("rarity");
                let stored_locked_hash = row.get::<Option<String>, _>("locked_asset_hash");
                let stored_locked_mime = row.get::<Option<String>, _>("locked_asset_mime_type");
                let stored_locked_source_url =
                    row.get::<Option<String>, _>("locked_asset_source_url");
                let stored_unlocked_hash = row.get::<Option<String>, _>("unlocked_asset_hash");
                let stored_unlocked_mime = row.get::<Option<String>, _>("unlocked_asset_mime_type");
                let stored_unlocked_source_url =
                    row.get::<Option<String>, _>("unlocked_asset_source_url");
                let stored_unlocked_identifier =
                    row.get::<Option<String>, _>("unlocked_asset_identifier");
                let title = if request.completeness.is_complete() || definition.title.is_some() {
                    definition.title.clone()
                } else {
                    stored_title
                };
                let description =
                    if request.completeness.is_complete() || definition.description.is_some() {
                        definition.description.clone()
                    } else {
                        stored_description
                    };
                let hidden = if request.completeness.is_complete() || definition.hidden.is_some() {
                    definition.hidden.unwrap_or(false)
                } else {
                    stored_hidden
                };
                let rarity = if request.completeness.is_complete() || definition.rarity.is_some() {
                    definition.rarity
                } else {
                    stored_rarity
                };
                let locked_hash =
                    if request.completeness.is_complete() || assets.locked_hash.is_some() {
                        assets.locked_hash.clone()
                    } else {
                        stored_locked_hash
                    };
                let locked_mime =
                    if request.completeness.is_complete() || assets.locked_mime.is_some() {
                        assets.locked_mime.clone()
                    } else {
                        stored_locked_mime
                    };
                let locked_source_url =
                    if request.completeness.is_complete() || assets.locked_source_url.is_some() {
                        assets.locked_source_url.clone()
                    } else {
                        stored_locked_source_url
                    };
                let unlocked_hash =
                    if request.completeness.is_complete() || assets.unlocked_hash.is_some() {
                        assets.unlocked_hash.clone()
                    } else {
                        stored_unlocked_hash
                    };
                let unlocked_mime =
                    if request.completeness.is_complete() || assets.unlocked_mime.is_some() {
                        assets.unlocked_mime.clone()
                    } else {
                        stored_unlocked_mime
                    };
                let unlocked_source_url =
                    if request.completeness.is_complete() || assets.unlocked_source_url.is_some() {
                        assets.unlocked_source_url.clone()
                    } else {
                        stored_unlocked_source_url
                    };
                let unlocked_identifier =
                    if request.completeness.is_complete() || assets.unlocked_identifier.is_some() {
                        assets.unlocked_identifier.clone()
                    } else {
                        stored_unlocked_identifier
                    };
                let same = row.get::<Option<String>, _>("title") == title
                    && row.get::<Option<String>, _>("description") == description
                    && (row.get::<i64, _>("hidden") != 0) == hidden
                    && row.get::<Option<f64>, _>("rarity") == rarity
                    && row.get::<Option<String>, _>("locked_asset_hash") == locked_hash
                    && row.get::<Option<String>, _>("locked_asset_mime_type") == locked_mime
                    && row.get::<Option<String>, _>("locked_asset_source_url") == locked_source_url
                    && row.get::<Option<String>, _>("unlocked_asset_hash") == unlocked_hash
                    && row.get::<Option<String>, _>("unlocked_asset_mime_type") == unlocked_mime
                    && row.get::<Option<String>, _>("unlocked_asset_source_url")
                        == unlocked_source_url
                    && row.get::<Option<String>, _>("unlocked_asset_identifier")
                        == unlocked_identifier;
                if same {
                    // A fresh catalog confirms that its URL/identifier is
                    // still the provider's current source even when no
                    // user-visible fields changed.
                    sqlx::query(
                        "UPDATE achievement_definitions
                            SET image_source_refreshed_at = ?1
                          WHERE catalog_id = ?2 AND api_name = ?3",
                    )
                    .bind(now)
                    .bind(catalog_id)
                    .bind(&definition.api_name)
                    .execute(&mut *tx)
                    .await?;
                    unchanged += 1;
                } else {
                    sqlx::query(
                        "UPDATE achievement_definitions SET title = ?1, description = ?2, hidden = ?3,
                         rarity = ?4, locked_asset_hash = ?5, locked_asset_mime_type = ?6,
                         locked_asset_source_url = ?7, unlocked_asset_hash = ?8,
                         unlocked_asset_mime_type = ?9, unlocked_asset_source_url = ?10,
                         unlocked_asset_identifier = ?11, image_source_refreshed_at = ?12
                         WHERE catalog_id = ?13 AND api_name = ?14",
                    )
                    .bind(&title)
                    .bind(&description)
                    .bind(hidden as i64)
                    .bind(rarity)
                    .bind(&locked_hash)
                    .bind(&locked_mime)
                    .bind(&locked_source_url)
                    .bind(&unlocked_hash)
                    .bind(&unlocked_mime)
                    .bind(&unlocked_source_url)
                    .bind(&unlocked_identifier)
                    .bind(now)
                    .bind(catalog_id)
                    .bind(&definition.api_name)
                    .execute(&mut *tx)
                    .await?;
                    updated += 1;
                }
            } else {
                sqlx::query(
                    "INSERT INTO achievement_definitions(catalog_id, api_name, title, description, hidden,
                     rarity, locked_asset_hash, locked_asset_mime_type, locked_asset_source_url,
                     unlocked_asset_hash, unlocked_asset_mime_type, unlocked_asset_source_url,
                     unlocked_asset_identifier, image_source_refreshed_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                )
                .bind(catalog_id)
                .bind(&definition.api_name)
                .bind(&definition.title)
                .bind(&definition.description)
                .bind(definition.hidden.unwrap_or(false) as i64)
                .bind(definition.rarity)
                .bind(&assets.locked_hash)
                .bind(&assets.locked_mime)
                .bind(&assets.locked_source_url)
                .bind(&assets.unlocked_hash)
                .bind(&assets.unlocked_mime)
                .bind(&assets.unlocked_source_url)
                .bind(&assets.unlocked_identifier)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                inserted += 1;
            }
        }
        let missing_asset_hashes = missing_assets_for_catalog(&mut tx, catalog_id).await?;
        tx.commit().await?;
        let _ = (old_revision, old_complete);
        Ok(CatalogResponse {
            game: GameRef {
                source: source.to_owned(),
                source_game_id: source_game_id.to_owned(),
            },
            provider: request.provider.clone(),
            language: language.to_owned(),
            revision: assigned_revision,
            inserted,
            updated,
            unchanged,
            missing_asset_hashes,
        })
    }

    pub async fn missing_assets(
        &self,
        hashes: &[String],
    ) -> Result<MissingAssetsResponse, ApiError> {
        let mut missing = Vec::new();
        for hash in hashes {
            let found = sqlx::query("SELECT 1 FROM assets WHERE sha256 = ?1")
                .bind(hash)
                .fetch_optional(&self.pool)
                .await?
                .is_some();
            if !found {
                missing.push(hash.clone());
            }
        }
        Ok(MissingAssetsResponse { missing })
    }

    pub async fn catalog_asset_hashes(
        &self,
        source: &str,
        source_game_id: &str,
        language: &str,
        provider: &str,
    ) -> Result<Vec<String>, ApiError> {
        let rows = sqlx::query(
            "SELECT hash FROM (
                SELECT d.locked_asset_hash AS hash FROM achievement_definitions d
                  JOIN catalogs c ON c.id = d.catalog_id JOIN games g ON g.id = c.game_id
                 WHERE g.source = ?1 AND g.source_game_id = ?2 AND c.language = ?3 AND c.provider = ?4 AND d.locked_asset_hash IS NOT NULL
                UNION
                SELECT d.unlocked_asset_hash AS hash FROM achievement_definitions d
                  JOIN catalogs c ON c.id = d.catalog_id JOIN games g ON g.id = c.game_id
                 WHERE g.source = ?1 AND g.source_game_id = ?2 AND c.language = ?3 AND c.provider = ?4 AND d.unlocked_asset_hash IS NOT NULL
             ) refs ORDER BY hash",
        )
        .bind(source)
        .bind(source_game_id)
        .bind(language)
        .bind(provider)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|row| row.get("hash")).collect())
    }

    pub async fn register_asset(
        &self,
        hash: &str,
        mime_type: &str,
        byte_len: i64,
    ) -> Result<(), ApiError> {
        let _permit = self
            .writer
            .acquire()
            .await
            .map_err(|_| ApiError::Internal)?;
        let result = sqlx::query(
            "INSERT INTO assets(sha256, mime_type, byte_len, created_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(sha256) DO UPDATE SET
               mime_type = excluded.mime_type,
               byte_len = excluded.byte_len",
        )
        .bind(hash)
        .bind(mime_type)
        .bind(byte_len)
        .bind(Utc::now().timestamp_millis())
        .execute(&self.pool)
        .await?;
        let _ = result;
        Ok(())
    }

    pub async fn asset_metadata(&self, hash: &str) -> Result<Option<(String, i64)>, ApiError> {
        Ok(
            sqlx::query("SELECT mime_type, byte_len FROM assets WHERE sha256 = ?1")
                .bind(hash)
                .fetch_optional(&self.pool)
                .await?
                .map(|row| (row.get("mime_type"), row.get("byte_len"))),
        )
    }

    pub async fn list_games(
        &self,
        limit: i64,
        cursor: Option<&str>,
    ) -> Result<GameListResponse, ApiError> {
        let cursor = cursor
            .map(|value| {
                value
                    .parse::<i64>()
                    .map_err(|_| ApiError::bad_request("invalid_cursor", "cursor is invalid"))
            })
            .transpose()?;
        let mut query = String::from(
            "SELECT g.id, g.source, g.source_game_id,
                    COALESCE((SELECT SUM(duration_seconds) FROM sessions s WHERE s.game_id = g.id), 0) AS total_playtime,
                    (SELECT MAX(ended_at) FROM sessions s WHERE s.game_id = g.id) AS last_played,
                    (SELECT COUNT(DISTINCT d.api_name) FROM achievement_definitions d
                       JOIN catalogs c ON c.id = d.catalog_id WHERE c.game_id = g.id) AS achievement_count,
                    (SELECT COUNT(*) FROM unlocks u WHERE u.game_id = g.id) AS unlocked_count
               FROM games g",
        );
        if cursor.is_some() {
            query.push_str(" WHERE g.id > ?1");
        }
        query.push_str(" ORDER BY g.id LIMIT ?");
        let mut sql = sqlx::query(&query);
        if let Some(cursor) = cursor {
            sql = sql.bind(cursor);
        }
        sql = sql.bind(limit);
        let rows = sql.fetch_all(&self.pool).await?;
        let mut games = Vec::with_capacity(rows.len());
        let mut last_id = None;
        for row in rows {
            last_id = Some(row.get::<i64, _>("id"));
            games.push(GameSummary {
                source: row.get("source"),
                source_game_id: row.get("source_game_id"),
                total_playtime_seconds: row.get("total_playtime"),
                last_played_at: row.get("last_played"),
                achievement_count: row.get("achievement_count"),
                unlocked_achievement_count: row.get("unlocked_count"),
            });
        }
        Ok(GameListResponse {
            next_cursor: (games.len() as i64 == limit)
                .then(|| last_id.unwrap_or_default().to_string()),
            games,
        })
    }

    pub async fn game_summary(
        &self,
        source: &str,
        source_game_id: &str,
    ) -> Result<GameSummary, ApiError> {
        let row = sqlx::query(
            "SELECT g.source, g.source_game_id,
                    COALESCE((SELECT SUM(duration_seconds) FROM sessions s WHERE s.game_id = g.id), 0) AS total_playtime,
                    (SELECT MAX(ended_at) FROM sessions s WHERE s.game_id = g.id) AS last_played,
                    (SELECT COUNT(DISTINCT d.api_name) FROM achievement_definitions d JOIN catalogs c ON c.id = d.catalog_id WHERE c.game_id = g.id) AS achievement_count,
                    (SELECT COUNT(*) FROM unlocks u WHERE u.game_id = g.id) AS unlocked_count
               FROM games g WHERE g.source = ?1 AND g.source_game_id = ?2",
        )
        .bind(source)
        .bind(source_game_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| ApiError::not_found("game_not_found", "game was not found"))?;
        Ok(GameSummary {
            source: row.get("source"),
            source_game_id: row.get("source_game_id"),
            total_playtime_seconds: row.get("total_playtime"),
            last_played_at: row.get("last_played"),
            achievement_count: row.get("achievement_count"),
            unlocked_achievement_count: row.get("unlocked_count"),
        })
    }

    pub async fn game_summaries(
        &self,
        games: &[GameRef],
    ) -> Result<GameSummaryLookupResponse, ApiError> {
        if games.is_empty() {
            return Ok(GameSummaryLookupResponse { games: Vec::new() });
        }
        let values = std::iter::repeat_n("(?, ?, ?)", games.len())
            .collect::<Vec<_>>()
            .join(", ");
        let query = format!(
            "WITH requested(position, source, source_game_id) AS (VALUES {values})
             SELECT r.position, g.source, g.source_game_id,
                    COALESCE((SELECT SUM(duration_seconds) FROM sessions s WHERE s.game_id = g.id), 0) AS total_playtime,
                    (SELECT MAX(ended_at) FROM sessions s WHERE s.game_id = g.id) AS last_played,
                    (SELECT COUNT(DISTINCT d.api_name) FROM achievement_definitions d JOIN catalogs c ON c.id = d.catalog_id WHERE c.game_id = g.id) AS achievement_count,
                    (SELECT COUNT(*) FROM unlocks u WHERE u.game_id = g.id) AS unlocked_count
               FROM requested r JOIN games g
                 ON g.source = r.source AND g.source_game_id = r.source_game_id
              ORDER BY r.position"
        );
        let mut sql = sqlx::query(&query);
        for (position, game) in games.iter().enumerate() {
            sql = sql
                .bind(position as i64)
                .bind(&game.source)
                .bind(&game.source_game_id);
        }
        let rows = sql.fetch_all(&self.pool).await?;
        Ok(GameSummaryLookupResponse {
            games: rows
                .into_iter()
                .map(|row| GameSummary {
                    source: row.get("source"),
                    source_game_id: row.get("source_game_id"),
                    total_playtime_seconds: row.get("total_playtime"),
                    last_played_at: row.get("last_played"),
                    achievement_count: row.get("achievement_count"),
                    unlocked_achievement_count: row.get("unlocked_count"),
                })
                .collect(),
        })
    }

    pub async fn game_progress(
        &self,
        source: &str,
        source_game_id: &str,
        language: &str,
    ) -> Result<GameProgressResponse, ApiError> {
        let game = self.game_summary(source, source_game_id).await?;
        let game_id = sqlx::query("SELECT id FROM games WHERE source = ?1 AND source_game_id = ?2")
            .bind(source)
            .bind(source_game_id)
            .fetch_one(&self.pool)
            .await?
            .get::<i64, _>("id");
        let sessions = sqlx::query(
            "SELECT id, duration_seconds, ended_at, received_at FROM sessions
             WHERE game_id = ?1 ORDER BY ended_at DESC, id DESC LIMIT 100",
        )
        .bind(game_id)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|row| SessionView {
            id: Uuid::parse_str(&row.get::<String, _>("id")).unwrap_or_else(|_| Uuid::nil()),
            duration_seconds: row.get("duration_seconds"),
            ended_at: row.get("ended_at"),
            received_at: row.get("received_at"),
        })
        .collect();
        let rows = sqlx::query(
            "SELECT d.api_name, d.title, d.description, d.hidden, d.rarity,
                    d.locked_asset_hash, d.locked_asset_mime_type, d.unlocked_asset_hash,
                    d.locked_asset_source_url, d.unlocked_asset_mime_type,
                    d.unlocked_asset_source_url, d.unlocked_asset_identifier,
                    u.game_id AS unlock_game_id, u.unlocked_at
               FROM catalogs c JOIN achievement_definitions d ON d.catalog_id = c.id
               LEFT JOIN unlocks u ON u.game_id = c.game_id AND u.achievement_key = d.api_name
              WHERE c.game_id = ?1 AND c.language = ?2
              ORDER BY CASE c.provider
                         WHEN 'official_steam' THEN 0
                         WHEN 'steam_hunters' THEN 1
                         WHEN 'steam_community' THEN 2
                         WHEN 'local' THEN 3
                         WHEN 'krotrek' THEN 4
                         ELSE 5
                       END,
                       c.complete DESC, c.fetched_at DESC, c.id DESC, d.api_name",
        )
        .bind(game_id)
        .bind(language)
        .fetch_all(&self.pool)
        .await?;
        let mut achievements = BTreeMap::<String, AchievementView>::new();
        for row in rows {
            let api_name = row.get::<String, _>("api_name");
            let unlocked = row.get::<Option<i64>, _>("unlock_game_id").is_some();
            let unlocked_at = row.get::<Option<i64>, _>("unlocked_at");
            match achievements.entry(api_name.clone()) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(AchievementView {
                        api_name,
                        title: row.get("title"),
                        description: row.get("description"),
                        hidden: row.get::<i64, _>("hidden") != 0,
                        rarity: row.get("rarity"),
                        unlocked,
                        unlocked_at,
                        locked_asset_hash: row.get("locked_asset_hash"),
                        locked_asset_mime_type: row.get("locked_asset_mime_type"),
                        locked_asset_source_url: row.get("locked_asset_source_url"),
                        unlocked_asset_hash: row.get("unlocked_asset_hash"),
                        unlocked_asset_mime_type: row.get("unlocked_asset_mime_type"),
                        unlocked_asset_source_url: row.get("unlocked_asset_source_url"),
                        unlocked_asset_identifier: row.get("unlocked_asset_identifier"),
                        image_available: row
                            .get::<Option<String>, _>("unlocked_asset_hash")
                            .is_some()
                            || row
                                .get::<Option<String>, _>("unlocked_asset_source_url")
                                .is_some()
                            || row
                                .get::<Option<String>, _>("unlocked_asset_identifier")
                                .is_some(),
                    });
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let value = entry.get_mut();
                    value.title = value.title.take().or_else(|| row.get("title"));
                    value.description = value.description.take().or_else(|| row.get("description"));
                    value.rarity = value.rarity.or_else(|| row.get("rarity"));
                    value.locked_asset_hash = value
                        .locked_asset_hash
                        .take()
                        .or_else(|| row.get("locked_asset_hash"));
                    value.locked_asset_mime_type = value
                        .locked_asset_mime_type
                        .take()
                        .or_else(|| row.get("locked_asset_mime_type"));
                    value.locked_asset_source_url = value
                        .locked_asset_source_url
                        .take()
                        .or_else(|| row.get("locked_asset_source_url"));
                    value.unlocked_asset_hash = value
                        .unlocked_asset_hash
                        .take()
                        .or_else(|| row.get("unlocked_asset_hash"));
                    value.unlocked_asset_mime_type = value
                        .unlocked_asset_mime_type
                        .take()
                        .or_else(|| row.get("unlocked_asset_mime_type"));
                    value.unlocked_asset_source_url = value
                        .unlocked_asset_source_url
                        .take()
                        .or_else(|| row.get("unlocked_asset_source_url"));
                    value.unlocked_asset_identifier = value
                        .unlocked_asset_identifier
                        .take()
                        .or_else(|| row.get("unlocked_asset_identifier"));
                    value.image_available = value.image_available
                        || row
                            .get::<Option<String>, _>("unlocked_asset_hash")
                            .is_some()
                        || row
                            .get::<Option<String>, _>("unlocked_asset_source_url")
                            .is_some()
                        || row
                            .get::<Option<String>, _>("unlocked_asset_identifier")
                            .is_some();
                    value.unlocked |= unlocked;
                    value.unlocked_at = match (value.unlocked_at, unlocked_at) {
                        (Some(existing), Some(candidate)) => Some(existing.min(candidate)),
                        (None, candidate) => candidate,
                        (existing, None) => existing,
                    };
                }
            }
        }
        let unlock_rows =
            sqlx::query("SELECT achievement_key, unlocked_at FROM unlocks WHERE game_id = ?1")
                .bind(game_id)
                .fetch_all(&self.pool)
                .await?;
        for row in unlock_rows {
            let api_name = row.get::<String, _>("achievement_key");
            let unlocked_at = row.get::<Option<i64>, _>("unlocked_at");
            achievements
                .entry(api_name.clone())
                .and_modify(|value| {
                    value.unlocked = true;
                    value.unlocked_at = match (value.unlocked_at, unlocked_at) {
                        (Some(existing), Some(candidate)) => Some(existing.min(candidate)),
                        (None, candidate) => candidate,
                        (existing, None) => existing,
                    };
                })
                .or_insert(AchievementView {
                    api_name,
                    title: None,
                    description: None,
                    hidden: false,
                    rarity: None,
                    unlocked: true,
                    unlocked_at,
                    locked_asset_hash: None,
                    locked_asset_mime_type: None,
                    locked_asset_source_url: None,
                    unlocked_asset_hash: None,
                    unlocked_asset_mime_type: None,
                    unlocked_asset_source_url: None,
                    unlocked_asset_identifier: None,
                    image_available: false,
                });
        }
        Ok(GameProgressResponse {
            game,
            sessions,
            achievements: achievements.into_values().collect(),
        })
    }

    pub async fn achievement_page(
        &self,
        source: &str,
        source_game_id: &str,
        language: &str,
        state: AchievementState,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<AchievementListResponse, ApiError> {
        let mut achievements = self
            .game_progress(source, source_game_id, language)
            .await?
            .achievements
            .into_iter()
            .filter(|achievement| {
                achievement.unlocked == matches!(state, AchievementState::Unlocked)
            })
            .collect::<Vec<_>>();
        achievements.sort_by(|left, right| match state {
            AchievementState::Unlocked => right
                .unlocked_at
                .unwrap_or(-1)
                .cmp(&left.unlocked_at.unwrap_or(-1))
                .then_with(|| left.api_name.cmp(&right.api_name)),
            AchievementState::Locked => match (left.rarity, right.rarity) {
                (Some(left_rarity), Some(right_rarity)) => left_rarity
                    .partial_cmp(&right_rarity)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| left.api_name.cmp(&right.api_name)),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => left.api_name.cmp(&right.api_name),
            },
        });
        let offset = match cursor {
            None => 0,
            Some(value) => value
                .strip_prefix("a1-")
                .and_then(|value| usize::from_str_radix(value, 16).ok())
                .ok_or_else(|| ApiError::bad_request("invalid_cursor", "cursor is invalid"))?,
        };
        if offset > achievements.len() {
            return Err(ApiError::bad_request("invalid_cursor", "cursor is invalid"));
        }
        let end = offset.saturating_add(limit).min(achievements.len());
        let next_cursor = (end < achievements.len()).then(|| format!("a1-{end:x}"));
        Ok(AchievementListResponse {
            achievements: achievements[offset..end].to_vec(),
            next_cursor,
        })
    }

    pub async fn achievement_image_source(
        &self,
        source: &str,
        source_game_id: &str,
        language: &str,
        achievement_key: &str,
    ) -> Result<AchievementImageSource, ApiError> {
        let row = sqlx::query(
            "SELECT d.unlocked_asset_hash, d.unlocked_asset_source_url,
                    d.unlocked_asset_identifier, d.image_source_refreshed_at
               FROM games g JOIN catalogs c ON c.game_id = g.id
               JOIN achievement_definitions d ON d.catalog_id = c.id
              WHERE g.source = ?1 AND g.source_game_id = ?2 AND c.language = ?3
                AND d.api_name = ?4
              ORDER BY CASE c.provider
                         WHEN 'official_steam' THEN 0 WHEN 'steam_hunters' THEN 1
                         WHEN 'steam_community' THEN 2 WHEN 'local' THEN 3
                         WHEN 'krotrek' THEN 4 ELSE 5 END,
                       c.complete DESC, c.fetched_at DESC, c.id DESC
              LIMIT 1",
        )
        .bind(source)
        .bind(source_game_id)
        .bind(language)
        .bind(achievement_key)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| ApiError::not_found("achievement_not_found", "achievement was not found"))?;
        Ok(AchievementImageSource {
            asset_hash: row.get("unlocked_asset_hash"),
            source_url: row.get("unlocked_asset_source_url"),
            identifier: row.get("unlocked_asset_identifier"),
            refreshed_at: row.get("image_source_refreshed_at"),
        })
    }

    pub async fn refresh_achievement_image_sources(
        &self,
        source: &str,
        source_game_id: &str,
        language: &str,
        values: &[(String, String, String)],
    ) -> Result<(), ApiError> {
        let _permit = self
            .writer
            .acquire()
            .await
            .map_err(|_| ApiError::Internal)?;
        let mut tx = self.pool.begin().await?;
        let now = Utc::now().timestamp_millis();
        for (api_name, identifier, source_url) in values {
            sqlx::query(
                "UPDATE achievement_definitions
                    SET unlocked_asset_identifier = ?1, unlocked_asset_source_url = ?2,
                        image_source_refreshed_at = ?3
                  WHERE api_name = ?4 AND catalog_id IN (
                        SELECT c.id FROM catalogs c JOIN games g ON g.id = c.game_id
                         WHERE g.source = ?5 AND g.source_game_id = ?6 AND c.language = ?7
                  )",
            )
            .bind(identifier)
            .bind(source_url)
            .bind(now)
            .bind(api_name)
            .bind(source)
            .bind(source_game_id)
            .bind(language)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_sessions(
        &self,
        source: &str,
        source_game_id: &str,
        limit: i64,
        cursor: Option<&str>,
    ) -> Result<SessionListResponse, ApiError> {
        let game_id = sqlx::query("SELECT id FROM games WHERE source = ?1 AND source_game_id = ?2")
            .bind(source)
            .bind(source_game_id)
            .fetch_optional(&self.pool)
            .await?
            .map(|row| row.get::<i64, _>("id"))
            .ok_or_else(|| ApiError::not_found("game_not_found", "game was not found"))?;
        let parsed_cursor = cursor
            .map(|value| {
                let (ended_at, id) = value
                    .split_once(':')
                    .ok_or_else(|| ApiError::bad_request("invalid_cursor", "cursor is invalid"))?;
                let ended_at = ended_at
                    .parse::<i64>()
                    .map_err(|_| ApiError::bad_request("invalid_cursor", "cursor is invalid"))?;
                if Uuid::parse_str(id).is_err() {
                    return Err(ApiError::bad_request("invalid_cursor", "cursor is invalid"));
                }
                Ok((ended_at, id.to_owned()))
            })
            .transpose()?;
        let mut sql = String::from(
            "SELECT id, duration_seconds, ended_at, received_at FROM sessions WHERE game_id = ?1",
        );
        if parsed_cursor.is_some() {
            sql.push_str(" AND (ended_at < ?2 OR (ended_at = ?2 AND id < ?3))");
        }
        sql.push_str(" ORDER BY ended_at DESC, id DESC LIMIT ?");
        let mut query = sqlx::query(&sql).bind(game_id);
        if let Some((ended_at, id)) = &parsed_cursor {
            query = query.bind(ended_at).bind(id);
        }
        query = query.bind(limit);
        let rows = query.fetch_all(&self.pool).await?;
        let mut sessions = Vec::with_capacity(rows.len());
        let mut last_cursor = None;
        for row in rows {
            let id_string = row.get::<String, _>("id");
            let ended_at = row.get::<i64, _>("ended_at");
            last_cursor = Some(format!("{ended_at}:{id_string}"));
            sessions.push(SessionView {
                id: Uuid::parse_str(&id_string).unwrap_or_else(|_| Uuid::nil()),
                duration_seconds: row.get("duration_seconds"),
                ended_at,
                received_at: row.get("received_at"),
            });
        }
        Ok(SessionListResponse {
            next_cursor: (sessions.len() as i64 == limit)
                .then_some(last_cursor)
                .flatten(),
            sessions,
        })
    }
}

async fn ensure_game(
    tx: &mut Transaction<'_, Sqlite>,
    source: &str,
    source_game_id: &str,
    now: i64,
) -> Result<i64, ApiError> {
    sqlx::query("INSERT INTO games(source, source_game_id, created_at) VALUES (?1, ?2, ?3) ON CONFLICT(source, source_game_id) DO NOTHING")
        .bind(source)
        .bind(source_game_id)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    Ok(
        sqlx::query("SELECT id FROM games WHERE source = ?1 AND source_game_id = ?2")
            .bind(source)
            .bind(source_game_id)
            .fetch_one(&mut **tx)
            .await?
            .get("id"),
    )
}

async fn missing_assets_for_catalog(
    tx: &mut Transaction<'_, Sqlite>,
    catalog_id: i64,
) -> Result<Vec<String>, ApiError> {
    let rows = sqlx::query(
        "SELECT hash FROM (
            SELECT locked_asset_hash AS hash FROM achievement_definitions WHERE catalog_id = ?1 AND locked_asset_hash IS NOT NULL
            UNION SELECT unlocked_asset_hash AS hash FROM achievement_definitions WHERE catalog_id = ?1 AND unlocked_asset_hash IS NOT NULL
         ) refs WHERE NOT EXISTS (SELECT 1 FROM assets a WHERE a.sha256 = refs.hash) ORDER BY hash",
    )
    .bind(catalog_id)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.into_iter().map(|row| row.get("hash")).collect())
}
