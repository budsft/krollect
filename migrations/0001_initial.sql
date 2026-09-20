PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS games (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    source_game_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (source, source_game_id)
);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY NOT NULL,
    game_id INTEGER NOT NULL REFERENCES games(id) ON DELETE CASCADE,
    duration_seconds INTEGER NOT NULL CHECK (duration_seconds >= 0),
    ended_at INTEGER NOT NULL CHECK (ended_at >= 0),
    received_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessions_game_ended ON sessions(game_id, ended_at DESC);

CREATE TABLE IF NOT EXISTS unlocks (
    game_id INTEGER NOT NULL REFERENCES games(id) ON DELETE CASCADE,
    achievement_key TEXT NOT NULL COLLATE BINARY,
    unlocked_at INTEGER,
    first_seen_at INTEGER NOT NULL,
    PRIMARY KEY (game_id, achievement_key)
);

CREATE TABLE IF NOT EXISTS catalogs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    game_id INTEGER NOT NULL REFERENCES games(id) ON DELETE CASCADE,
    language TEXT NOT NULL,
    provider TEXT NOT NULL,
    fetched_at INTEGER NOT NULL,
    complete INTEGER NOT NULL CHECK (complete IN (0, 1)),
    content_digest TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision >= 0),
    UNIQUE (game_id, language, provider)
);

CREATE INDEX IF NOT EXISTS idx_catalogs_game_language ON catalogs(game_id, language);

CREATE TABLE IF NOT EXISTS achievement_definitions (
    catalog_id INTEGER NOT NULL REFERENCES catalogs(id) ON DELETE CASCADE,
    api_name TEXT NOT NULL COLLATE BINARY,
    title TEXT,
    description TEXT,
    hidden INTEGER NOT NULL DEFAULT 0 CHECK (hidden IN (0, 1)),
    rarity REAL,
    locked_asset_hash TEXT,
    locked_asset_mime_type TEXT,
    unlocked_asset_hash TEXT,
    unlocked_asset_mime_type TEXT,
    PRIMARY KEY (catalog_id, api_name)
);

CREATE TABLE IF NOT EXISTS assets (
    sha256 TEXT PRIMARY KEY NOT NULL,
    mime_type TEXT NOT NULL,
    byte_len INTEGER NOT NULL CHECK (byte_len > 0),
    created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_definitions_catalog ON achievement_definitions(catalog_id);

