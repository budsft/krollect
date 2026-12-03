-- Image sources discovered by the resolver from provider metadata. Catalog
-- definitions keep exactly what clients uploaded. A row with a NULL
-- identifier records that the provider was checked but had no image.
CREATE TABLE IF NOT EXISTS achievement_image_sources (
    game_id INTEGER NOT NULL REFERENCES games(id) ON DELETE CASCADE,
    language TEXT NOT NULL,
    api_name TEXT NOT NULL COLLATE BINARY,
    identifier TEXT,
    source_url TEXT,
    refreshed_at INTEGER NOT NULL,
    PRIMARY KEY (game_id, language, api_name)
);
