ALTER TABLE achievement_definitions ADD COLUMN unlocked_asset_identifier TEXT;
ALTER TABLE achievement_definitions ADD COLUMN image_source_refreshed_at INTEGER;

CREATE INDEX IF NOT EXISTS idx_definitions_image_lookup
    ON achievement_definitions(catalog_id, api_name, unlocked_asset_identifier);
