pub mod api;
pub mod assets;
pub mod auth;
pub mod db;
pub mod error;
pub mod images;
pub mod models;
pub mod observability;

use std::{net::SocketAddr, path::PathBuf, sync::Arc};

use auth::TokenSet;
use db::Database;
use error::ApiError;

#[derive(Debug, Clone)]
pub struct Settings {
    pub bind_addr: SocketAddr,
    pub database_url: String,
    pub asset_dir: PathBuf,
    pub ingest_token_sha256: Option<String>,
    pub read_token_sha256: Option<String>,
    pub admin_token_sha256: Option<String>,
    /// Enable only after every Kronoir deployment uses the resolver endpoint.
    pub migrate_legacy_achievement_assets: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 8787)),
            database_url: "sqlite://krollect.db".to_owned(),
            asset_dir: PathBuf::from("./data/assets"),
            ingest_token_sha256: None,
            read_token_sha256: None,
            admin_token_sha256: None,
            migrate_legacy_achievement_assets: false,
        }
    }
}

impl Settings {
    pub fn from_env() -> Result<Self, String> {
        let defaults = Self::default();
        let bind_addr = std::env::var("KROLLECT_BIND_ADDR")
            .unwrap_or_else(|_| defaults.bind_addr.to_string())
            .parse()
            .map_err(|error| format!("KROLLECT_BIND_ADDR is invalid: {error}"))?;
        Ok(Self {
            bind_addr,
            database_url: std::env::var("KROLLECT_DATABASE_URL").unwrap_or(defaults.database_url),
            asset_dir: std::env::var("KROLLECT_ASSET_DIR")
                .map(PathBuf::from)
                .unwrap_or(defaults.asset_dir),
            ingest_token_sha256: std::env::var("KROLLECT_INGEST_TOKEN_SHA256").ok(),
            read_token_sha256: std::env::var("KROLLECT_READ_TOKEN_SHA256").ok(),
            admin_token_sha256: std::env::var("KROLLECT_ADMIN_TOKEN_SHA256").ok(),
            migrate_legacy_achievement_assets: std::env::var(
                "KROLLECT_MIGRATE_LEGACY_ACHIEVEMENT_ASSETS",
            )
            .ok()
            .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "TRUE")),
        })
    }
}

#[derive(Clone)]
pub struct AppState {
    pub db: Database,
    pub assets: assets::AssetStore,
    pub auth: Arc<TokenSet>,
    pub image_resolver: images::ImageResolver,
}

impl AppState {
    pub async fn from_settings(settings: &Settings) -> Result<Self, ApiError> {
        tracing::info!("initializing database and running migrations");
        let db = Database::connect(&settings.database_url).await?;
        tracing::info!("database ready; initializing asset store");
        let assets = assets::AssetStore::new(&settings.asset_dir).await?;
        if settings.migrate_legacy_achievement_assets {
            let migrated = db.migrate_recoverable_asset_references().await?;
            let removed = assets.cleanup_orphans(&db).await?;
            if migrated != 0 || removed != 0 {
                tracing::info!(
                    migrated,
                    removed,
                    "migrated legacy achievement image assets"
                );
            }
        }
        tracing::info!("asset store ready; initializing authentication and image resolver");
        let auth = TokenSet::from_env_values(
            settings.ingest_token_sha256.as_deref(),
            settings.read_token_sha256.as_deref(),
            settings.admin_token_sha256.as_deref(),
        )
        .map_err(|error| ApiError::bad_request("invalid_token_configuration", error))?;
        if auth.is_empty() {
            tracing::warn!(
                "no token fingerprints are configured; every /api/v1 request will be rejected"
            );
        }
        Ok(Self {
            db,
            assets,
            auth: Arc::new(auth),
            image_resolver: images::ImageResolver::new()?,
        })
    }

    #[cfg(test)]
    pub async fn test_state() -> Result<Self, ApiError> {
        let database_url = format!(
            "sqlite:file:krollect-test-{}?mode=memory&cache=shared",
            uuid::Uuid::new_v4()
        );
        let db = Database::connect(&database_url).await?;
        let asset_dir = tempfile::tempdir().map_err(|_| ApiError::Internal)?.keep();
        let assets = assets::AssetStore::new(asset_dir).await?;
        Ok(Self {
            db,
            assets,
            auth: Arc::new(TokenSet::default()),
            image_resolver: images::ImageResolver::new()?,
        })
    }
}

pub async fn run(settings: Settings) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("krollect=info")),
        )
        .init();
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        "Krollect server starting"
    );
    let state = AppState::from_settings(&settings).await.map_err(|error| {
        tracing::error!(error = ?error, "server initialization failed");
        error
    })?;
    let router = api::router(state);
    let listener = tokio::net::TcpListener::bind(settings.bind_addr).await.map_err(|error| {
        tracing::error!(address = %settings.bind_addr, error = ?error, "could not bind server listener");
        error
    })?;
    tracing::info!(address = %settings.bind_addr, "Krollect server listening");
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|error| {
            tracing::error!(error = ?error, "server failed");
            error
        })?;
    tracing::info!("Krollect server shutdown complete");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("could not install Ctrl-C handler");
        "SIGINT"
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("could not install SIGTERM handler")
            .recv()
            .await;
        "SIGTERM"
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<&str>();
    let signal = tokio::select! { signal = ctrl_c => signal, signal = terminate => signal };
    tracing::info!(signal, "Krollect server shutdown requested");
}
