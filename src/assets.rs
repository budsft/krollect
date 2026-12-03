use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::{
    db::Database,
    error::ApiError,
    models::{validate_mime, validate_sha256},
};

pub const MAX_ASSET_BYTES: usize = 512 * 1024;

#[derive(Clone)]
pub struct AssetStore {
    root: PathBuf,
}

impl AssetStore {
    pub async fn new(root: impl Into<PathBuf>) -> Result<Self, ApiError> {
        let root = root.into();
        tokio::fs::create_dir_all(&root).await.map_err(|error| {
            tracing::error!(error = ?error, "could not create asset directory");
            ApiError::Internal
        })?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn path_for(&self, hash: &str) -> PathBuf {
        self.root.join(&hash[..2]).join(hash)
    }

    pub async fn is_available(&self, database: &Database, hash: &str) -> bool {
        let Some((mime_type, byte_len)) = database.asset_metadata(hash).await.ok().flatten() else {
            return false;
        };
        let Ok(bytes) = tokio::fs::read(self.path_for(hash)).await else {
            return false;
        };
        bytes.len() as i64 == byte_len
            && hex::encode(Sha256::digest(&bytes)) == hash
            && validate_image_signature(&mime_type, &bytes).is_ok()
    }

    /// Cheap check that registered bytes exist with the expected length.
    pub async fn is_present(&self, hash: &str, byte_len: i64) -> bool {
        tokio::fs::metadata(self.path_for(hash))
            .await
            .is_ok_and(|metadata| metadata.is_file() && metadata.len() as i64 == byte_len)
    }

    pub async fn put(
        &self,
        database: &Database,
        hash: &str,
        mime_type: &str,
        bytes: &[u8],
    ) -> Result<(), ApiError> {
        validate_sha256(hash)?;
        validate_mime(mime_type)?;
        if bytes.is_empty() || bytes.len() > MAX_ASSET_BYTES {
            return Err(if bytes.len() > MAX_ASSET_BYTES {
                ApiError::PayloadTooLarge
            } else {
                ApiError::bad_request("empty_asset", "asset bytes must not be empty")
            });
        }
        validate_image_signature(mime_type, bytes)?;
        let digest = hex::encode(Sha256::digest(bytes));
        if digest != hash {
            return Err(ApiError::bad_request(
                "asset_hash_mismatch",
                "asset bytes do not match the requested sha256",
            ));
        }

        let final_path = self.path_for(hash);
        let parent = final_path.parent().ok_or(ApiError::Internal)?;
        tokio::fs::create_dir_all(parent).await.map_err(|error| {
            tracing::error!(error = ?error, "could not create asset shard directory");
            ApiError::Internal
        })?;
        let should_publish = match tokio::fs::read(&final_path).await {
            Ok(existing_bytes) => {
                existing_bytes != bytes
                    || existing_bytes.len() != bytes.len()
                    || hex::encode(Sha256::digest(&existing_bytes)) != hash
                    || validate_image_signature(mime_type, &existing_bytes).is_err()
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
            Err(error) => {
                tracing::error!(error = ?error, path = ?final_path, "could not inspect existing asset");
                return Err(ApiError::Internal);
            }
        };
        let mut published = false;
        if should_publish {
            let temporary = parent.join(format!(".{hash}.{}.tmp", Uuid::new_v4()));
            let write_result = async {
                let mut file = tokio::fs::File::create(&temporary)
                    .await
                    .map_err(|_| ApiError::Internal)?;
                file.write_all(bytes)
                    .await
                    .map_err(|_| ApiError::Internal)?;
                file.sync_all().await.map_err(|_| ApiError::Internal)?;
                match tokio::fs::rename(&temporary, &final_path).await {
                    Ok(()) => {
                        published = true;
                        sync_directory(parent.to_path_buf()).await
                    }
                    Err(_error) if self.is_available(database, hash).await => Ok(()),
                    Err(error) => {
                        tracing::error!(error = ?error, "could not publish asset");
                        Err(ApiError::Internal)
                    }
                }
            }
            .await;
            if let Err(error) = write_result {
                let _ = tokio::fs::remove_file(&temporary).await;
                return Err(error);
            }
            let _ = tokio::fs::remove_file(&temporary).await;
        }

        if let Err(error) = database
            .register_asset(hash, mime_type, bytes.len() as i64)
            .await
        {
            if published {
                let _ = tokio::fs::remove_file(&final_path).await;
            }
            return Err(error);
        }
        tracing::info!(
            hash,
            mime_type,
            bytes = bytes.len(),
            published,
            "asset uploaded"
        );
        Ok(())
    }

    pub async fn read(
        &self,
        database: &Database,
        hash: &str,
    ) -> Result<(String, Vec<u8>), ApiError> {
        validate_sha256(hash)?;
        let (mime_type, byte_len) = database
            .asset_metadata(hash)
            .await?
            .ok_or_else(|| ApiError::not_found("asset_not_found", "asset was not found"))?;
        let path = self.path_for(hash);
        let bytes = tokio::fs::read(&path).await.map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                ApiError::not_found("asset_not_found", "asset bytes are not available")
            } else {
                tracing::error!(error = ?error, "could not read asset");
                ApiError::Internal
            }
        })?;
        if bytes.len() as i64 != byte_len {
            tracing::error!(hash, "asset metadata and bytes disagree");
            return Err(ApiError::Internal);
        }
        if hex::encode(Sha256::digest(&bytes)) != hash
            || validate_image_signature(&mime_type, &bytes).is_err()
        {
            tracing::error!(hash, "asset bytes failed integrity validation");
            return Err(ApiError::Internal);
        }
        Ok((mime_type, bytes))
    }

    /// Retry-safe cleanup for legacy bytes whose final catalog reference was
    /// removed. The database rechecks references while holding its writer
    /// permit immediately before deleting each file.
    pub async fn cleanup_orphans(&self, database: &Database) -> Result<u64, ApiError> {
        let hashes = database.orphan_asset_hashes().await?;
        let mut removed = 0;
        for hash in hashes {
            if database
                .delete_orphan_asset_file(&hash, &self.path_for(&hash))
                .await?
            {
                removed += 1;
            }
        }
        Ok(removed)
    }
}

async fn sync_directory(path: PathBuf) -> Result<(), ApiError> {
    tokio::task::spawn_blocking(move || std::fs::File::open(path)?.sync_all())
        .await
        .map_err(|error| {
            tracing::error!(error = ?error, "asset directory sync task failed");
            ApiError::Internal
        })?
        .map_err(|error| {
            tracing::error!(error = ?error, "could not sync asset directory");
            ApiError::Internal
        })
}

fn validate_image_signature(mime_type: &str, bytes: &[u8]) -> Result<(), ApiError> {
    let valid = match mime_type {
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(&[0xff, 0xd8, 0xff]),
        "image/webp" => bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
        "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        "image/avif" => {
            bytes.len() >= 12
                && &bytes[4..8] == b"ftyp"
                && (&bytes[8..12] == b"avif" || &bytes[8..12] == b"avis")
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(ApiError::bad_request(
            "invalid_image",
            "asset bytes do not match the declared image mime type",
        ))
    }
}
