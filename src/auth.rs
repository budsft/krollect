use axum::{
    extract::{FromRef, FromRequestParts},
    http::{header, request::Parts},
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{AppState, error::ApiError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Ingest,
    Read,
    Admin,
}

#[derive(Debug, Clone, Copy)]
pub struct Auth {
    scope: Scope,
}

impl Auth {
    pub fn require(self, required: Scope) -> Result<(), ApiError> {
        if self.scope == Scope::Admin || self.scope == required {
            Ok(())
        } else {
            Err(ApiError::Forbidden)
        }
    }

    pub fn scope(self) -> Scope {
        self.scope
    }
}

#[derive(Debug, Clone, Default)]
pub struct TokenSet {
    ingest: Vec<[u8; 32]>,
    read: Vec<[u8; 32]>,
    admin: Vec<[u8; 32]>,
}

impl TokenSet {
    pub fn from_fingerprints(
        ingest: impl IntoIterator<Item = [u8; 32]>,
        read: impl IntoIterator<Item = [u8; 32]>,
        admin: impl IntoIterator<Item = [u8; 32]>,
    ) -> Self {
        Self {
            ingest: ingest.into_iter().collect(),
            read: read.into_iter().collect(),
            admin: admin.into_iter().collect(),
        }
    }

    pub fn from_env_values(
        ingest: Option<&str>,
        read: Option<&str>,
        admin: Option<&str>,
    ) -> Result<Self, String> {
        Ok(Self::from_fingerprints(
            parse_fingerprint_list(ingest.unwrap_or_default())?,
            parse_fingerprint_list(read.unwrap_or_default())?,
            parse_fingerprint_list(admin.unwrap_or_default())?,
        ))
    }

    pub fn is_empty(&self) -> bool {
        self.ingest.is_empty() && self.read.is_empty() && self.admin.is_empty()
    }

    fn authenticate(&self, token: &str) -> Option<Scope> {
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if contains_digest(&self.admin, &digest) {
            Some(Scope::Admin)
        } else if contains_digest(&self.ingest, &digest) {
            Some(Scope::Ingest)
        } else if contains_digest(&self.read, &digest) {
            Some(Scope::Read)
        } else {
            None
        }
    }
}

fn contains_digest(values: &[[u8; 32]], digest: &[u8; 32]) -> bool {
    values
        .iter()
        .any(|candidate| candidate.as_slice().ct_eq(digest.as_slice()).into())
}

fn parse_fingerprint_list(value: &str) -> Result<Vec<[u8; 32]>, String> {
    value
        .split(',')
        .filter(|item| !item.trim().is_empty())
        .map(|item| {
            let item = item.trim();
            if item.len() != 64 || !item.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err("token fingerprints must be 64 hexadecimal characters".to_owned());
            }
            let bytes = hex::decode(item)
                .map_err(|_| "token fingerprints must be hexadecimal".to_owned())?;
            bytes
                .try_into()
                .map_err(|_| "token fingerprint has an invalid length".to_owned())
        })
        .collect()
}

impl<S> FromRequestParts<S> for Auth
where
    S: Send + Sync,
    AppState: FromRef<S>,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let state = AppState::from_ref(state);
        let value = parts
            .headers
            .get(header::AUTHORIZATION)
            .ok_or(ApiError::Unauthorized)?
            .to_str()
            .map_err(|_| ApiError::Unauthorized)?;
        // The authentication scheme name is case-insensitive (RFC 9110).
        let token = value
            .split_once(' ')
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token)
            .filter(|token| !token.is_empty() && token.len() <= 512)
            .ok_or(ApiError::Unauthorized)?;
        let scope = state
            .auth
            .authenticate(token)
            .ok_or(ApiError::Unauthorized)?;
        Ok(Self { scope })
    }
}
