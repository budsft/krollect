use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use krollect::{AppState, Settings, api};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::util::ServiceExt;
use uuid::Uuid;

struct TestApp {
    router: Router,
    state: AppState,
    _dir: TempDir,
}

async fn app() -> TestApp {
    let dir = tempfile::tempdir().unwrap();
    let database_url = format!("sqlite://{}", dir.path().join("krollect.db").display());
    let ingest = hex::encode(Sha256::digest(b"ingest-token"));
    let read = hex::encode(Sha256::digest(b"read-token"));
    let admin = hex::encode(Sha256::digest(b"admin-token"));
    let settings = Settings {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        database_url,
        asset_dir: dir.path().join("assets"),
        ingest_token_sha256: Some(ingest),
        read_token_sha256: Some(read),
        admin_token_sha256: Some(admin),
        migrate_legacy_achievement_assets: false,
    };
    let state = AppState::from_settings(&settings).await.unwrap();
    TestApp {
        router: api::router(state.clone()),
        state,
        _dir: dir,
    }
}

async fn body_json(response: axum::response::Response) -> serde_json::Value {
    serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

#[tokio::test]
async fn readiness_checks_database_and_asset_storage_without_authentication() {
    let app = app().await;
    let request = || {
        Request::builder()
            .uri("/health/ready")
            .body(Body::empty())
            .unwrap()
    };
    let response = app.router.clone().oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_json(response).await,
        serde_json::json!({"status": "ok", "database": "ok", "assets": "ok"})
    );

    tokio::fs::remove_dir(app.state.assets.root())
        .await
        .unwrap();
    let response = app.router.clone().oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    tokio::fs::create_dir(app.state.assets.root())
        .await
        .unwrap();
    assert_eq!(
        app.router
            .clone()
            .oneshot(request())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    app.state.db.pool.close().await;
    let response = app.router.oneshot(request()).await.unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[test]
fn checked_in_openapi_covers_the_versioned_contract() {
    let document: serde_json::Value =
        serde_json::from_str(include_str!("../openapi.json")).expect("OpenAPI must be valid JSON");
    for path in [
        "/api/v1/sync/progress",
        "/api/v1/games/{source}/{sourceGameId}/catalogs/{language}",
        "/api/v1/assets/missing",
        "/api/v1/assets/{sha256}",
        "/api/v1/games",
        "/api/v1/games/summaries",
        "/api/v1/games/{source}/{sourceGameId}",
        "/api/v1/games/{source}/{sourceGameId}/progress",
        "/api/v1/games/{source}/{sourceGameId}/sessions",
        "/api/v1/games/{source}/{sourceGameId}/achievements",
        "/api/v1/games/{source}/{sourceGameId}/achievement-image",
    ] {
        assert!(
            document["paths"].get(path).is_some(),
            "missing OpenAPI path {path}"
        );
    }
    assert_eq!(
        document["components"]["schemas"]["AchievementStatus"]["properties"]["unlocked"]["type"],
        "boolean"
    );
    assert_eq!(document["info"]["version"], env!("CARGO_PKG_VERSION"));
}

#[tokio::test]
async fn batch_game_summaries_are_authenticated_validated_and_ordered() {
    let TestApp { router, _dir, .. } = app().await;
    for (game, seconds) in [("480", 30), ("620", 45)] {
        let payload = serde_json::json!({
            "source": "steam",
            "sourceGameId": game,
            "sessions": [{
                "sessionId": Uuid::new_v4(),
                "durationSeconds": seconds,
                "endedAt": "2026-09-19T00:00:00Z"
            }],
            "achievements": []
        });
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/sync/progress")
                    .header("authorization", "Bearer ingest-token")
                    .header("content-type", "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    let lookup = serde_json::json!({"games": [
        {"source": "steam", "sourceGameId": "620"},
        {"source": "steam", "sourceGameId": "999"},
        {"source": "steam", "sourceGameId": "480"},
        {"source": "steam", "sourceGameId": "620"}
    ]});
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/games/summaries")
                .header("authorization", "Bearer read-token")
                .header("content-type", "application/json")
                .body(Body::from(lookup.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let json = body_json(response).await;
    assert_eq!(json["games"].as_array().unwrap().len(), 2);
    assert_eq!(json["games"][0]["sourceGameId"], "620");
    assert_eq!(json["games"][0]["totalPlaytimeSeconds"], 45);
    assert_eq!(json["games"][1]["sourceGameId"], "480");
    assert_eq!(json["games"][1]["totalPlaytimeSeconds"], 30);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/games/summaries")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(lookup.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let too_many = serde_json::json!({
        "games": (1..=101).map(|id| serde_json::json!({
            "source": "steam", "sourceGameId": id.to_string()
        })).collect::<Vec<_>>()
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/games/summaries")
                .header("authorization", "Bearer read-token")
                .header("content-type", "application/json")
                .body(Body::from(too_many.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let invalid = serde_json::json!({"games": [
        {"source": "steam", "sourceGameId": "0480"}
    ]});
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/games/summaries")
                .header("authorization", "Bearer read-token")
                .header("content-type", "application/json")
                .body(Body::from(invalid.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn progress_is_idempotent_and_conflicts_roll_back() {
    let TestApp { router, _dir, .. } = app().await;
    let session_id = Uuid::new_v4();
    let payload = serde_json::json!({
        "source": "steam",
        "sourceGameId": "480",
        "sessions": [{"sessionId": session_id, "durationSeconds": 30, "endedAt": "2026-09-19T00:00:00Z"}],
        "achievements": [{"achievementKey": "A", "unlockedAt": "2026-09-18T00:00:00Z"}]
    });
    let request = |payload: serde_json::Value| {
        Request::builder()
            .method("POST")
            .uri("/api/v1/sync/progress")
            .header("authorization", "Bearer ingest-token")
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap()
    };
    let response = router
        .clone()
        .oneshot(request(payload.clone()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let json = body_json(response).await;
    assert_eq!(json["sessions"]["inserted"], 1);
    assert_eq!(json["achievements"]["inserted"], 1);

    let response = router.clone().oneshot(request(payload)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let json = body_json(response).await;
    assert_eq!(json["sessions"]["unchanged"], 1);
    assert_eq!(json["achievements"]["unchanged"], 1);

    let conflicting = serde_json::json!({
        "source": "steam", "sourceGameId": "480",
        "sessions": [
            {"sessionId": Uuid::new_v4(), "durationSeconds": 99, "endedAt": "2026-09-20T00:00:00Z"},
            {"sessionId": session_id, "durationSeconds": 31, "endedAt": "2026-09-19T00:00:00Z"}
        ],
        "achievements": [{"achievementKey": "B", "unlockedAt": null}]
    });
    let response = router.clone().oneshot(request(conflicting)).await.unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/games")
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let json = body_json(response).await;
    assert_eq!(json["games"][0]["unlockedAchievementCount"], 1);
    assert_eq!(json["games"][0]["totalPlaytimeSeconds"], 30);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/games/steam/480/sessions")
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let json = body_json(response).await;
    assert_eq!(json["sessions"].as_array().unwrap().len(), 1);

    let cross_game = serde_json::json!({
        "source": "steam", "sourceGameId": "620",
        "sessions": [{"sessionId": session_id, "durationSeconds": 30, "endedAt": "2026-09-19T00:00:00Z"}],
        "achievements": []
    });
    let response = router.oneshot(request(cross_game)).await.unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn concurrent_duplicate_progress_is_serialized_without_busy_errors() {
    let TestApp { router, _dir, .. } = app().await;
    let payload = serde_json::json!({
        "source": "steam",
        "sourceGameId": "480",
        "sessions": [{
            "sessionId": "33333333-3333-4333-8333-333333333333",
            "durationSeconds": 17,
            "endedAt": "2026-09-19T14:00:00Z"
        }],
        "achievements": [{"achievementKey": "CONCURRENT", "unlockedAt": null}]
    })
    .to_string();
    let mut requests = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let router = router.clone();
        let payload = payload.clone();
        requests.spawn(async move {
            router
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/sync/progress")
                        .header("authorization", "Bearer ingest-token")
                        .header("content-type", "application/json")
                        .body(Body::from(payload))
                        .unwrap(),
                )
                .await
                .unwrap()
        });
    }
    let mut inserted = 0;
    let mut unchanged = 0;
    while let Some(result) = requests.join_next().await {
        let response = result.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let json = body_json(response).await;
        inserted += json["sessions"]["inserted"].as_u64().unwrap();
        unchanged += json["sessions"]["unchanged"].as_u64().unwrap();
    }
    assert_eq!(inserted, 1);
    assert_eq!(unchanged, 31);
}

#[tokio::test]
async fn playtime_overflow_rejects_and_rolls_back_the_batch() {
    let TestApp { router, _dir, .. } = app().await;
    let payload = serde_json::json!({
        "source": "steam",
        "sourceGameId": "999",
        "sessions": [
            {
                "sessionId": "44444444-4444-4444-8444-444444444444",
                "durationSeconds": i64::MAX,
                "endedAt": "2026-09-19T14:00:00Z"
            },
            {
                "sessionId": "55555555-5555-4555-8555-555555555555",
                "durationSeconds": 1,
                "endedAt": "2026-09-19T15:00:00Z"
            }
        ],
        "achievements": []
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/sync/progress")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let json = body_json(response).await;
    assert_eq!(json["error"]["code"], "playtime_overflow");

    let response = router
        .oneshot(
            Request::builder()
                .uri("/api/v1/games/steam/999")
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn catalog_negotiates_assets_and_asset_is_content_addressed() {
    let TestApp {
        router,
        state,
        _dir,
    } = app().await;
    let image = b"\x89PNG\r\n\x1a\nfixture";
    let hash = hex::encode(Sha256::digest(image));
    let catalog = serde_json::json!({
        "provider": "krotrek", "fetchedAt": "2026-09-19T00:00:00Z", "completeness": "complete",
        "achievements": [{"apiName": "A", "displayName": "A", "lockedAssetSha256": hash, "lockedAssetMimeType": "image/png"}]
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/v1/games/steam/480/catalogs/english")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(catalog.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let json = body_json(response).await;
    assert_eq!(json["missingAssetHashes"][0], hash);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/api/v1/assets/{hash}"))
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "image/png")
                .body(Body::from(image.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let response = router
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/assets/{hash}"))
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["cache-control"],
        "private, max-age=31536000, immutable"
    );
    assert_eq!(response.headers()["etag"], format!("\"{hash}\"").as_str());
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert!(bytes.starts_with(b"\x89PNG"));

    tokio::fs::write(state.assets.path_for(&hash), b"corrupt")
        .await
        .unwrap();
    let response = api::router(state.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/assets/missing")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"hashes": [hash]}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let json = body_json(response).await;
    assert_eq!(json["missingAssetHashes"][0], hash);
    let response = api::router(state.clone())
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/api/v1/assets/{hash}"))
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "image/png")
                .body(Body::from(image.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let repaired = tokio::fs::read(state.assets.path_for(&hash)).await.unwrap();
    assert_eq!(repaired, image);
}

#[tokio::test]
async fn legacy_asset_migration_retains_shared_bytes_until_the_last_reference_is_gone() {
    let TestApp {
        router,
        state,
        _dir,
    } = app().await;
    let image = b"\x89PNG\r\n\x1a\nshared-fixture";
    let hash = hex::encode(Sha256::digest(image));
    let image_url =
        "https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/apps/480/winner.jpg";
    for catalog in [
        serde_json::json!({
            "provider": "krotrek", "fetchedAt": "2026-09-19T00:00:00Z",
            "completeness": "complete", "achievements": [{
                "apiName": "RECOVERABLE", "unlockedAssetSha256": hash,
                "unlockedAssetMimeType": "image/png", "unlockedAssetSourceUrl": image_url
            }]
        }),
        serde_json::json!({
            "provider": "local", "fetchedAt": "2026-09-19T00:00:00Z",
            "completeness": "complete", "achievements": [{
                "apiName": "LEGACY_ONLY", "unlockedAssetSha256": hash,
                "unlockedAssetMimeType": "image/png"
            }]
        }),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/games/steam/480/catalogs/english")
                    .header("authorization", "Bearer ingest-token")
                    .header("content-type", "application/json")
                    .body(Body::from(catalog.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    let response = router
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/api/v1/assets/{hash}"))
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "image/png")
                .body(Body::from(image.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    assert_eq!(
        state
            .db
            .migrate_recoverable_asset_references()
            .await
            .unwrap(),
        1
    );
    assert_eq!(state.assets.cleanup_orphans(&state.db).await.unwrap(), 0);
    assert!(state.assets.path_for(&hash).is_file());
    let source = state
        .db
        .achievement_image_source("steam", "480", "english", "RECOVERABLE")
        .await
        .unwrap();
    assert_eq!(source.identifier.as_deref(), Some("winner.jpg"));
    assert!(source.asset_hash.is_none());

    sqlx::query("DELETE FROM catalogs WHERE provider = 'local'")
        .execute(&state.db.pool)
        .await
        .unwrap();
    assert_eq!(state.assets.cleanup_orphans(&state.db).await.unwrap(), 1);
    assert!(!state.assets.path_for(&hash).exists());
}

#[tokio::test]
async fn unknown_time_unlocks_and_provider_catalogs_are_merged() {
    let TestApp { router, _dir, .. } = app().await;
    let progress = serde_json::json!({
        "source": "steam", "sourceGameId": "480", "sessions": [],
        "achievements": [{"achievementKey": "UNDEFINED", "unlockedAt": null}]
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/sync/progress")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(progress.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    for catalog in [
        serde_json::json!({
            "provider": "official_steam", "fetchedAt": "2026-09-19T00:00:00Z",
            "completeness": "complete",
            "achievements": [{"apiName": "A", "displayName": "Official title"}]
        }),
        serde_json::json!({
            "provider": "local", "fetchedAt": "2026-09-20T00:00:00Z",
            "completeness": "partial",
            "achievements": [{"apiName": "B", "displayName": "Local only"}]
        }),
        serde_json::json!({
            "provider": "official_steam", "fetchedAt": "2026-09-21T00:00:00Z",
            "completeness": "partial", "achievements": [{"apiName": "A"}]
        }),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri("/api/v1/games/steam/480/catalogs/english")
                    .header("authorization", "Bearer ingest-token")
                    .header("content-type", "application/json")
                    .body(Body::from(catalog.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    let response = router
        .oneshot(
            Request::builder()
                .uri("/api/v1/games/steam/480/progress?language=english")
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let json = body_json(response).await;
    let achievements = json["achievements"].as_array().unwrap();
    assert_eq!(achievements.len(), 3);
    assert_eq!(achievements[0]["apiName"], "A");
    assert_eq!(achievements[0]["title"], "Official title");
    assert_eq!(achievements[1]["apiName"], "B");
    assert_eq!(achievements[2]["apiName"], "UNDEFINED");
    assert_eq!(achievements[2]["unlocked"], true);
    assert!(achievements[2]["unlockedAt"].is_null());
}

#[tokio::test]
async fn url_only_catalogs_are_paginated_without_asset_uploads() {
    let TestApp { router, _dir, .. } = app().await;
    let image_url =
        "https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/apps/480/winner.jpg";
    let catalog = serde_json::json!({
        "provider": "krotrek", "fetchedAt": "2026-09-21T00:00:00Z",
        "completeness": "complete",
        "achievements": [
            {"apiName": "A", "displayName": "Alpha", "rarityPercent": 10,
             "unlockedAssetSourceUrl": image_url, "unlockedAssetIdentifier": "winner.jpg"},
            {"apiName": "B", "displayName": "Beta", "rarityPercent": 2,
             "unlockedAssetSourceUrl": image_url, "unlockedAssetIdentifier": "winner.jpg"}
        ]
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/v1/games/steam/480/catalogs/english")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(catalog.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        body_json(response).await["missingAssetHashes"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let progress = serde_json::json!({
        "source": "steam", "sourceGameId": "480", "sessions": [],
        "achievements": [{"achievementKey": "A", "unlockedAt": "2026-09-21T01:00:00Z"}]
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/sync/progress")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(progress.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/games/steam/480/achievements?state=unlocked&limit=48")
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let json = body_json(response).await;
    assert_eq!(json["achievements"][0]["apiName"], "A");
    assert_eq!(json["achievements"][0]["imageAvailable"], true);
    assert!(json["nextCursor"].is_null());

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/games/steam/480/achievements?state=locked&limit=48")
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let json = body_json(response).await;
    assert_eq!(json["achievements"][0]["apiName"], "B");

    let bad_catalog = serde_json::json!({
        "provider": "krotrek", "fetchedAt": "2026-09-21T00:00:00Z",
        "completeness": "complete",
        "achievements": [{"apiName": "BAD", "unlockedAssetSourceUrl": "https://example.com/image.jpg"}]
    });
    let response = router
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/v1/games/steam/480/catalogs/english")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(bad_catalog.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn catalog_contract_requires_snapshot_fields_and_accepts_more_than_two_mebibytes() {
    let TestApp { router, _dir, .. } = app().await;
    let incomplete = serde_json::json!({
        "provider": "official_steam", "fetchedAt": "2026-09-19T00:00:00Z"
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/v1/games/steam/480/catalogs/english")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(incomplete.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let achievements = (0..5_200)
        .map(|index| {
            serde_json::json!({
                "apiName": format!("ACH_{index}"),
                "description": "x".repeat(400)
            })
        })
        .collect::<Vec<_>>();
    let catalog = serde_json::json!({
        "provider": "official_steam", "fetchedAt": "2026-09-19T00:00:00Z",
        "completeness": "complete", "achievements": achievements
    });
    let body = catalog.to_string();
    assert!(body.len() > 2 * 1024 * 1024);
    assert!(body.len() < 4 * 1024 * 1024);
    let response = router
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/v1/games/steam/480/catalogs/english")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn protected_reads_and_malformed_json_are_structured() {
    let TestApp { router, _dir, .. } = app().await;
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/games")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let json = body_json(response).await;
    assert_eq!(json["error"]["code"], "unauthorized");
    for authorization in ["Basic abc", "Bearer ", "Bearer wrong-token"] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/games")
                    .header("authorization", authorization)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/games")
                .header("authorization", "Bearer ingest-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let empty_progress = serde_json::json!({
        "source": "steam", "sourceGameId": "480", "sessions": [], "achievements": []
    });
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/sync/progress")
                .header("authorization", "Bearer read-token")
                .header("content-type", "application/json")
                .body(Body::from(empty_progress.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    for request in [
        Request::builder()
            .uri("/api/v1/games")
            .header("authorization", "Bearer admin-token")
            .body(Body::empty())
            .unwrap(),
        Request::builder()
            .method("POST")
            .uri("/api/v1/sync/progress")
            .header("authorization", "Bearer admin-token")
            .header("content-type", "application/json")
            .body(Body::from(empty_progress.to_string()))
            .unwrap(),
    ] {
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/sync/progress")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from("not-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let json = body_json(response).await;
    assert_eq!(json["error"]["code"], "invalid_json");
}

async fn put_catalog(router: &Router, catalog: serde_json::Value) -> axum::response::Response {
    router
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/api/v1/games/steam/480/catalogs/english")
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "application/json")
                .body(Body::from(catalog.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn put_asset(router: &Router, image: &[u8]) -> StatusCode {
    router
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!(
                    "/api/v1/assets/{}",
                    hex::encode(Sha256::digest(image))
                ))
                .header("authorization", "Bearer ingest-token")
                .header("content-type", "image/png")
                .body(Body::from(image.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

async fn get_json(router: &Router, uri: &str) -> (StatusCode, serde_json::Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    (response.status(), body_json(response).await)
}

#[tokio::test]
async fn catalog_upload_renegotiates_registered_assets_whose_bytes_are_gone() {
    let TestApp {
        router,
        state,
        _dir,
    } = app().await;
    let image = b"\x89PNG\r\n\x1a\npresence-fixture";
    let hash = hex::encode(Sha256::digest(image));
    let catalog = serde_json::json!({
        "provider": "krotrek", "fetchedAt": "2026-09-19T00:00:00Z", "completeness": "complete",
        "achievements": [{"apiName": "A", "lockedAssetSha256": hash, "lockedAssetMimeType": "image/png"}]
    });
    assert_eq!(
        put_catalog(&router, catalog.clone()).await.status(),
        StatusCode::OK
    );
    assert_eq!(put_asset(&router, image).await, StatusCode::OK);
    let json = body_json(put_catalog(&router, catalog.clone()).await).await;
    assert!(json["missingAssetHashes"].as_array().unwrap().is_empty());

    tokio::fs::write(state.assets.path_for(&hash), b"short")
        .await
        .unwrap();
    let json = body_json(put_catalog(&router, catalog.clone()).await).await;
    assert_eq!(json["missingAssetHashes"][0], hash);

    tokio::fs::remove_file(state.assets.path_for(&hash))
        .await
        .unwrap();
    let json = body_json(put_catalog(&router, catalog).await).await;
    assert_eq!(json["missingAssetHashes"][0], hash);
}

/// Locked images are intentionally dropped: clients render the locked state
/// as an overlay on the unlocked image instead of storing a second picture.
#[tokio::test]
async fn legacy_asset_migration_drops_locked_images_by_design() {
    let TestApp {
        router,
        state,
        _dir,
    } = app().await;
    let unlocked = b"\x89PNG\r\n\x1a\nunlocked-fixture";
    let locked = b"\x89PNG\r\n\x1a\nlocked-fixture";
    let locked_hash = hex::encode(Sha256::digest(locked));
    let catalog = serde_json::json!({
        "provider": "krotrek", "fetchedAt": "2026-09-19T00:00:00Z", "completeness": "complete",
        "achievements": [{
            "apiName": "A",
            "unlockedAssetSha256": hex::encode(Sha256::digest(unlocked)),
            "unlockedAssetMimeType": "image/png",
            "unlockedAssetSourceUrl": "https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/apps/480/winner.jpg",
            "lockedAssetSha256": locked_hash, "lockedAssetMimeType": "image/png"
        }]
    });
    assert_eq!(put_catalog(&router, catalog).await.status(), StatusCode::OK);
    assert_eq!(put_asset(&router, unlocked).await, StatusCode::OK);
    assert_eq!(put_asset(&router, locked).await, StatusCode::OK);

    assert_eq!(
        state
            .db
            .migrate_recoverable_asset_references()
            .await
            .unwrap(),
        1
    );
    let locked_reference: Option<String> =
        sqlx::query_scalar("SELECT locked_asset_hash FROM achievement_definitions")
            .fetch_one(&state.db.pool)
            .await
            .unwrap();
    assert_eq!(locked_reference, None);
    assert_eq!(state.assets.cleanup_orphans(&state.db).await.unwrap(), 2);
    assert!(!state.assets.path_for(&locked_hash).exists());
}

#[tokio::test]
async fn achievement_pages_use_stable_keyset_cursors() {
    let TestApp { router, _dir, .. } = app().await;
    let definitions = |names: &[(&str, f64)]| {
        names
            .iter()
            .map(|(name, rarity)| serde_json::json!({"apiName": name, "rarityPercent": rarity}))
            .collect::<Vec<_>>()
    };
    let catalog = serde_json::json!({
        "provider": "krotrek", "fetchedAt": "2026-09-19T00:00:00Z", "completeness": "complete",
        "achievements": definitions(&[("A", 10.0), ("B", 20.0), ("C", 30.0), ("D", 40.0)])
    });
    assert_eq!(put_catalog(&router, catalog).await.status(), StatusCode::OK);
    let page = "/api/v1/games/steam/480/achievements?state=locked&limit=2";
    let (status, first) = get_json(&router, page).await;
    assert_eq!(status, StatusCode::OK);
    let names = |json: &serde_json::Value| {
        json["achievements"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["apiName"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&first), ["A", "B"]);
    let cursor = first["nextCursor"].as_str().unwrap().to_owned();

    // A new rarer achievement sorts before the cursor; offset paging would
    // repeat "B", keyset paging continues after it.
    let partial = serde_json::json!({
        "provider": "krotrek", "fetchedAt": "2026-09-20T00:00:00Z", "completeness": "partial",
        "achievements": definitions(&[("AA", 1.0)])
    });
    assert_eq!(put_catalog(&router, partial).await.status(), StatusCode::OK);
    let (status, second) = get_json(&router, &format!("{page}&cursor={cursor}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names(&second), ["C", "D"]);
    assert!(second["nextCursor"].is_null());

    // Offset cursors issued before keyset paging remain valid.
    let (status, legacy) = get_json(&router, &format!("{page}&cursor=a1-3")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names(&legacy), ["C", "D"]);

    for invalid in ["garbage", "a2.u.5.41", "a2.l.zz.41", "a1-ff"] {
        let (status, json) = get_json(&router, &format!("{page}&cursor={invalid}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
        assert_eq!(json["error"]["code"], "invalid_cursor");
    }
}

#[tokio::test]
async fn oversized_bodies_use_the_json_error_envelope() {
    let TestApp { router, _dir, .. } = app().await;
    let body = vec![0_u8; 600 * 1024];
    for declare_length in [true, false] {
        let mut request = Request::builder()
            .method("PUT")
            .uri(format!("/api/v1/assets/{}", "a".repeat(64)))
            .header("authorization", "Bearer ingest-token")
            .header("content-type", "image/png");
        if declare_length {
            request = request.header("content-length", body.len());
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::from(body.clone())).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            body_json(response).await["error"]["code"],
            "payload_too_large"
        );
    }
}

#[tokio::test]
async fn bearer_scheme_is_case_insensitive() {
    let TestApp { router, _dir, .. } = app().await;
    for (authorization, expected) in [
        ("bearer read-token", StatusCode::OK),
        ("BEARER read-token", StatusCode::OK),
        ("Basic read-token", StatusCode::UNAUTHORIZED),
        ("Bearer", StatusCode::UNAUTHORIZED),
        ("Bearer ", StatusCode::UNAUTHORIZED),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/games")
                    .header("authorization", authorization)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "{authorization}");
    }
}

#[tokio::test]
async fn database_parent_directories_are_created() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("nested/data/krollect.db");
    let settings = Settings {
        database_url: format!("sqlite://{}", database.display()),
        asset_dir: dir.path().join("assets"),
        ..Settings::default()
    };
    AppState::from_settings(&settings).await.unwrap();
    assert!(database.is_file());
}

#[tokio::test]
async fn health_probes_bypass_the_shared_request_limit() {
    let TestApp {
        router,
        state,
        _dir,
    } = app().await;
    // Every progress request waits on the held writer permit while holding
    // one of the 256 shared request permits.
    let writer = state.db.writer.clone().acquire_owned().await.unwrap();
    let progress = serde_json::json!({
        "source": "steam", "sourceGameId": "480", "sessions": [], "achievements": []
    })
    .to_string();
    let blocked = (0..256)
        .map(|_| {
            tokio::spawn(
                router.clone().oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/v1/sync/progress")
                        .header("authorization", "Bearer ingest-token")
                        .header("content-type", "application/json")
                        .body(Body::from(progress.clone()))
                        .unwrap(),
                ),
            )
        })
        .collect::<Vec<_>>();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let read = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        router.clone().oneshot(
            Request::builder()
                .uri("/api/v1/games")
                .header("authorization", "Bearer read-token")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .await;
    assert!(
        read.is_err(),
        "other API routes must share the saturated limit"
    );

    for probe in ["/health/live", "/health/ready"] {
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            router
                .clone()
                .oneshot(Request::builder().uri(probe).body(Body::empty()).unwrap()),
        )
        .await
        .expect("health probes must not wait for request permits")
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{probe}");
    }

    drop(writer);
    for request in blocked {
        assert_eq!(request.await.unwrap().unwrap().status(), StatusCode::OK);
    }
}
