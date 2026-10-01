use std::process::{Command, Output};

use axum::{
    Router,
    http::{StatusCode, header},
    routing::get,
};
use tempfile::TempDir;

async fn command(bind: Option<String>, extra_argument: bool, dir: &TempDir) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_krollect"));
    command
        .arg("healthcheck")
        .current_dir(dir.path())
        .env_remove("KROLLECT_BIND_ADDR")
        .env_remove("KROLLECT_INGEST_TOKEN_SHA256")
        .env_remove("KROLLECT_READ_TOKEN_SHA256")
        .env_remove("KROLLECT_ADMIN_TOKEN_SHA256")
        .env("KROLLECT_DATABASE_URL", "invalid-database-url")
        .env("KROLLECT_ASSET_DIR", dir.path().join("must-not-exist"))
        .env("HTTP_PROXY", "http://127.0.0.1:1")
        .env("http_proxy", "http://127.0.0.1:1")
        .env("ALL_PROXY", "http://127.0.0.1:1")
        .env("all_proxy", "http://127.0.0.1:1")
        .env("NO_PROXY", "")
        .env("no_proxy", "");
    if let Some(bind) = bind {
        command.env("KROLLECT_BIND_ADDR", bind);
    }
    if extra_argument {
        command.arg("unexpected");
    }
    tokio::task::spawn_blocking(move || command.output().unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn command_checks_http_status_without_initializing_the_application() {
    for status in [
        StatusCode::OK,
        StatusCode::NO_CONTENT,
        StatusCode::FOUND,
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::SERVICE_UNAVAILABLE,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let router = Router::new()
            .route(
                "/health/ready",
                get(move || async move { (status, [(header::LOCATION, "/redirect-target")]) }),
            )
            .route("/redirect-target", get(|| async { StatusCode::OK }));
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let output = command(Some(format!("0.0.0.0:{port}")), false, &dir).await;
        server.abort();
        assert_eq!(
            output.status.code(),
            Some(if status == StatusCode::OK { 0 } else { 1 })
        );
        assert!(output.stdout.is_empty());
        if status == StatusCode::OK {
            assert!(output.stderr.is_empty());
        } else {
            assert!(String::from_utf8_lossy(&output.stderr).contains(&format!("HTTP {status}")));
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn command_reports_configuration_and_connection_failures() {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    drop(listener);
    for (bind, extra, expected) in [
        (
            Some("invalid".to_owned()),
            false,
            "KROLLECT_BIND_ADDR is invalid",
        ),
        (Some(address), false, "readiness request failed"),
        (None, true, "healthcheck does not accept arguments"),
    ] {
        let output = command(bind, extra, &dir).await;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains(expected));
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}
