use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use krollect::Settings;

pub async fn run() -> Result<(), String> {
    let bind = match std::env::var("KROLLECT_BIND_ADDR") {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => return Err("KROLLECT_BIND_ADDR is invalid".to_owned()),
    };
    probe(probe_address(bind.as_deref())?, Duration::from_secs(8)).await
}

fn probe_address(bind: Option<&str>) -> Result<SocketAddr, String> {
    let mut address = match bind {
        Some(value) => value
            .parse::<SocketAddr>()
            .map_err(|_| "KROLLECT_BIND_ADDR is invalid".to_owned())?,
        None => Settings::default().bind_addr,
    };
    match address.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => address.set_ip(Ipv4Addr::LOCALHOST.into()),
        IpAddr::V6(ip) if ip.is_unspecified() => address.set_ip(Ipv6Addr::LOCALHOST.into()),
        _ => {}
    }
    Ok(address)
}

async fn probe(address: SocketAddr, timeout: Duration) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .build()
        .map_err(|error| format!("could not create HTTP client: {error}"))?;
    let response = client
        .get(format!("http://{address}/health/ready"))
        .send()
        .await
        .map_err(|error| format!("readiness request failed: {error}"))?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(format!("readiness returned HTTP {}", response.status()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, http::StatusCode, routing::get};

    #[test]
    fn addresses_preserve_ports_and_use_matching_loopback_for_wildcards() {
        assert_eq!(probe_address(None).unwrap(), Settings::default().bind_addr);
        for (bind, expected) in [
            ("0.0.0.0:8787", "127.0.0.1:8787"),
            ("0.0.0.0:9000", "127.0.0.1:9000"),
            ("[::]:9000", "[::1]:9000"),
            ("127.0.0.2:9000", "127.0.0.2:9000"),
            ("[::1]:9000", "[::1]:9000"),
        ] {
            assert_eq!(
                probe_address(Some(bind)).unwrap(),
                expected.parse::<SocketAddr>().unwrap()
            );
        }
        for bind in ["", "localhost:8787", "127.0.0.1", "127.0.0.1:65536"] {
            assert!(probe_address(Some(bind)).is_err());
        }
    }

    #[tokio::test]
    async fn stalled_readiness_requests_time_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = Router::new().route(
            "/health/ready",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                StatusCode::OK
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let result = probe(address, Duration::from_millis(50)).await;
        server.abort();
        assert!(result.unwrap_err().contains("readiness request failed"));
    }
}
