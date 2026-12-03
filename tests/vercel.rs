#![cfg(feature = "vercel")]

mod common;

use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::json;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use raindrop::vercel::IntegrationToken;
use raindrop::AiEvent;

use crate::common::fast_client_builder;

const MINT_PATH: &str = "/integrations/resources/raindrop/token";

fn minted(token: &str, expires_in: u64) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "token": token,
        "tokenType": "Bearer",
        "expiresIn": expires_in,
        "expiresAt": 0,
    }))
}

fn tokens(server: &MockServer) -> IntegrationToken {
    let tokens = IntegrationToken::builder("raindrop")
        .api_base_url(server.uri())
        .build();
    tokens.set_oidc_token("oidc-abc");
    tokens
}

async fn mint_count(server: &MockServer) -> usize {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|r| r.url.path().contains("/integrations/resources/"))
        .count()
}

#[tokio::test]
async fn mints_with_the_request_oidc_token_and_caches() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .and(header("authorization", "Bearer oidc-from-header"))
        .and(header("accept", "application/json"))
        .respond_with(minted("tok-1", 900))
        .expect(1)
        .mount(&server)
        .await;

    let tokens = IntegrationToken::builder("raindrop")
        .api_base_url(server.uri())
        .build();
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-vercel-oidc-token",
        HeaderValue::from_static("oidc-from-header"),
    );
    tokens.observe_headers(&headers);

    assert_eq!(tokens.token().await.unwrap(), "tok-1");
    assert_eq!(tokens.clone().token().await.unwrap(), "tok-1");
}

#[tokio::test]
async fn encodes_the_resource_and_sends_role_and_team() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/integrations/resources/raindrop%2FSTAGING/token"))
        .and(query_param("role", "writer"))
        .and(query_param("teamId", "team_1"))
        .respond_with(minted("tok-prefixed", 900))
        .expect(1)
        .mount(&server)
        .await;

    let tokens = IntegrationToken::builder("raindrop/STAGING")
        .role("writer")
        .team_id("team_1")
        .api_base_url(format!("{}/", server.uri()))
        .build();
    tokens.set_oidc_token("oidc-abc");
    assert_eq!(tokens.token().await.unwrap(), "tok-prefixed");
}

#[tokio::test]
async fn refreshes_in_the_background_within_two_minutes_of_expiry() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(minted("tok-old", 90))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(minted("tok-new", 900))
        .mount(&server)
        .await;

    let tokens = tokens(&server);
    assert_eq!(tokens.token().await.unwrap(), "tok-old");
    // 90 s left: the cached token comes back at once and a refresh starts.
    assert_eq!(tokens.token().await.unwrap(), "tok-old");
    assert_eq!(tokens.token().await.unwrap(), "tok-old");
    for _ in 0..100 {
        if mint_count(&server).await == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(tokens.token().await.unwrap(), "tok-new");
    assert_eq!(mint_count(&server).await, 2, "one background refresh");
}

#[tokio::test]
async fn waits_for_a_new_token_within_one_minute_of_expiry() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(minted("tok-expiring", 30))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(minted("tok-fresh", 900))
        .mount(&server)
        .await;

    let tokens = tokens(&server);
    assert_eq!(tokens.token().await.unwrap(), "tok-expiring");
    assert_eq!(tokens.token().await.unwrap(), "tok-fresh");
    assert_eq!(mint_count(&server).await, 2);
}

#[tokio::test]
async fn concurrent_callers_share_one_request() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(minted("tok-shared", 900).set_delay(Duration::from_millis(200)))
        .mount(&server)
        .await;

    let tokens = tokens(&server);
    let handles: Vec<_> = (0..10)
        .map(|_| {
            let t = tokens.clone();
            tokio::spawn(async move { t.token().await })
        })
        .collect();
    for handle in handles {
        assert_eq!(handle.await.unwrap().unwrap(), "tok-shared");
    }
    assert_eq!(mint_count(&server).await, 1);
}

#[tokio::test]
async fn api_errors_keep_vercel_codes_and_are_not_cached() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "error": { "code": "not_found", "message": "No resource for this environment" }
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(ResponseTemplate::new(502).set_body_string("<html>bad gateway</html>"))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(minted("tok-after", 900))
        .mount(&server)
        .await;

    let tokens = tokens(&server);
    let err = tokens.token().await.unwrap_err();
    assert_eq!(
        (err.status(), err.code()),
        (Some(404), "not_found"),
        "{err}"
    );
    assert_eq!(err.message(), "No resource for this environment");
    assert!(!err.to_string().contains("oidc-abc"));

    let err = tokens.token().await.unwrap_err();
    assert_eq!((err.status(), err.code()), (Some(502), "request_failed"));
    assert_eq!(
        err.message(),
        "Integration token request failed with 502 Bad Gateway"
    );

    assert_eq!(tokens.token().await.unwrap(), "tok-after");
    assert_eq!(mint_count(&server).await, 3);
}

#[tokio::test]
async fn empty_resource_is_rejected_without_a_request() {
    let server = MockServer::start().await;
    let tokens = IntegrationToken::builder("")
        .api_base_url(server.uri())
        .build();
    tokens.set_oidc_token("oidc-abc");
    let err = tokens.token().await.unwrap_err();
    assert_eq!(err.code(), "invalid_resource");
    assert_eq!(mint_count(&server).await, 0);
}

#[tokio::test]
async fn concurrent_callers_share_a_failed_mint_and_the_next_call_retries() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(ResponseTemplate::new(503).set_delay(Duration::from_millis(200)))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(minted("tok-recovered", 900))
        .mount(&server)
        .await;

    let tokens = tokens(&server);
    let handles: Vec<_> = (0..10)
        .map(|_| {
            let t = tokens.clone();
            tokio::spawn(async move { t.token().await })
        })
        .collect();
    for handle in handles {
        let err = handle.await.unwrap().unwrap_err();
        assert_eq!((err.status(), err.code()), (Some(503), "request_failed"));
    }
    assert_eq!(mint_count(&server).await, 1, "waiters share the failure");
    assert_eq!(tokens.token().await.unwrap(), "tok-recovered");
    assert_eq!(mint_count(&server).await, 2);
}

#[tokio::test]
async fn error_messages_never_echo_the_oidc_token() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(ResponseTemplate::new(401).set_body_json(json!({
            "error": { "code": "bad_oidc-abc", "message": "token oidc-abc is not a deployment token" }
        })))
        .mount(&server)
        .await;
    let err = tokens(&server).token().await.unwrap_err();
    assert_eq!(err.code(), "bad_<redacted>");
    assert_eq!(err.message(), "token <redacted> is not a deployment token");
    assert!(!format!("{err} {err:?}").contains("oidc-abc"));
}

/// The only test that reads or changes the OIDC environment variables.
#[tokio::test]
async fn falls_back_to_the_token_file_then_the_environment() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .and(header("authorization", "Bearer oidc-file"))
        .respond_with(minted("tok-file", 1))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .and(header("authorization", "Bearer oidc-env"))
        .respond_with(minted("tok-env", 1))
        .mount(&server)
        .await;
    let fresh = || {
        IntegrationToken::builder("raindrop")
            .api_base_url(server.uri())
            .build()
    };

    std::env::remove_var("VERCEL_OIDC_TOKEN_FILE");
    std::env::remove_var("VERCEL_OIDC_TOKEN");
    let err = fresh().token().await.unwrap_err();
    assert_eq!(err.code(), "missing_oidc_token");
    assert_eq!(mint_count(&server).await, 0);

    let file = std::env::temp_dir().join(format!("raindrop-oidc-{}", std::process::id()));
    std::fs::write(&file, "oidc-file\n").unwrap();
    std::env::set_var("VERCEL_OIDC_TOKEN_FILE", &file);
    std::env::set_var("VERCEL_OIDC_TOKEN", "oidc-env");
    assert_eq!(fresh().token().await.unwrap(), "tok-file");

    std::fs::write(&file, "  ").unwrap();
    assert_eq!(
        fresh().token().await.unwrap_err().code(),
        "missing_oidc_token"
    );

    std::env::remove_var("VERCEL_OIDC_TOKEN_FILE");
    let _ = std::fs::remove_file(&file);
    assert_eq!(fresh().token().await.unwrap(), "tok-env");

    // A request without the header drops a stored header token.
    let tokens = fresh();
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-vercel-oidc-token",
        HeaderValue::from_static("oidc-stale"),
    );
    tokens.observe_headers(&headers);
    tokens.observe_headers(&HeaderMap::new());
    assert_eq!(tokens.token().await.unwrap(), "tok-env");
    std::env::remove_var("VERCEL_OIDC_TOKEN");
}

#[tokio::test]
async fn client_sends_the_minted_token_to_raindrop() {
    let vercel = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(MINT_PATH))
        .respond_with(minted("tok-ingest", 900))
        .mount(&vercel)
        .await;
    let ingest = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/events/track"))
        .and(header("authorization", "Bearer tok-ingest"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&ingest)
        .await;

    let client = fast_client_builder(&ingest)
        .write_key_provider(tokens(&vercel))
        .build()
        .expect("build");
    client
        .track_ai(AiEvent {
            event_id: "evt_vercel".into(),
            user_id: "user-123".into(),
            input: "hi".into(),
            output: "hello".into(),
            ..Default::default()
        })
        .await
        .expect("queued");
    let _ = client.close().await;
    ingest.verify().await;
}
