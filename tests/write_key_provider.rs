mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use raindrop::{AiEvent, Client};

use crate::common::fast_client_builder;

fn event(id: &str) -> AiEvent {
    AiEvent {
        event_id: id.into(),
        user_id: "user-123".into(),
        input: "hi".into(),
        output: "hello".into(),
        ..Default::default()
    }
}

async fn mount_ok(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/events/track"))
        .respond_with(ResponseTemplate::new(204))
        .mount(server)
        .await;
}

async fn authorizations(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter_map(|r| r.headers.get("authorization"))
        .map(|v| v.to_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn provider_credential_is_resolved_for_each_request() {
    let server = MockServer::start().await;
    mount_ok(&server).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let client = fast_client_builder(&server)
        .write_key_provider(move || {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok::<_, std::io::Error>(format!("tok-{n}")) }
        })
        .build()
        .expect("build");

    client.track_ai(event("evt_1")).await.expect("queued");
    client.flush().await.expect("flush");
    client.track_ai(event("evt_2")).await.expect("queued");
    client.flush().await.expect("flush");
    let _ = client.close().await;

    assert_eq!(
        authorizations(&server).await,
        vec!["Bearer tok-1", "Bearer tok-2"]
    );
}

#[tokio::test]
async fn static_write_key_is_unchanged() {
    let server = MockServer::start().await;
    mount_ok(&server).await;
    let client = fast_client_builder(&server).build().expect("build");
    client.track_ai(event("evt_static")).await.expect("queued");
    let _ = client.close().await;
    assert_eq!(authorizations(&server).await, vec!["Bearer rk_test"]);
}

#[tokio::test]
async fn provider_failure_is_retried_like_a_network_error() {
    let server = MockServer::start().await;
    mount_ok(&server).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let client = fast_client_builder(&server)
        .max_attempts(3)
        .write_key_provider(move || {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    Err("mint unavailable".to_string())
                } else {
                    Ok("tok-ok".to_string())
                }
            }
        })
        .build()
        .expect("build");

    client.track_ai(event("evt_retry")).await.expect("queued");
    let _ = client.close().await;

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(authorizations(&server).await, vec!["Bearer tok-ok"]);
}

#[tokio::test]
async fn failing_or_empty_provider_sends_nothing() {
    for empty in [false, true] {
        let server = MockServer::start().await;
        mount_ok(&server).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let client = fast_client_builder(&server)
            .max_attempts(2)
            .write_key_provider(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                async move {
                    if empty {
                        Ok("  ".to_string())
                    } else {
                        Err("no token".to_string())
                    }
                }
            })
            .build()
            .expect("build");

        client.track_ai(event("evt_none")).await.expect("queued");
        let _ = client.close().await;

        assert!(calls.load(Ordering::SeqCst) >= 2, "each attempt asks again");
        assert!(server
            .received_requests()
            .await
            .unwrap_or_default()
            .is_empty());
    }
}

#[tokio::test]
async fn later_write_key_call_replaces_the_provider() {
    let server = MockServer::start().await;
    mount_ok(&server).await;
    let client = fast_client_builder(&server)
        .write_key_provider(|| async { Ok::<_, std::io::Error>("tok".to_string()) })
        .write_key("rk_static")
        .build()
        .expect("build");
    client.track_ai(event("evt_replace")).await.expect("queued");
    let _ = client.close().await;
    assert_eq!(authorizations(&server).await, vec!["Bearer rk_static"]);
}

#[tokio::test]
async fn a_stalled_provider_is_bounded_by_the_request_timeout() {
    let server = MockServer::start().await;
    mount_ok(&server).await;
    let client = fast_client_builder(&server)
        .max_attempts(2)
        .request_timeout(std::time::Duration::from_millis(100))
        .flush_timeout(std::time::Duration::from_secs(30))
        .write_key_provider(|| async {
            std::future::pending::<()>().await;
            Ok::<_, std::io::Error>(String::new())
        })
        .build()
        .expect("build");

    client.track_ai(event("evt_stall")).await.expect("queued");
    let started = std::time::Instant::now();
    let _ = client.close().await;
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "close took {:?}",
        started.elapsed()
    );
    assert!(server
        .received_requests()
        .await
        .unwrap_or_default()
        .is_empty());
}

#[test]
fn builder_debug_never_shows_the_write_key() {
    let builder = Client::builder().write_key("rk_secret_value");
    let printed = format!("{builder:?}");
    assert!(!printed.contains("rk_secret_value"), "{printed}");
    let builder = Client::builder()
        .write_key_provider(|| async { Ok::<_, std::io::Error>("tok_secret".to_string()) });
    assert!(format!("{builder:?}").contains("Provider"));
}
