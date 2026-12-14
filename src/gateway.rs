//! The notify endpoint: fan a notification out to its target devices'
//! configured delivery backends and report invalid pushkeys back.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};

use crate::api::{NotifyRequest, NotifyResponse};
use crate::config::Config;
use crate::dedup::DedupCache;
use crate::provider::{Outcome, Provider};
use crate::queue::{AckRequest, PollRequest, PollResponse, QueueState};

pub struct AppState {
    pub config: Config,
    pub providers: HashMap<String, Provider>,
    pub dedup: DedupCache,
    /// Queue mode: the fallback for devices without an explicit app entry.
    pub queue: Option<QueueState>,
}

impl AppState {
    /// Builds the delivery backends from the config; fails fast on a broken
    /// app entry (unreadable service-account file etc.).
    pub fn new(config: Config) -> Result<Self, String> {
        let mut providers = HashMap::new();
        for (app_id, app) in &config.apps {
            let provider = Provider::new(app, &config.http_options())
                .map_err(|e| format!("app {app_id}: {e}"))?;
            providers.insert(app_id.clone(), provider);
        }
        let dedup = DedupCache::new(
            std::time::Duration::from_secs(config.dedup_ttl_secs),
            config.dedup_max_entries,
        );
        let queue = config.queue.as_ref().map(QueueState::new).transpose()?;
        Ok(AppState {
            config,
            providers,
            dedup,
            queue,
        })
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/_matrix/push/v1/notify", post(notify))
        .route("/_pincerbell/v1/poll", post(queue_poll))
        .route("/_pincerbell/v1/ack", post(queue_ack))
        .route("/health", get(|| async { "ok" }))
        .with_state(state)
}

/// What became of one device, after logging; only what the response needs.
pub(crate) enum Disposition {
    Fine,
    Reject(String),
    Transient,
}

/// `POST /_matrix/push/v1/notify`
///
/// Answers 200 with the list of rejected pushkeys; the homeserver deletes
/// the pushers behind those keys, so only permanently invalid keys belong in
/// it. A transiently failed delivery instead fails the whole request with
/// 502 -- the homeserver retries, and duplicate suppression shields the
/// devices that were already delivered in the first attempt.
///
/// Devices are delivered CONCURRENTLY: the slow path is the push services'
/// round-trip, and one stuck service must not delay the others. A request
/// carries one user's pushers, so the fan-out is naturally small and needs
/// no concurrency cap.
async fn notify(
    State(state): State<Arc<AppState>>,
    Json(req): Json<NotifyRequest>,
) -> Result<Json<NotifyResponse>, (StatusCode, String)> {
    let n = &req.notification;

    tracing::debug!(
        devices = n.devices.len(),
        event_id = n.event_id.as_deref().unwrap_or("-"),
        room_id = n.room_id.as_deref().unwrap_or("-"),
        "notify received"
    );

    let dispositions = futures::future::join_all(
        n.devices
            .iter()
            .map(|device| deliver_one(&state, n, device)),
    )
    .await;

    let mut rejected = Vec::new();
    let mut transient = 0usize;
    for d in dispositions {
        match d {
            Disposition::Fine => {}
            Disposition::Reject(pushkey) => rejected.push(pushkey),
            Disposition::Transient => transient += 1,
        }
    }
    if transient > 0 {
        return Err((
            StatusCode::BAD_GATEWAY,
            format!("{transient} deliveries failed transiently, please retry"),
        ));
    }
    Ok(Json(NotifyResponse { rejected }))
}

/// The full pipeline for one device: provider lookup, duplicate
/// suppression, delivery, outcome logging. Shared with the poll side, which
/// runs it for every entry fetched from an upstream queue.
pub(crate) async fn deliver_one(
    state: &AppState,
    n: &crate::api::Notification,
    device: &crate::api::Device,
) -> Disposition {
    let Some(provider) = state.providers.get(&device.app_id) else {
        // Queue mode: everything without an explicit app entry is queued
        // for the poll side, which is the only place that knows the real
        // app list.
        if let Some(q) = &state.queue {
            return queue_one(state, q, n, device);
        }
        if state.config.reject_unknown_apps {
            tracing::info!(app_id = %device.app_id, "unknown app_id, rejecting pushkey");
            return Disposition::Reject(device.pushkey.clone());
        }
        tracing::warn!(app_id = %device.app_id, "unknown app_id, skipping device");
        return Disposition::Fine;
    };

    // Retry suppression, keyed per device: count-only notifications (no
    // event_id) are idempotent per the spec and always pass. Suppressed is
    // still a success, never a rejection -- the pushkey is perfectly valid.
    if let Some(event_id) = &n.event_id
        && state
            .dedup
            .is_duplicate(event_id, &device.app_id, &device.pushkey)
    {
        tracing::debug!(
            app_id = %device.app_id,
            pushkey = %device.pushkey,
            event_id = %event_id,
            "duplicate notification suppressed"
        );
        return Disposition::Fine;
    }

    match provider.deliver(n, device).await {
        Outcome::Delivered => {
            // The push service accepted the notification -- whether the
            // device shows it is now between the service and the app.
            tracing::info!(
                app_id = %device.app_id,
                pushkey = %device.pushkey,
                event_id = n.event_id.as_deref().unwrap_or("-"),
                "delivered"
            );
            if let Some(event_id) = &n.event_id {
                state
                    .dedup
                    .record(event_id, &device.app_id, &device.pushkey);
            }
            Disposition::Fine
        }
        Outcome::Rejected => {
            tracing::info!(
                app_id = %device.app_id,
                pushkey = %device.pushkey,
                "pushkey invalid, rejecting"
            );
            Disposition::Reject(device.pushkey.clone())
        }
        Outcome::Skipped => Disposition::Fine,
        Outcome::Transient(e) => {
            tracing::warn!(
                app_id = %device.app_id,
                pushkey = %device.pushkey,
                error = %e,
                "transient delivery failure"
            );
            Disposition::Transient
        }
    }
}

/// Queue-mode path for one device: rejected-pushkey feedback, duplicate
/// suppression, then enqueue. Enqueued counts as delivered -- the lease
/// mechanism owns retries from here on.
fn queue_one(
    state: &AppState,
    q: &QueueState,
    n: &crate::api::Notification,
    device: &crate::api::Device,
) -> Disposition {
    // The notify response is the only channel that reaches the homeserver,
    // so a pushkey the poll side reported invalid is answered here.
    if q.is_rejected(&device.app_id, &device.pushkey) {
        tracing::info!(
            app_id = %device.app_id,
            pushkey = %device.pushkey,
            "pushkey reported invalid by poll side, rejecting"
        );
        return Disposition::Reject(device.pushkey.clone());
    }
    if let Some(event_id) = &n.event_id
        && state
            .dedup
            .is_duplicate(event_id, &device.app_id, &device.pushkey)
    {
        tracing::debug!(
            app_id = %device.app_id,
            pushkey = %device.pushkey,
            event_id = %event_id,
            "duplicate notification suppressed before queueing"
        );
        return Disposition::Fine;
    }
    match q.queue.enqueue(n, device) {
        Ok(()) => {
            tracing::info!(
                app_id = %device.app_id,
                pushkey = %device.pushkey,
                event_id = n.event_id.as_deref().unwrap_or("-"),
                "queued for poll side"
            );
            if let Some(event_id) = &n.event_id {
                state
                    .dedup
                    .record(event_id, &device.app_id, &device.pushkey);
            }
            Disposition::Fine
        }
        Err(e) => {
            tracing::warn!(app_id = %device.app_id, error = %e, "enqueue failed");
            Disposition::Transient
        }
    }
}

/// Extracts and checks the shared bearer token; None when the instance is
/// not in queue mode at all.
fn queue_auth<'a>(
    state: &'a AppState,
    headers: &axum::http::HeaderMap,
) -> Result<&'a QueueState, (StatusCode, String)> {
    let Some(q) = &state.queue else {
        return Err((StatusCode::NOT_FOUND, "queue mode not configured".into()));
    };
    let authorized = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|token| q.verify_token(token));
    if !authorized {
        return Err((StatusCode::UNAUTHORIZED, "invalid or missing token".into()));
    }
    Ok(q)
}

/// `POST /_pincerbell/v1/poll` -- long-poll fetch for the poll side.
/// Returns leased entries immediately if any are queued, otherwise holds
/// the request up to the (capped) timeout.
async fn queue_poll(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(req): Json<PollRequest>,
) -> Result<Json<PollResponse>, (StatusCode, String)> {
    let q = queue_auth(&state, &headers)?;
    // Cap the hold below typical proxy/idle timeouts.
    let timeout = std::time::Duration::from_secs(req.timeout_secs.unwrap_or(30).min(60));
    let max = req.max.unwrap_or(100).clamp(1, 1000);
    let entries = q.queue.poll_wait(max, timeout).await;
    Ok(Json(PollResponse { entries }))
}

/// `POST /_pincerbell/v1/ack` -- settles delivered entries and records
/// pushkeys the push services declared invalid.
async fn queue_ack(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(req): Json<AckRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let q = queue_auth(&state, &headers)?;
    q.queue.ack(&req.acked);
    for r in &req.rejected_pushkeys {
        tracing::info!(app_id = %r.app_id, pushkey = %r.pushkey, "poll side reported pushkey invalid");
        q.report_rejected(&r.app_id, &r.pushkey);
    }
    Ok(Json(serde_json::json!({})))
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use http_body_util::BodyExt;
    use tower::util::ServiceExt;

    fn test_router(toml: &str) -> Router {
        let config: Config = ::toml::from_str(toml).unwrap();
        router(Arc::new(AppState::new(config).unwrap()))
    }

    async fn notify_call(
        router: Router,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method("POST")
            .uri("/_matrix/push/v1/notify")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    fn notification(app_id: &str, pushkey: &str) -> serde_json::Value {
        serde_json::json!({
            "notification": {
                "event_id": "$event1:example.test",
                "room_id": "!room:example.test",
                "counts": { "unread": 1 },
                "devices": [{ "app_id": app_id, "pushkey": pushkey }]
            }
        })
    }

    #[tokio::test]
    async fn known_app_is_accepted() {
        let r = test_router("[apps.\"org.example.app\"]\nkind = \"log\"");
        let (status, json) = notify_call(r, notification("org.example.app", "pk-1")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn unknown_app_is_skipped_by_default() {
        let r = test_router("");
        let (status, json) = notify_call(r, notification("org.example.unknown", "pk-2")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn unknown_app_is_rejected_when_configured() {
        let r = test_router("reject_unknown_apps = true");
        let (status, json) = notify_call(r, notification("org.example.unknown", "pk-3")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!(["pk-3"]));
    }

    #[tokio::test]
    async fn malformed_body_is_a_client_error() {
        let r = test_router("");
        let req = Request::builder()
            .method("POST")
            .uri("/_matrix/push/v1/notify")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{ not json"))
            .unwrap();
        let resp = r.oneshot(req).await.unwrap();
        assert!(resp.status().is_client_error());
    }

    #[tokio::test]
    async fn health_endpoint_answers() {
        let r = test_router("");
        let req = Request::builder()
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let resp = r.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    // --- queue mode ---

    /// Router in queue mode (token "test-token"), optionally with extra
    /// config appended (e.g. an explicit app entry).
    fn queue_router(extra_toml: &str) -> Router {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let token_path = std::env::temp_dir().join(format!(
            "pincerbell-test-qgw-token-{}-{seq}",
            std::process::id()
        ));
        std::fs::write(&token_path, "test-token\n").unwrap();
        let config: Config = ::toml::from_str(&format!(
            r#"
            [queue]
            auth_token_file = {token_path:?}

            {extra_toml}
            "#,
            token_path = token_path.display().to_string(),
        ))
        .unwrap();
        let router = router(Arc::new(AppState::new(config).unwrap()));
        std::fs::remove_file(token_path).ok();
        router
    }

    /// Calls a /_pincerbell endpoint with a bearer token.
    async fn pincerbell_call(
        router: Router,
        path: &str,
        token: Option<&str>,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let mut req = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(token) = token {
            req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let resp = router
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    /// A zero-timeout poll: returns whatever is queued right now.
    async fn poll_now(router: Router, token: Option<&str>) -> (StatusCode, serde_json::Value) {
        pincerbell_call(
            router,
            "/_pincerbell/v1/poll",
            token,
            serde_json::json!({"timeout_secs": 0}),
        )
        .await
    }

    #[tokio::test]
    async fn queue_mode_queues_and_strips_content() {
        let r = queue_router("");
        let body = serde_json::json!({
            "notification": {
                "event_id": "$event1:example.test",
                "room_id": "!room:example.test",
                "content": { "body": "must not cross the relay" },
                "counts": { "unread": 1 },
                "devices": [{ "app_id": "org.example.app", "pushkey": "pk-1" }]
            }
        });
        let (status, json) = notify_call(r.clone(), body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([]));

        let (status, json) = poll_now(r, Some("test-token")).await;
        assert_eq!(status, StatusCode::OK);
        let entries = json["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        let n = &entries[0]["notification"];
        assert_eq!(n["event_id"], "$event1:example.test");
        assert_eq!(n["devices"][0]["pushkey"], "pk-1");
        assert!(
            n.get("content").is_none(),
            "content must not cross the relay"
        );
    }

    #[tokio::test]
    async fn queue_endpoints_require_the_token() {
        let r = queue_router("");
        let (status, _) = poll_now(r.clone(), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = poll_now(r.clone(), Some("wrong")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = pincerbell_call(
            r,
            "/_pincerbell/v1/ack",
            Some("wrong"),
            serde_json::json!({"acked": []}),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn queue_endpoints_404_without_queue_mode() {
        let r = test_router("");
        let (status, _) = poll_now(r, Some("test-token")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn reported_rejection_answers_the_next_notify() {
        let r = queue_router("");
        let (status, _) = pincerbell_call(
            r.clone(),
            "/_pincerbell/v1/ack",
            Some("test-token"),
            serde_json::json!({
                "acked": [],
                "rejected_pushkeys": [{"app_id": "org.example.app", "pushkey": "pk-dead"}],
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, json) =
            notify_call(r.clone(), notification("org.example.app", "pk-dead")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!(["pk-dead"]));

        // ... and nothing was queued for the dead pushkey.
        let (_, json) = poll_now(r, Some("test-token")).await;
        assert_eq!(json["entries"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn explicit_app_wins_over_the_queue() {
        let r = queue_router("[apps.\"org.example.local\"]\nkind = \"log\"");
        let (status, json) =
            notify_call(r.clone(), notification("org.example.local", "pk-1")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([]));
        // Log-delivered directly, not queued.
        let (_, json) = poll_now(r, Some("test-token")).await;
        assert_eq!(json["entries"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn homeserver_retry_queues_only_once() {
        let r = queue_router("");
        let body = notification("org.example.app", "pk-1");
        let (status, _) = notify_call(r.clone(), body.clone()).await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = notify_call(r.clone(), body).await;
        assert_eq!(status, StatusCode::OK);
        let (_, json) = poll_now(r, Some("test-token")).await;
        assert_eq!(json["entries"].as_array().unwrap().len(), 1);
    }

    // --- FCM end-to-end against a mock server ---

    /// Throwaway RSA key generated FOR THESE TESTS ONLY (openssl genpkey);
    /// it authenticates nothing anywhere.
    const TEST_RSA_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDP8K93Jlsxp+QR
RlmCPhJLlSwW2bO0D00yqDB1zD7sE8UnTmepSg+kLOT7wUoEoHfqYPOM2cdTVAas
LHu9J1KFfYOTK0QrsL+7LrpRV82Hs/FtbHvTGhuoKHWpf6UyylucbaRNynuOa1A8
ymHTSV31UaWrq37PWzX8qx5PNIRvNwS0qrOmazWQXYoHG4ejobl5rEiYzwndnESW
7P2Gb3jNVBkIgg8vXjipnEOe/dZLAFzJOz15tiRv3832yakWbuuPUL7BgU9/8zm2
o9JIGG0xb49nqMwKM3j24N1aH6kA2x8EmLv87NXGZHtZx9v4Ij5fgL2/KEG7H8uu
wzLG5SOlAgMBAAECggEAXNFFKWzEGRqliXZ6/tGBLh7EguCjP9TysxFzLCnCznMW
tnBfgifuamylu6CwTvdn/4VOQYl2WUIxBkqG40x5n9+CSz9tWwk21DFL9oI4WoIe
WqcpcHX/cWS5/LJfBZhhIyanyBeBZnWNZ804tGzT1WygBEx1Os6ufv3M9jLtiIxa
2qMtZIG1msLUrc4kTtfRe6cLSlfrS0gUcWGz2QUstQuuPglld/3A6iAwQftlGXC6
bYiMSWBADg1FRVldxbqMxUJ58gS3nRgcHmcnvmam3iVqZZa4cXnYL9C0xNbvvedT
M1xN5n3yJ487aVjzncHgsmWUt7QXcTUva7b7DDCvYwKBgQDvznuLG7mjW5qUyo9M
O9cw7PCAzIYpAqUICisFJikwlHt7lhjyyq7EOJBF9Ts2UyvMJMAulxHpGpZ3RxiM
w9D7Ae29uL8ZVWLFoothurpyRpbBsPYyvvUx4fCnWKoOr+oJXsOUgivLC30dwYZO
CQsH+LximIZi/pawJh+eyPh4ewKBgQDd+1S43zO3YqcgKe5wrqSrQKADhVH8rXur
Tu8xn64sTdzlaxkMEbJkRCleimLiA5WlVQi9Z5MbQxuM0ujOTlE9oRH1Wf96EDDf
Rl0bsUGZFzifjTdp74ihP0tmpNPKQYxIwuLeiD7Gus3bPx9/+EHrELXzZT9+UHi8
zdfswLDqXwKBgQCJx6Ln2/geyYTZNEB81mzfKWNNPTVf3qsfIWhyPuivhsAj06tl
49nh13XdG/b3UXX6hqr8mcOqoKIOygRq7B7n+MW1ma4CSjLDxo46imSRP8liY+Aw
a9LI5D22iJS8d4oJ9C5+5wNuV519OTGHKF70J49lPqkHu6qsblsAigtofQKBgGEU
CjAzhNV9cmNxkxJ6fg9a2t/PTVS4te3sPlUwZSaBAsreNHz/vEl3ObRbxvTa5nYA
oyraAg6ZIZJLpn6a55KRP15SdpT2QblTd2Kl+W8vJZc5VfOhStph6OLB0NGSKvyj
Jj51zSZyCZcJmwgHFSTtEPWZ4NOn87V2PCkQ+A33AoGBAKMs/sf8JupQVN04FLUs
oBiNCWaE4/LkcPQQwHrdYMB7g6mm/w4FlSAyKaeiS8vT1XNRN/fsioiR5/X38sZo
tgz+jZx9zW5+HM9ltTybFbZHG/EIsYQsXMvzKbpXvEgMB+DhqBz045zvPWl9FHBa
tLxJR74/6WyQh19rA/hKULwq
-----END PRIVATE KEY-----
";

    /// Captured (authorization header, request body) pairs.
    type Captured = Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>;

    /// A fake token endpoint plus a messages:send endpoint whose response is
    /// selected by the message token: tok-unregistered -> 404 UNREGISTERED,
    /// tok-unavailable -> 503, anything else -> success.
    async fn spawn_mock_fcm() -> (String, Captured) {
        use axum::response::IntoResponse;

        let captured: Captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cap = captured.clone();
        let app = Router::new()
            .route(
                "/token",
                axum::routing::post(|| async {
                    Json(serde_json::json!({
                        "access_token": "test-bearer",
                        "expires_in": 3600,
                        "token_type": "Bearer",
                    }))
                }),
            )
            .route(
                "/v1/projects/test-project/messages:send",
                axum::routing::post(
                    move |headers: axum::http::HeaderMap, Json(body): Json<serde_json::Value>| {
                        let cap = cap.clone();
                        async move {
                            let auth = headers
                                .get(header::AUTHORIZATION)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("")
                                .to_owned();
                            let token = body["message"]["token"].as_str().unwrap_or("").to_owned();
                            cap.lock().unwrap().push((auth, body));
                            match token.as_str() {
                                "tok-unregistered" => (
                                    StatusCode::NOT_FOUND,
                                    Json(serde_json::json!({"error": {
                                        "code": 404,
                                        "status": "NOT_FOUND",
                                        "details": [{"errorCode": "UNREGISTERED"}],
                                    }})),
                                )
                                    .into_response(),
                                "tok-unavailable" => (
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    Json(serde_json::json!({"error": {
                                        "code": 503,
                                        "status": "UNAVAILABLE",
                                    }})),
                                )
                                    .into_response(),
                                _ => Json(serde_json::json!({
                                    "name": "projects/test-project/messages/1",
                                }))
                                .into_response(),
                            }
                        }
                    },
                ),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), captured)
    }

    /// Builds a router with one FCM app wired to the mock server.
    async fn fcm_router(api_root: &str) -> Router {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let sa_path = std::env::temp_dir().join(format!(
            "pincerbell-test-sa-{}-{seq}.json",
            std::process::id()
        ));
        std::fs::write(
            &sa_path,
            serde_json::json!({
                "type": "service_account",
                "project_id": "test-project",
                "private_key": TEST_RSA_KEY,
                "client_email": "test@test-project.iam.example.test",
                "token_uri": format!("{api_root}/token"),
            })
            .to_string(),
        )
        .unwrap();
        let config: Config = ::toml::from_str(&format!(
            r#"
            [apps."org.example.app"]
            kind = "fcm"
            service_account_file = {sa_path:?}
            api_root = "{api_root}"
            "#,
            sa_path = sa_path.display().to_string(),
        ))
        .unwrap();
        let router = router(Arc::new(AppState::new(config).unwrap()));
        std::fs::remove_file(sa_path).ok(); // read at startup, no longer needed
        router
    }

    #[tokio::test]
    async fn fcm_delivers_and_rejects_unregistered() {
        let (api_root, captured) = spawn_mock_fcm().await;
        let r = fcm_router(&api_root).await;

        let body = serde_json::json!({
            "notification": {
                "event_id": "$event1:example.test",
                "room_id": "!room:example.test",
                "counts": { "unread": 2 },
                "devices": [
                    { "app_id": "org.example.app", "pushkey": "tok-ok" },
                    { "app_id": "org.example.app", "pushkey": "tok-unregistered" },
                ],
            }
        });
        let (status, json) = notify_call(r, body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!(["tok-unregistered"]));

        let captured = captured.lock().unwrap();
        assert_eq!(captured.len(), 2);
        let (auth, msg) = &captured[0];
        assert_eq!(auth, "Bearer test-bearer");
        assert_eq!(msg["message"]["token"], "tok-ok");
        assert_eq!(msg["message"]["data"]["event_id"], "$event1:example.test");
        assert_eq!(msg["message"]["data"]["unread"], "2");
        assert_eq!(msg["message"]["android"]["priority"], "HIGH");
    }

    #[tokio::test]
    async fn fcm_transient_failure_asks_for_retry() {
        let (api_root, _captured) = spawn_mock_fcm().await;
        let r = fcm_router(&api_root).await;

        let (status, _) = notify_call(r, notification("org.example.app", "tok-unavailable")).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
    }

    // --- APNs end-to-end against a mock server ---

    /// Captured (headers of interest, body) pairs plus the device token
    /// from the URL.
    type ApnsCaptured = Arc<std::sync::Mutex<Vec<(String, serde_json::Value, serde_json::Value)>>>;

    /// Mock APNs: response selected by the device token in the URL:
    /// tok-gone -> 410 Unregistered, tok-throttle -> 429, else 200.
    async fn spawn_mock_apns() -> (String, ApnsCaptured) {
        use axum::response::IntoResponse;

        let captured: ApnsCaptured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cap = captured.clone();
        let app = Router::new().route(
            "/3/device/{token}",
            axum::routing::post(
                move |axum::extract::Path(token): axum::extract::Path<String>,
                      headers: axum::http::HeaderMap,
                      Json(body): Json<serde_json::Value>| {
                    let cap = cap.clone();
                    async move {
                        let h = |name: &str| {
                            headers
                                .get(name)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("")
                                .to_owned()
                        };
                        let meta = serde_json::json!({
                            "authorization": h("authorization"),
                            "apns-topic": h("apns-topic"),
                            "apns-push-type": h("apns-push-type"),
                            "apns-priority": h("apns-priority"),
                        });
                        cap.lock().unwrap().push((token.clone(), meta, body));
                        match token.as_str() {
                            "tok-gone" => (
                                StatusCode::GONE,
                                Json(serde_json::json!({"reason": "Unregistered"})),
                            )
                                .into_response(),
                            "tok-throttle" => (
                                StatusCode::TOO_MANY_REQUESTS,
                                Json(serde_json::json!({"reason": "TooManyRequests"})),
                            )
                                .into_response(),
                            _ => StatusCode::OK.into_response(),
                        }
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), captured)
    }

    /// Builds a router with one APNs app wired to the mock server.
    async fn apns_router(api_root: &str) -> Router {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let key_path = std::env::temp_dir().join(format!(
            "pincerbell-test-apns-gw-{}-{seq}.p8",
            std::process::id()
        ));
        std::fs::write(&key_path, crate::apns::tests::TEST_EC_KEY).unwrap();
        let config: Config = ::toml::from_str(&format!(
            r#"
            [apps."org.example.iosapp"]
            kind = "apns"
            key_file = {key_path:?}
            key_id = "TESTKEY123"
            team_id = "TESTTEAM12"
            topic = "org.example.iosapp"
            api_root = "{api_root}"

            [apps."org.example.iosapp.voip"]
            kind = "apns"
            key_file = {key_path:?}
            key_id = "TESTKEY123"
            team_id = "TESTTEAM12"
            topic = "org.example.iosapp.voip"
            api_root = "{api_root}"
            push_type = "voip"
            "#,
            key_path = key_path.display().to_string(),
        ))
        .unwrap();
        let router = router(Arc::new(AppState::new(config).unwrap()));
        std::fs::remove_file(key_path).ok(); // read at startup, no longer needed
        router
    }

    #[tokio::test]
    async fn apns_delivers_and_rejects_unregistered() {
        let (api_root, captured) = spawn_mock_apns().await;
        let r = apns_router(&api_root).await;

        let body = serde_json::json!({
            "notification": {
                "event_id": "$event1:example.test",
                "room_id": "!room:example.test",
                "counts": { "unread": 2 },
                "devices": [
                    { "app_id": "org.example.iosapp", "pushkey": "tok-ios-ok" },
                    { "app_id": "org.example.iosapp", "pushkey": "tok-gone" },
                ],
            }
        });
        let (status, json) = notify_call(r, body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!(["tok-gone"]));

        let captured = captured.lock().unwrap();
        assert_eq!(captured.len(), 2);
        let (token, meta, payload) = &captured[0];
        assert_eq!(token, "tok-ios-ok");
        assert!(
            meta["authorization"]
                .as_str()
                .unwrap()
                .starts_with("bearer ")
        );
        assert_eq!(meta["apns-topic"], "org.example.iosapp");
        assert_eq!(meta["apns-push-type"], "alert");
        assert_eq!(meta["apns-priority"], "10");
        assert_eq!(payload["aps"]["mutable-content"], 1);
        assert_eq!(payload["aps"]["badge"], 2);
        assert_eq!(payload["event_id"], "$event1:example.test");
    }

    #[tokio::test]
    async fn apns_transient_failure_asks_for_retry() {
        let (api_root, _captured) = spawn_mock_apns().await;
        let r = apns_router(&api_root).await;

        let (status, _) = notify_call(r, notification("org.example.iosapp", "tok-throttle")).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
    }

    // --- WebPush end-to-end against a mock push service ---

    /// Captured (headers of interest, raw body) pairs.
    type PushCaptured = Arc<std::sync::Mutex<Vec<(serde_json::Value, Vec<u8>)>>>;

    /// Mock push service: /sub-ok accepts (201), /sub-gone answers 410,
    /// /sub-redirect answers 307 pointing at /sub-ok.
    async fn spawn_mock_pushservice() -> (String, PushCaptured) {
        use axum::response::IntoResponse;

        let captured: PushCaptured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cap = captured.clone();
        let handler = move |axum::extract::Path(sub): axum::extract::Path<String>,
                            headers: axum::http::HeaderMap,
                            body: axum::body::Bytes| {
            let cap = cap.clone();
            async move {
                let h = |name: &str| {
                    headers
                        .get(name)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned()
                };
                let meta = serde_json::json!({
                    "authorization": h("authorization"),
                    "content-encoding": h("content-encoding"),
                    "ttl": h("ttl"),
                    "urgency": h("urgency"),
                });
                cap.lock().unwrap().push((meta, body.to_vec()));
                match sub.as_str() {
                    "sub-gone" => StatusCode::GONE.into_response(),
                    "sub-redirect" => (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(axum::http::header::LOCATION, "/push/sub-ok")],
                    )
                        .into_response(),
                    _ => StatusCode::CREATED.into_response(),
                }
            }
        };
        let app = Router::new().route("/push/{sub}", axum::routing::post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), captured)
    }

    /// Builds a router with one webpush app; the VAPID key reuses the APNs
    /// test key (both are P-256).
    async fn webpush_router() -> Router {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let key_path = std::env::temp_dir().join(format!(
            "pincerbell-test-vapid-{}-{seq}.pem",
            std::process::id()
        ));
        std::fs::write(&key_path, crate::apns::tests::TEST_EC_KEY).unwrap();
        let config: Config = ::toml::from_str(&format!(
            r#"
            [apps."org.example.web"]
            kind = "webpush"
            vapid_private_key = {key_path:?}
            vapid_contact_email = "admin@example.test"
            allowed_endpoints = ["127.0.0.1"]
            "#,
            key_path = key_path.display().to_string(),
        ))
        .unwrap();
        let router = router(Arc::new(AppState::new(config).unwrap()));
        std::fs::remove_file(key_path).ok();
        router
    }

    fn webpush_device(endpoint: &str, ua_public: &[u8], auth: &[u8]) -> serde_json::Value {
        use base64::Engine;
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        serde_json::json!({
            "app_id": "org.example.web",
            "pushkey": b64.encode(ua_public),
            "data": { "endpoint": endpoint, "auth": b64.encode(auth) },
        })
    }

    #[tokio::test]
    async fn webpush_delivers_encrypted_and_subscriber_can_decrypt() {
        use p256::elliptic_curve::sec1::ToEncodedPoint;

        let (root, captured) = spawn_mock_pushservice().await;
        let r = webpush_router().await;

        let ua_secret = p256::SecretKey::random(&mut rand_core::OsRng);
        let ua_public = ua_secret.public_key().to_encoded_point(false);
        let auth = b"0123456789abcdef";

        let body = serde_json::json!({
            "notification": {
                "event_id": "$event1:example.test",
                "room_id": "!room:example.test",
                "sender": "@alice:example.test",
                "counts": { "unread": 5 },
                "content": { "body": "must not be forwarded" },
                "devices": [
                    webpush_device(&format!("{root}/push/sub-ok"), ua_public.as_bytes(), auth),
                ],
            }
        });
        let (status, json) = notify_call(r, body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([]));

        let captured = captured.lock().unwrap();
        assert_eq!(captured.len(), 1);
        let (meta, raw) = &captured[0];
        let authz = meta["authorization"].as_str().unwrap();
        assert!(authz.starts_with("vapid t="), "VAPID scheme: {authz}");
        assert!(authz.contains(", k="), "VAPID public key: {authz}");
        assert_eq!(meta["content-encoding"], "aes128gcm");
        assert_eq!(meta["ttl"], "86400");
        assert_eq!(meta["urgency"], "high");

        // The subscriber (and only it) can decrypt; metadata inside, no
        // event content.
        let plaintext = crate::webpush::tests::decrypt(raw, &ua_secret, auth);
        let payload: serde_json::Value = serde_json::from_slice(&plaintext).unwrap();
        assert_eq!(payload["event_id"], "$event1:example.test");
        assert_eq!(payload["unread"], 5);
        assert!(payload.get("content").is_none());
    }

    #[tokio::test]
    async fn webpush_gone_subscription_is_rejected() {
        use p256::elliptic_curve::sec1::ToEncodedPoint;

        let (root, _captured) = spawn_mock_pushservice().await;
        let r = webpush_router().await;

        let ua_secret = p256::SecretKey::random(&mut rand_core::OsRng);
        let ua_public = ua_secret.public_key().to_encoded_point(false);
        let device = webpush_device(
            &format!("{root}/push/sub-gone"),
            ua_public.as_bytes(),
            b"0123456789abcdef",
        );
        let pushkey = device["pushkey"].clone();

        let body = serde_json::json!({
            "notification": {
                "event_id": "$event2:example.test",
                "room_id": "!room:example.test",
                "devices": [device],
            }
        });
        let (status, json) = notify_call(r, body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([pushkey]));
    }

    /// A redirect could re-target the request outside the allowlist, so it
    /// is never followed: the push service is contacted exactly once.
    #[tokio::test]
    async fn webpush_redirect_is_not_followed() {
        use p256::elliptic_curve::sec1::ToEncodedPoint;

        let (root, captured) = spawn_mock_pushservice().await;
        let r = webpush_router().await;

        let ua_secret = p256::SecretKey::random(&mut rand_core::OsRng);
        let ua_public = ua_secret.public_key().to_encoded_point(false);
        let body = serde_json::json!({
            "notification": {
                "event_id": "$event4:example.test",
                "room_id": "!room:example.test",
                "devices": [webpush_device(
                    &format!("{root}/push/sub-redirect"),
                    ua_public.as_bytes(),
                    b"0123456789abcdef",
                )],
            }
        });
        let (status, json) = notify_call(r, body).await;
        // Skipped, not rejected -- a redirecting service is not a dead pushkey.
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([]));
        assert_eq!(
            captured.lock().unwrap().len(),
            1,
            "the redirect target must never be contacted"
        );
    }

    #[tokio::test]
    async fn webpush_disallowed_endpoint_is_never_contacted() {
        use p256::elliptic_curve::sec1::ToEncodedPoint;

        let (_root, captured) = spawn_mock_pushservice().await;
        let r = webpush_router().await;

        let ua_secret = p256::SecretKey::random(&mut rand_core::OsRng);
        let ua_public = ua_secret.public_key().to_encoded_point(false);
        let body = serde_json::json!({
            "notification": {
                "event_id": "$event3:example.test",
                "room_id": "!room:example.test",
                "devices": [
                    webpush_device("https://internal.example.test/push/x", ua_public.as_bytes(), b"0123456789abcdef"),
                ],
            }
        });
        let (status, json) = notify_call(r, body).await;
        // Skipped, not rejected -- an allowlist gap must not delete pushers.
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([]));
        assert!(
            captured.lock().unwrap().is_empty(),
            "endpoint must never be contacted"
        );
    }

    #[tokio::test]
    async fn apns_voip_app_sends_voip_type_at_full_priority() {
        let (api_root, captured) = spawn_mock_apns().await;
        let r = apns_router(&api_root).await;

        let body = serde_json::json!({
            "notification": {
                "event_id": "$call1:example.test",
                "room_id": "!room:example.test",
                "type": "m.call.invite",
                "prio": "low", // voip must STILL go out at full priority
                "devices": [
                    { "app_id": "org.example.iosapp.voip", "pushkey": "tok-voip" },
                ],
            }
        });
        let (status, json) = notify_call(r, body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["rejected"], serde_json::json!([]));

        let captured = captured.lock().unwrap();
        let (token, meta, payload) = &captured[0];
        assert_eq!(token, "tok-voip");
        assert_eq!(meta["apns-topic"], "org.example.iosapp.voip");
        assert_eq!(meta["apns-push-type"], "voip");
        assert_eq!(meta["apns-priority"], "10");
        assert!(payload["aps"].as_object().unwrap().is_empty());
        assert_eq!(payload["type"], "m.call.invite");
    }
}
