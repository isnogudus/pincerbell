//! Poll side of the queue/poll relay.
//!
//! One task per configured `[[poll]]` upstream: long-poll the queue-side
//! instance over HTTPS, run every fetched entry through the same delivery
//! pipeline the local notify endpoint uses (providers, duplicate
//! suppression), then acknowledge. Entries whose delivery failed
//! transiently are NOT acknowledged -- the upstream lease expiry is the
//! retry mechanism, taking the role the homeserver's 502-retry plays in
//! direct mode. Pushkeys a push service declared invalid are reported with
//! the ack; the queue side answers `rejected` to the homeserver's next
//! notify for them.
//!
//! A batch is split by push service (`app_id`): the services are worked
//! through concurrently, each one strictly in queue order. Concurrency
//! across services keeps a slow or dead one from holding up the healthy
//! ones; the order within a service is what keeps a device's unread count
//! right -- the count that arrives last wins, so an older notification
//! must never overtake a newer one. A service that keeps failing is paused
//! (see [`Services`]) instead of being retried entry by entry, timeout by
//! timeout, while everything else waits for the batch to finish.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tracing::Instrument;

use crate::api::Notification;
use crate::config::PollUpstream;
use crate::gateway::{AppState, Disposition, deliver_one};
use crate::queue::{AckRequest, PollEntry, PollRequest, PollResponse, RejectedPushkey};

/// TCP keepalive probes start after this much silence on the socket --
/// well inside the shortest idle timeouts seen on stateful firewalls and
/// NAT devices (commonly 60 s and up).
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);
/// HTTP/2 PING interval (only effective when the upstream negotiates h2),
/// sent while a long-poll is in flight and while the connection idles.
const H2_PING_INTERVAL: Duration = Duration::from_secs(20);
/// An unanswered PING closes the connection after this long, so a dead
/// path is noticed in ~30 s total instead of after the request timeout.
const H2_PING_TIMEOUT: Duration = Duration::from_secs(10);
/// Pooled connections unused for longer are dropped: after a delivery
/// batch that took longer than this, the ack opens a fresh connection
/// instead of gambling on one a middlebox may have expired meanwhile.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(20);

/// This many transient failures in a row pause a push service.
const SERVICE_FAILURE_LIMIT: u32 = 3;
/// How long a paused service is left alone before one entry probes it
/// again. It equals the queue side's default lease: the entries held back
/// during the pause come back just as it ends, and the oldest of them is
/// the probe.
const SERVICE_PAUSE: Duration = Duration::from_secs(60);

#[derive(Default)]
struct ServiceHealth {
    /// Transient failures since the last success.
    failures: u32,
    /// Set while the service is paused. Once the instant has passed the
    /// service is on probation: the next attempt decides between resuming
    /// and another pause.
    paused_until: Option<Instant>,
}

/// Per-service circuit breaker of one upstream. Without it a dead push
/// service costs a full request timeout per entry, and since the next poll
/// only starts once the whole batch is settled, every healthy service
/// would wait along. A paused service's entries are left unacknowledged
/// without an attempt -- the upstream lease brings them back.
struct Services {
    pause: Duration,
    health: Mutex<HashMap<String, ServiceHealth>>,
}

impl Services {
    fn new(pause: Duration) -> Self {
        Services {
            pause,
            health: Mutex::new(HashMap::new()),
        }
    }

    fn is_paused_at(&self, now: Instant, app_id: &str) -> bool {
        let health = self.health.lock().unwrap();
        health
            .get(app_id)
            .and_then(|h| h.paused_until)
            .is_some_and(|until| now < until)
    }

    /// The service answered: any verdict on a pushkey counts, only
    /// transient failures say something about the service itself.
    fn success(&self, app_id: &str) {
        let mut health = self.health.lock().unwrap();
        if let Some(h) = health.remove(app_id)
            && h.paused_until.is_some()
        {
            tracing::info!(
                app_id,
                "push service answers again, resuming its deliveries"
            );
        }
    }

    fn failure_at(&self, now: Instant, app_id: &str) {
        let mut health = self.health.lock().unwrap();
        let h = health.entry(app_id.to_owned()).or_default();
        if h.paused_until.is_some() {
            // The probe after a pause failed: straight back to pausing,
            // one failure is verdict enough.
            h.paused_until = Some(now + self.pause);
            tracing::warn!(
                app_id,
                pause_secs = self.pause.as_secs(),
                "push service still failing, pausing its deliveries again"
            );
            return;
        }
        h.failures += 1;
        if h.failures >= SERVICE_FAILURE_LIMIT {
            h.paused_until = Some(now + self.pause);
            tracing::warn!(
                app_id,
                failures = h.failures,
                pause_secs = self.pause.as_secs(),
                "push service keeps failing, pausing its deliveries"
            );
        }
    }
}

/// A `[[poll]]` upstream with its token loaded and its HTTP client built;
/// fails fast at startup on an unreadable token file or a malformed proxy
/// URL, like the other credential files.
pub struct Upstream {
    /// Log label: the configured `name`, else the URL without its scheme.
    label: String,
    url: String,
    token: String,
    timeout_secs: u64,
    max_batch: usize,
    client: reqwest::Client,
    services: Services,
}

impl Upstream {
    /// `name` is the log label to use instead of the URL -- the caller
    /// passes `cfg.name()` unless it had to discard it as a duplicate.
    pub fn load(
        cfg: &PollUpstream,
        defaults: &crate::config::PollDefaults,
        name: Option<&str>,
    ) -> Result<Upstream, String> {
        // No overall timeout: requests hold up to the long-poll duration;
        // poll_once bounds each request individually.
        //
        // A long-poll is silent for up to 60 s while it waits, and the
        // connection sits idle for however long delivery takes between a
        // poll and its ack. Stateful firewalls and NAT tables drop such
        // connections -- often silently, which would leave a request
        // hanging until its timeout. Three layers of keepalive keep that
        // from happening: TCP keepalive probes hold the NAT/firewall entry
        // open; HTTP/2 PINGs (where the upstream speaks h2) detect a dead
        // connection in seconds instead of after the request timeout; and
        // a short pool idle timeout makes the ack open a fresh connection
        // rather than reuse one that sat unused through a long delivery.
        let client = crate::provider::client_builder(&cfg.http_options(&defaults.http))
            .map_err(|e| format!("poll {}: {e}", cfg.url))?
            .tcp_keepalive(TCP_KEEPALIVE)
            .http2_keep_alive_interval(H2_PING_INTERVAL)
            .http2_keep_alive_timeout(H2_PING_TIMEOUT)
            .http2_keep_alive_while_idle(true)
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .build()
            .map_err(|e| format!("poll {}: {e}", cfg.url))?;
        let raw = std::fs::read_to_string(&cfg.auth_token_file).map_err(|e| {
            format!(
                "poll auth_token_file {}: {e}",
                cfg.auth_token_file.display()
            )
        })?;
        let token = raw.trim();
        if token.is_empty() {
            return Err(format!(
                "poll auth_token_file {} is empty",
                cfg.auth_token_file.display()
            ));
        }
        let url = cfg.url.trim_end_matches('/').to_owned();
        Ok(Upstream {
            label: name.unwrap_or_else(|| url_label(&url)).to_owned(),
            url,
            token: token.to_owned(),
            timeout_secs: cfg.timeout_secs(defaults),
            max_batch: cfg.max_batch(defaults),
            client,
            services: Services::new(SERVICE_PAUSE),
        })
    }
}

/// Preflight liveness probe of an upstream's /health endpoint, over the
/// same client (proxy, TLS options) the poll loop uses. Any HTTP response
/// proves the transport path works -- an unexpected status usually just
/// means the upstream's reverse proxy does not route /health.
pub async fn health_check(up: &Upstream) -> Result<reqwest::StatusCode, String> {
    let resp = up
        .client
        .get(format!("{}/health", up.url))
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    Ok(resp.status())
}

/// The default log label of an upstream: its URL without the scheme
/// ("push-edge.example.org", "10.0.0.5:8443/relay").
fn url_label(url: &str) -> &str {
    url.split_once("://").map_or(url, |(_, rest)| rest)
}

impl Upstream {
    /// Short log label of this upstream.
    pub fn label(&self) -> &str {
        &self.label
    }
}

/// The span every log line of an upstream's loop runs in. It tags not just
/// the poller's own messages but everything logged further down while an
/// entry of that upstream is delivered (`delivered`, `pushkey invalid`,
/// transient failures, provider-internal warnings) with
/// `poll{upstream=...}` -- with several upstreams that is the only way to
/// tell which queue side a notification came from.
fn upstream_span(up: &Upstream) -> tracing::Span {
    tracing::info_span!("poll", upstream = up.label())
}

/// The per-upstream loop: poll, deliver, ack, forever. Connection errors
/// back off exponentially (1s..60s) and reset on the next success.
pub async fn run(state: Arc<AppState>, up: Upstream) {
    let span = upstream_span(&up);
    run_loop(state, up).instrument(span).await
}

async fn run_loop(state: Arc<AppState>, up: Upstream) {
    // Log whether the upstream is alive before the first poll; not fatal
    // either way, the loop below retries with backoff.
    match health_check(&up).await {
        Ok(status) if status.is_success() => {
            tracing::info!("upstream health check: ok");
        }
        Ok(status) => tracing::warn!(
            %status,
            "upstream reachable, but /health answered unexpectedly \
             (does its reverse proxy route /health?)"
        ),
        Err(e) => {
            tracing::warn!(error = %e, "upstream health check failed");
        }
    }
    let mut backoff = Duration::from_secs(1);
    tracing::info!(url = %up.url, "polling upstream queue");
    loop {
        match poll_once(&state, &up).await {
            Ok(_) => backoff = Duration::from_secs(1),
            Err(e) => {
                tracing::warn!(error = %e, "poll failed, backing off");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
    }
}

/// One poll/deliver/ack cycle; returns the number of fetched entries. An
/// empty long-poll timeout is a normal Ok(0).
pub async fn poll_once(state: &AppState, up: &Upstream) -> Result<usize, String> {
    let resp = up
        .client
        .post(format!("{}/_pincerbell/v1/poll", up.url))
        .bearer_auth(&up.token)
        // Room on top of the server-side hold, not a second poll interval.
        // saturating_add: a pathological `poll_timeout_secs` near u64::MAX
        // must not wrap the request timeout back down to a small value (which
        // would make every poll fail against the server's 60 s cap).
        .timeout(Duration::from_secs(up.timeout_secs.saturating_add(30)))
        .json(&PollRequest {
            timeout_secs: Some(up.timeout_secs),
            max: Some(up.max_batch),
        })
        .send()
        .await
        .map_err(|e| format!("poll: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("poll: upstream answered {}", resp.status()));
    }
    let resp: PollResponse = resp.json().await.map_err(|e| format!("poll body: {e}"))?;

    let fetched = resp.entries.len();
    if fetched > 0 {
        tracing::debug!(entries = fetched, "fetched from upstream");
    }

    let ack = deliver_batch(state, &up.services, resp.entries).await;

    if !ack.acked.is_empty() || !ack.rejected_pushkeys.is_empty() {
        let resp = up
            .client
            .post(format!("{}/_pincerbell/v1/ack", up.url))
            .bearer_auth(&up.token)
            .timeout(Duration::from_secs(30))
            .json(&ack)
            .send()
            .await
            .map_err(|e| format!("ack: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("ack: upstream answered {}", resp.status()));
        }
    }
    Ok(fetched)
}

/// Delivers one fetched batch and returns what to acknowledge: the batch
/// is split by push service, the services run concurrently, each one in
/// queue order.
async fn deliver_batch(
    state: &AppState,
    services: &Services,
    entries: Vec<PollEntry>,
) -> AckRequest {
    let mut ack = AckRequest::default();
    // Lanes in order of first appearance; queue entries carry exactly one
    // device, whose app_id names the lane.
    let mut lanes: Vec<(String, Vec<(u64, Notification)>)> = Vec::new();
    let mut lane_of: HashMap<String, usize> = HashMap::new();
    for entry in entries {
        let n: Notification = match serde_json::from_value(entry.notification) {
            Ok(n) => n,
            Err(e) => {
                // A malformed entry must not redeliver forever: ack it away.
                tracing::warn!(id = entry.id, error = %e, "unreadable queue entry, discarding");
                ack.acked.push(entry.id);
                continue;
            }
        };
        let app_id = n
            .devices
            .first()
            .map(|d| d.app_id.clone())
            .unwrap_or_default();
        let lane = *lane_of.entry(app_id.clone()).or_insert_with(|| {
            lanes.push((app_id, Vec::new()));
            lanes.len() - 1
        });
        lanes[lane].1.push((entry.id, n));
    }

    // Joined in this task rather than spawned: the lanes stay inside the
    // upstream's log span, and there are only as many as configured apps.
    let settled = futures::future::join_all(
        lanes
            .into_iter()
            .map(|(_, entries)| deliver_lane(state, services, entries)),
    )
    .await;
    for lane in settled {
        ack.acked.extend(lane.acked);
        ack.rejected_pushkeys.extend(lane.rejected_pushkeys);
    }
    ack
}

/// One service's share of a batch, strictly in queue order. An entry that
/// is not settled stays unacknowledged, and the upstream lease redelivers
/// it (our duplicate suppression shields any device of the entry that did
/// succeed).
async fn deliver_lane(
    state: &AppState,
    services: &Services,
    entries: Vec<(u64, Notification)>,
) -> AckRequest {
    let mut ack = AckRequest::default();
    // Devices with a transient failure in this batch: their later entries
    // wait too, or they would overtake the failed one's redelivery.
    let mut held: HashSet<(String, String)> = HashSet::new();
    // Devices whose pushkey was rejected in this batch: nothing later can
    // reach them, so their entries are settled without asking again.
    let mut dead: HashSet<(String, String)> = HashSet::new();
    for (id, n) in entries {
        let mut settled = true;
        for device in &n.devices {
            let key = (device.app_id.clone(), device.pushkey.clone());
            if dead.contains(&key) {
                continue;
            }
            if held.contains(&key) || services.is_paused_at(Instant::now(), &device.app_id) {
                settled = false;
                continue;
            }
            match deliver_one(state, &n, device).await {
                Disposition::Fine => services.success(&device.app_id),
                Disposition::Reject(pushkey) => {
                    services.success(&device.app_id);
                    ack.rejected_pushkeys.push(RejectedPushkey {
                        app_id: device.app_id.clone(),
                        pushkey,
                    });
                    dead.insert(key);
                }
                Disposition::Transient => {
                    services.failure_at(Instant::now(), &device.app_id);
                    held.insert(key);
                    settled = false;
                }
            }
        }
        if settled {
            ack.acked.push(id);
        }
    }
    ack
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::config::Config;
    use crate::gateway;

    /// Spawns a real queue-side pincerbell (token "relay-token") and returns
    /// its base URL.
    async fn spawn_queue_side() -> String {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let token_path = std::env::temp_dir().join(format!(
            "pincerbell-test-relay-token-{}-{seq}",
            std::process::id()
        ));
        std::fs::write(&token_path, "relay-token\n").unwrap();
        let config: Config = ::toml::from_str(&format!(
            r#"
            [queue]
            auth_token_file = {token_path:?}
            "#,
            token_path = token_path.display().to_string(),
        ))
        .unwrap();
        let router = gateway::router(Arc::new(gateway::AppState::new(config).unwrap()));
        std::fs::remove_file(token_path).ok();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        format!("http://{addr}")
    }

    fn poll_side_state(toml: &str) -> AppState {
        let config: Config = ::toml::from_str(toml).unwrap();
        gateway::AppState::new(config).unwrap()
    }

    fn upstream(url: &str) -> Upstream {
        Upstream {
            label: url_label(url).to_owned(),
            url: url.to_owned(),
            token: "relay-token".to_owned(),
            timeout_secs: 0, // empty polls return immediately in tests
            max_batch: 100,
            client: reqwest::Client::new(),
            services: Services::new(SERVICE_PAUSE),
        }
    }

    async fn notify(url: &str, app_id: &str, pushkey: &str) -> (u16, serde_json::Value) {
        let resp = reqwest::Client::new()
            .post(format!("{url}/_matrix/push/v1/notify"))
            .json(&serde_json::json!({
                "notification": {
                    "event_id": "$event1:example.test",
                    "room_id": "!room:example.test",
                    "counts": { "unread": 1 },
                    "devices": [{ "app_id": app_id, "pushkey": pushkey }]
                }
            }))
            .send()
            .await
            .unwrap();
        let status = resp.status().as_u16();
        (status, resp.json().await.unwrap())
    }

    #[tokio::test]
    async fn health_check_reports_a_live_upstream() {
        let url = spawn_queue_side().await;
        let status = health_check(&upstream(&url)).await.unwrap();
        assert!(status.is_success());
    }

    #[tokio::test]
    async fn health_check_reports_a_dead_upstream() {
        // Bind and drop: the port is (momentarily) unoccupied.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        health_check(&upstream(&url)).await.unwrap_err();
    }

    #[tokio::test]
    async fn end_to_end_queue_to_delivery() {
        let url = spawn_queue_side().await;
        let (status, json) = notify(&url, "org.example.app", "pk-1").await;
        assert_eq!(status, 200);
        assert_eq!(json["rejected"], serde_json::json!([]));

        let state = poll_side_state("[apps.\"org.example.app\"]\nkind = \"log\"");
        let n = poll_once(&state, &upstream(&url)).await.unwrap();
        assert_eq!(n, 1, "the queued entry is fetched and log-delivered");

        // Acked upstream: nothing left to fetch.
        let n = poll_once(&state, &upstream(&url)).await.unwrap();
        assert_eq!(n, 0);
    }

    /// Every entry of one poll batch is delivered and acked together:
    /// three devices queued, three delivered, nothing left.
    #[tokio::test]
    async fn multiple_entries_are_delivered_and_acked() {
        let url = spawn_queue_side().await;
        for pk in ["pk-1", "pk-2", "pk-3"] {
            let (status, _) = notify(&url, "org.example.app", pk).await;
            assert_eq!(status, 200);
        }

        let state = poll_side_state("[apps.\"org.example.app\"]\nkind = \"log\"");
        let n = poll_once(&state, &upstream(&url)).await.unwrap();
        assert_eq!(n, 3, "all three queued entries are fetched");

        // All acked: nothing left to fetch.
        let n = poll_once(&state, &upstream(&url)).await.unwrap();
        assert_eq!(n, 0);
    }

    // --- per-service lanes and the pause rule, against a mock APNs ---

    /// Mock APNs, behavior chosen by the device token's prefix: `fail-`
    /// answers 503, `gone-` 410 Unregistered, `wait-` holds its response
    /// until a `go-` request arrives; everything else is accepted. While
    /// `down` is set, every request answers 503.
    #[derive(Clone, Default)]
    struct MockApns {
        tokens: Arc<std::sync::Mutex<Vec<String>>>,
        go: Arc<tokio::sync::Notify>,
        down: Arc<std::sync::atomic::AtomicBool>,
    }

    impl MockApns {
        fn tokens(&self) -> Vec<String> {
            self.tokens.lock().unwrap().clone()
        }
    }

    async fn spawn_mock_apns() -> (String, MockApns) {
        use axum::http::StatusCode;
        use axum::response::IntoResponse;

        let mock = MockApns::default();
        let m = mock.clone();
        let app = axum::Router::new().route(
            "/3/device/{token}",
            axum::routing::post(
                move |axum::extract::Path(token): axum::extract::Path<String>| {
                    let m = m.clone();
                    async move {
                        m.tokens.lock().unwrap().push(token.clone());
                        if m.down.load(std::sync::atomic::Ordering::SeqCst) {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        match token.split('-').next().unwrap_or("") {
                            "fail" => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                            "gone" => (
                                StatusCode::GONE,
                                axum::Json(serde_json::json!({"reason": "Unregistered"})),
                            )
                                .into_response(),
                            "wait" => {
                                m.go.notified().await;
                                StatusCode::OK.into_response()
                            }
                            "go" => {
                                // notify_one keeps a permit, so the order
                                // of the two requests does not matter.
                                m.go.notify_one();
                                StatusCode::OK.into_response()
                            }
                            _ => StatusCode::OK.into_response(),
                        }
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), mock)
    }

    /// A poll-side state with the APNs apps "app.a" and "app.b", both wired
    /// to the mock.
    fn apns_state(api_root: &str) -> AppState {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let key_path = std::env::temp_dir().join(format!(
            "pincerbell-test-apns-poll-{}-{seq}.p8",
            std::process::id()
        ));
        std::fs::write(&key_path, crate::apns::tests::TEST_EC_KEY).unwrap();
        let app = |id: &str| {
            format!(
                r#"
                [apps."{id}"]
                kind = "apns"
                key_file = {key_path:?}
                key_id = "TESTKEY123"
                team_id = "TESTTEAM12"
                topic = "{id}"
                api_root = "{api_root}"
                "#,
                key_path = key_path.display().to_string(),
            )
        };
        let state = poll_side_state(&format!("{}{}", app("app.a"), app("app.b")));
        std::fs::remove_file(key_path).ok(); // read at startup, no longer needed
        state
    }

    /// A queue entry as the queue side hands it out; the event id is unique
    /// per entry so duplicate suppression stays out of the way.
    fn entry(id: u64, app_id: &str, pushkey: &str) -> PollEntry {
        PollEntry {
            id,
            notification: serde_json::json!({
                "event_id": format!("$event{id}:example.test"),
                "room_id": "!room:example.test",
                "counts": { "unread": 1 },
                "devices": [{ "app_id": app_id, "pushkey": pushkey }]
            }),
        }
    }

    fn sorted(mut ids: Vec<u64>) -> Vec<u64> {
        ids.sort_unstable();
        ids
    }

    /// app.a's request is only answered once app.b's has arrived: delivered
    /// one after another, this batch could never finish.
    #[tokio::test]
    async fn services_are_delivered_concurrently() {
        let (root, mock) = spawn_mock_apns().await;
        let state = apns_state(&root);
        let services = Services::new(SERVICE_PAUSE);

        let batch = vec![entry(1, "app.a", "wait-1"), entry(2, "app.b", "go-1")];
        let ack = tokio::time::timeout(
            Duration::from_secs(5),
            deliver_batch(&state, &services, batch),
        )
        .await
        .expect("the services must not wait for each other");
        assert_eq!(sorted(ack.acked), [1, 2]);
        assert_eq!(mock.tokens().len(), 2);
    }

    #[tokio::test]
    async fn one_service_is_delivered_in_queue_order() {
        let (root, mock) = spawn_mock_apns().await;
        let state = apns_state(&root);
        let services = Services::new(SERVICE_PAUSE);

        let batch = vec![
            entry(1, "app.a", "tok-1"),
            entry(2, "app.a", "tok-2"),
            entry(3, "app.a", "tok-1"),
            entry(4, "app.a", "tok-3"),
        ];
        let ack = deliver_batch(&state, &services, batch).await;
        assert_eq!(ack.acked, [1, 2, 3, 4]);
        assert_eq!(mock.tokens(), ["tok-1", "tok-2", "tok-1", "tok-3"]);
    }

    /// After a transient failure the device's later entries are held back,
    /// unacknowledged: delivered now, they would overtake the redelivery of
    /// the failed one. Other devices are unaffected.
    #[tokio::test]
    async fn failed_device_holds_back_its_later_entries() {
        let (root, mock) = spawn_mock_apns().await;
        let state = apns_state(&root);
        let services = Services::new(SERVICE_PAUSE);

        let batch = vec![
            entry(1, "app.a", "fail-1"),
            entry(2, "app.a", "tok-2"),
            entry(3, "app.a", "fail-1"),
        ];
        let ack = deliver_batch(&state, &services, batch).await;
        assert_eq!(ack.acked, [2]);
        assert_eq!(
            mock.tokens(),
            ["fail-1", "tok-2"],
            "entry 3 is not attempted"
        );
    }

    /// A rejected pushkey settles the device's later entries without asking
    /// the service again, and is reported once.
    #[tokio::test]
    async fn rejected_pushkey_settles_its_later_entries() {
        let (root, mock) = spawn_mock_apns().await;
        let state = apns_state(&root);
        let services = Services::new(SERVICE_PAUSE);

        let batch = vec![entry(1, "app.a", "gone-1"), entry(2, "app.a", "gone-1")];
        let ack = deliver_batch(&state, &services, batch).await;
        assert_eq!(ack.acked, [1, 2]);
        assert_eq!(ack.rejected_pushkeys.len(), 1);
        assert_eq!(ack.rejected_pushkeys[0].pushkey, "gone-1");
        assert_eq!(mock.tokens(), ["gone-1"]);
    }

    /// Three failures in a row pause the service: the rest of its entries,
    /// in this batch and the next, stay unacknowledged without an attempt.
    /// The other service carries on.
    #[tokio::test]
    async fn failing_service_is_paused_and_the_others_carry_on() {
        let (root, mock) = spawn_mock_apns().await;
        let state = apns_state(&root);
        let services = Services::new(SERVICE_PAUSE);

        let batch = vec![
            entry(1, "app.a", "fail-1"),
            entry(2, "app.a", "fail-2"),
            entry(3, "app.a", "fail-3"),
            entry(4, "app.a", "tok-4"),
            entry(5, "app.b", "tok-5"),
        ];
        let ack = deliver_batch(&state, &services, batch).await;
        assert_eq!(ack.acked, [5]);
        let mut tokens = mock.tokens();
        tokens.sort();
        assert_eq!(tokens, ["fail-1", "fail-2", "fail-3", "tok-5"]);

        let batch = vec![entry(6, "app.a", "tok-6"), entry(7, "app.b", "tok-7")];
        let ack = deliver_batch(&state, &services, batch).await;
        assert_eq!(ack.acked, [7]);
        assert!(!mock.tokens().contains(&"tok-6".to_owned()));
    }

    /// Once the pause is over, the next entry probes the service; when it
    /// answers again, delivery resumes.
    #[tokio::test]
    async fn paused_service_resumes_after_a_successful_probe() {
        let (root, mock) = spawn_mock_apns().await;
        let state = apns_state(&root);
        // No waiting in the test: the pause is over as soon as it begins.
        let services = Services::new(Duration::ZERO);

        mock.down.store(true, std::sync::atomic::Ordering::SeqCst);
        let batch = (1..=3).map(|i| entry(i, "app.a", "tok-1")).collect();
        // Same device throughout, so only the first entry is attempted per
        // batch -- three batches make the three failures.
        let _ = deliver_batch(&state, &services, batch).await;
        for id in 4..=5 {
            let ack = deliver_batch(&state, &services, vec![entry(id, "app.a", "tok-1")]).await;
            assert!(ack.acked.is_empty());
        }
        assert_eq!(mock.tokens().len(), 3);

        mock.down.store(false, std::sync::atomic::Ordering::SeqCst);
        let batch = vec![entry(6, "app.a", "tok-1"), entry(7, "app.a", "tok-2")];
        let ack = deliver_batch(&state, &services, batch).await;
        assert_eq!(ack.acked, [6, 7]);
    }

    #[test]
    fn service_pause_trips_probes_and_resets() {
        let services = Services::new(Duration::from_secs(60));
        let t0 = Instant::now();
        let secs = Duration::from_secs;

        // Two failures are not enough, and a success starts the count over.
        services.failure_at(t0, "app.a");
        services.failure_at(t0, "app.a");
        assert!(!services.is_paused_at(t0, "app.a"));
        services.success("app.a");
        services.failure_at(t0, "app.a");
        services.failure_at(t0, "app.a");
        assert!(!services.is_paused_at(t0, "app.a"));

        // The third in a row pauses this service, and only this one.
        services.failure_at(t0, "app.a");
        assert!(services.is_paused_at(t0 + secs(59), "app.a"));
        assert!(!services.is_paused_at(t0, "app.b"));

        // After the pause a single failed probe pauses it again ...
        assert!(!services.is_paused_at(t0 + secs(60), "app.a"));
        services.failure_at(t0 + secs(60), "app.a");
        assert!(services.is_paused_at(t0 + secs(119), "app.a"));

        // ... and a successful one clears everything.
        services.success("app.a");
        assert!(!services.is_paused_at(t0 + secs(61), "app.a"));
        services.failure_at(t0 + secs(61), "app.a");
        assert!(!services.is_paused_at(t0 + secs(61), "app.a"));
    }

    /// Log capture for the span test below.
    #[derive(Clone, Default)]
    struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn label_strips_the_scheme() {
        assert_eq!(
            upstream("https://push-edge.example.test").label(),
            "push-edge.example.test"
        );
        assert_eq!(
            url_label("http://10.0.0.5:8443/relay"),
            "10.0.0.5:8443/relay"
        );
    }

    #[test]
    fn label_prefers_the_name_unless_discarded() {
        let token_path = std::env::temp_dir().join(format!(
            "pincerbell-test-label-token-{}",
            std::process::id()
        ));
        std::fs::write(&token_path, "t\n").unwrap();
        let config: Config = ::toml::from_str(&format!(
            r#"
            [[poll]]
            name = "kunde-a"
            url = "https://edge1.example.test/"
            auth_token_file = {:?}
            "#,
            token_path.display().to_string(),
        ))
        .unwrap();
        let defaults = config.poll_defaults();
        let cfg = &config.poll[0];

        let named = Upstream::load(cfg, &defaults, cfg.name()).unwrap();
        assert_eq!(named.label(), "kunde-a");
        // What main does for a duplicate name: load without it.
        let unnamed = Upstream::load(cfg, &defaults, None).unwrap();
        assert_eq!(unnamed.label(), "edge1.example.test");
        std::fs::remove_file(token_path).ok();
    }

    /// Everything logged inside an upstream's span carries its label.
    ///
    /// Deliberately uses an event of its own instead of waiting for the
    /// gateway's `delivered` line: tracing caches per callsite whether
    /// anyone listens, process-wide, and tests running in parallel
    /// without a subscriber can cache "nobody" for a shared callsite just
    /// before this test's subscriber exists. The span's and the probe's
    /// callsites are only ever reached from this test, so no such race.
    #[test]
    fn events_inside_the_upstream_span_name_it() {
        let mut up = upstream("https://push-edge.example.test");
        up.label = "kunde-a".to_owned();

        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let _entered = upstream_span(&up).entered();
            tracing::info!("probe");
        });

        let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        let line = log
            .lines()
            .find(|l| l.contains("probe"))
            .unwrap_or_else(|| panic!("no probe line in: {log}"));
        assert!(
            line.contains("poll{upstream=\"kunde-a\"}"),
            "span context missing in: {line}"
        );
    }

    #[tokio::test]
    async fn rejection_feeds_back_to_the_next_notify() {
        let url = spawn_queue_side().await;
        let (status, json) = notify(&url, "org.example.unknown", "pk-dead").await;
        assert_eq!(status, 200);
        assert_eq!(
            json["rejected"],
            serde_json::json!([]),
            "queued, not judged"
        );

        // Poll side knows no such app and is configured to reject.
        let state = poll_side_state("reject_unknown_apps = true");
        let n = poll_once(&state, &upstream(&url)).await.unwrap();
        assert_eq!(n, 1);

        // The NEXT notify for that pushkey now answers rejected.
        let (status, json) = notify(&url, "org.example.unknown", "pk-dead").await;
        assert_eq!(status, 200);
        assert_eq!(json["rejected"], serde_json::json!(["pk-dead"]));
    }

    #[tokio::test]
    async fn wrong_token_is_refused() {
        let url = spawn_queue_side().await;
        let state = poll_side_state("");
        let mut up = upstream(&url);
        up.token = "wrong".to_owned();
        let err = poll_once(&state, &up).await.unwrap_err();
        assert!(err.contains("401"), "got: {err}");
    }
}
