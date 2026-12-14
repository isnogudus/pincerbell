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

use std::sync::Arc;
use std::time::Duration;

use tracing::Instrument;

use crate::api::Notification;
use crate::config::PollUpstream;
use crate::gateway::{AppState, Disposition, deliver_one};
use crate::queue::{AckRequest, PollRequest, PollResponse, RejectedPushkey};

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

    // Entries are delivered strictly in queue order, one after another: a
    // device's notifications must reach its push service in the order the
    // homeserver sent them, or a stale unread count could overtake the
    // current one and stick on the badge.
    let mut ack = AckRequest::default();
    for entry in resp.entries {
        let n: Notification = match serde_json::from_value(entry.notification) {
            Ok(n) => n,
            Err(e) => {
                // A malformed entry must not redeliver forever: ack it away.
                tracing::warn!(id = entry.id, error = %e, "unreadable queue entry, discarding");
                ack.acked.push(entry.id);
                continue;
            }
        };
        let mut transient = false;
        for device in &n.devices {
            match deliver_one(state, &n, device).await {
                Disposition::Fine => {}
                Disposition::Reject(pushkey) => ack.rejected_pushkeys.push(RejectedPushkey {
                    app_id: device.app_id.clone(),
                    pushkey,
                }),
                Disposition::Transient => transient = true,
            }
        }
        // Transient failure: leave unacked, the upstream lease redelivers.
        // (Our duplicate suppression shields any device of the entry that
        // did succeed.)
        if !transient {
            ack.acked.push(entry.id);
        }
    }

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
