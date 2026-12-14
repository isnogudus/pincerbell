# AGENTS.md

Guidance for AI agents working in this repository.

## What this is

`pincerbell` is an independent Matrix Push Gateway in Rust (single binary, ~4.9k LOC, no library crate). It implements `POST /_matrix/push/v1/notify` per the Matrix Push Gateway API spec and delivers to four backends: FCM (HTTP v1), APNs (HTTP/2 provider API), Web Push (RFC 8030/8291/8292 with VAPID), and a log sink. It can also split into a **queue/poll relay**: a queue-side instance buffers notifications in memory; a poll-side instance fetches them over HTTPS long-poll (outbound-only, no inbound port). Both roles are the same binary, configured differently.

## Commands

```sh
cargo run                                  # runs against ./pincerbell.toml
cargo test                                 # all tests
cargo fmt --check                          # CI gate
cargo clippy --all-targets -- -D warnings  # CI gate; warnings are errors
```

CI (`.github/workflows/ci.yml`) runs exactly those three checks in order: fmt, clippy with `-D warnings`, test. There is no separate lint config file; clippy defaults plus `-D warnings` is the standard.

Runtime config: `-c <path>` / `--config <path>`, or `PINCERBELL_CONF` env var, or default `pincerbell.toml`. Exit code 2 means bad CLI arguments; any config error exits FAILURE at startup, including degenerate values caught by `Config::validate` (zero queue `max_entries`/`entry_ttl_secs`/`lease_secs`).

## Architecture / control flow

Flat `src/` with a module per concern, all wired from `main.rs` (there are no subdirectories):

- `main.rs` — arg parsing, config load, spawns one `poller::run` task per `[[poll]]` upstream, serves the axum router.
- `gateway.rs` — axum router + the notify handler. Routes: `POST /_matrix/push/v1/notify`, `POST /_pincerbell/v1/poll`, `POST /_pincerbell/v1/ack`, `GET /health`. `AppState` (providers map, dedup cache, optional queue) is built once and shared via `Arc`.
- `api.rs` — serde wire types for the spec's notify request/response.
- `config.rs` — TOML config structs (`deny_unknown_fields` everywhere) and per-app `AppConfig` enum tagged by `kind = "fcm" | "apns" | "webpush" | "log"`.
- `provider.rs` — the `Provider` enum dispatching `deliver()` to each backend, plus the shared `http_client()` builder (proxy/TLS options).
- `fcm.rs`, `apns.rs`, `webpush.rs` — one backend each, including payload construction and JWT/VAPID auth.
- `dedup.rs` — TTL-bounded, size-capped in-memory cache keyed `(event_id, app_id, pushkey)`.
- `queue.rs` / `poller.rs` — queue-side ring buffer with leases and acks; poll-side long-poll loop with exponential backoff (1s..60s).

Delivery flow per device: provider lookup → (queue fallback if unknown app in queue mode) → duplicate suppression → `Provider::deliver` → map `Outcome` to a `Disposition` (Fine / Reject / Transient). Devices within one request are delivered concurrently via `join_all`.

## Domain rules that are easy to get wrong

- **Event content must never leave the process.** `Notification.content` is `#[serde(skip_serializing)]` — it is stripped from every push and never crosses the queue/poll relay. Tests assert this; do not add paths that serialize it.
- **Only permanently-invalid pushkeys go in the `rejected` response list** (FCM `UNREGISTERED`, APNs `Unregistered`, Web Push 404/410). Transient failures return HTTP 502 so the homeserver retries; dedup shields already-delivered devices. `Outcome::Skipped` is for permanent failures that are *not* the pushkey's fault — logged, dropped, never rejected.
- **Suppressed duplicates are successes, not rejections** — the pushkey is valid.
- **Count-only notifications (no `event_id`) bypass dedup entirely** (idempotent per spec) and coalesce per device in the queue.
- **Queue semantics are at-least-once.** Polled entries are leased (default 60s); unacked entries redeliver, and poll-side dedup absorbs the repeats. Transient failures on the poll side are *not* acknowledged — lease expiry is the retry.
- **The poll side delivers a batch concurrently across apps, but strictly in queue order within one app** (`deliver_batch` / `deliver_lane` in `poller.rs`). Do not parallelize within an app without keeping the order per pushkey: a device's notifications must reach its push service in order, or a stale unread count can overtake the current one and stick on the badge. For the same reason a device's later entries are held back after a transient failure.
- **A push service with three transient failures in a row is paused for 60s** (`Services` in `poller.rs`, per upstream), then probed with one entry. Paused entries are left unacknowledged without an attempt; the pause equals the default lease on purpose.
- **Rejected-pushkey feedback is delayed by one round-trip**: poll side reports dead keys via ack; queue side answers `rejected` on the homeserver's *next* notify for them.
- **Web Push requires an `allowed_endpoints` host allowlist** (SSRF guard, entries match case-insensitively, wildcard `*.host` must respect the label boundary; http allowed only for loopback in tests). The Web Push client never follows redirects — a 3xx could leave the allowlist — so do not swap it for the shared `http_client()`. FCM/APNs also have `api_root` overrides "for tests and proxies".
- **Config files use `deny_unknown_fields`** — new config options must be added to the structs and to the `.toml.example` files.
- The implicit default `pincerbell.toml` is intentionally optional: a missing file warns and runs with defaults (listen `127.0.0.1:8300`, no apps). A path given explicitly (`-c`/`--config` or `PINCERBELL_CONF`) must exist, or startup fails. Port 8300 avoids macOS AirPlay's 5000.
- In queue mode, `reject_unknown_apps` has **no effect** — every app_id without an explicit `[apps]` entry is queued; only the poll side knows the real app list.

## Conventions

- Every module starts with a `//!` doc comment explaining its role and the *why* of its design decisions (e.g. why the buffer is not persistent). Match this voice; the comments explain rationale, not mechanics.
- Errors are `Result<_, String>` with context in the message (`"poll {url}: {e}"`); startup fails fast on broken credential files, proxy URLs, CA bundles.
- Logging via `tracing` with structured fields (`app_id`, `pushkey`, `event_id`, ...); message content is never logged, metadata only. Log level controlled by `RUST_LOG` (default `info`).
- Tests live in `#[cfg(test)] mod tests` inside each source file (some backends use `pub(crate) mod tests`). No integration test directory.
- HTTP handler tests build the router from inline TOML and drive it with `tower::util::ServiceExt::oneshot` (see `gateway.rs` tests) — no external mock servers.
- RFC test vectors (e.g. RFC 8291 Appendix A) are reproduced verbatim in `webpush.rs` as regression anchors; the APNs tests use a checked-in throwaway EC key (`TEST_EC_KEY` in `apns.rs`) that authenticates nothing.
- Deployment artifacts (`pincerbell.toml`, `compose.yaml`, `*.p8`, `*service-account*.json`, everything in `keys/` except README) are gitignored — only `.example` templates are tracked. Never commit real credentials or site-specific config.
- Changelog follows Keep a Changelog + SemVer; notable changes go under `## [Unreleased]`.
- Example configs are the user-facing docs for config changes: `pincerbell.toml.example` (direct), `pincerbell-queue.toml.example`, `pincerbell-poll.toml.example`. Update them when config changes.
- Rust edition 2024, MSRV 1.88 (let-chains like `if let Some(x) = ... && ...` are used freely).

## Gotchas

- Docker: the container config **must** set `listen = "0.0.0.0:8300"`; the default binds localhost. Key files are mounted read-only at `/etc/pincerbell/keys` and referenced as such in config.
- The poll-side client deliberately has **no overall request timeout** (long-poll holds up to 60s); per-request timeouts are applied at the call site. The server caps `timeout_secs` at 60 and `max` at 1000.
- Long-poll hold means reverse proxies in front of the queue side need a read timeout longer than 60s (documented in `docs/queue-poll-relay.md`).
- Empty-string `proxy`/`tls_ca_file` values are meaningful opt-outs (force direct connection / drop inherited CA bundle per `[[poll]]` upstream), not misconfiguration.
- CI is `-D warnings` clippy: dead code, unused imports, etc. fail the build. `api.rs` has a module-level `#![allow(dead_code)]` because the structs mirror the full spec schema — don't remove fields that "aren't used yet".