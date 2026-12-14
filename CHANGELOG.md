# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/), and the project follows
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed
- The poll side delivers the push services of a batch concurrently, each
  service (app) strictly in queue order, instead of the whole batch one
  entry after another. A slow push service no longer delays the
  notifications of the others, and the order within a service keeps a
  device's unread count from being overtaken by an older one.
- A push service that fails transiently three times in a row is paused for
  60 seconds and then probed with a single entry, instead of being retried
  entry by entry -- with a hanging service that meant one request timeout
  per entry while every other service waited for the batch to finish. Its
  entries stay unacknowledged and redeliver through the queue side's lease.

### Fixed
- After a transient failure for a device, the poll side holds back that
  device's later entries of the same batch. Delivered right away, they were
  overtaken by the failed entry's redelivery, which could leave an outdated
  unread count on the device.

## [0.3.0] - 2026-12-14

### Added
- Forward-proxy support for all outbound HTTP(S): a top-level `proxy` key
  routes delivery to the push services (FCM, APNs, Web Push), and each
  `[[poll]]` upstream takes its own `proxy` override -- for networks where
  the queue side sits behind a different proxy than the internet. An empty
  per-upstream `proxy` forces a direct connection; a malformed proxy URL
  fails at startup like the credential files.
- Outbound TLS options with the same scope and override scheme:
  `tls_ca_file` adds extra trusted root certificates (PEM bundle; internal
  CAs, TLS-intercepting proxies), `tls_accept_invalid_certs` disables
  certificate verification entirely -- a last resort for closed test
  setups, loudly warned about at startup.
- Poll-side startup preflight: each `[[poll]]` upstream's `/health` is
  probed once over the same client the poll loop uses (proxy, TLS options)
  and the result logged -- an immediate verdict on whether the queue sides
  are reachable, before the first long-poll.
- Poll-side connection keepalive: TCP keepalive probes (30 s), HTTP/2
  PINGs (20 s, also while idle) and a 20 s pool idle timeout on the client
  that long-polls the queue sides. Stateful firewalls and NAT tables no
  longer expire the silent long-poll connection, a silently dropped one is
  noticed within seconds instead of after the request timeout, and the
  ack after a long delivery batch no longer reuses a connection that sat
  idle meanwhile.
- Top-level `poll_timeout_secs` and `poll_max_batch`: the long-poll hold
  and batch size all `[[poll]]` upstreams use unless they set their own
  `timeout_secs` / `max_batch` (which now inherit when unset, instead of
  carrying their own defaults) -- one place for settings that concern
  every upstream.
- Poll-side log lines name their upstream: each upstream's loop runs in a
  `poll{upstream="<url without scheme>"}` tracing span, so the preflight,
  poll failures and every delivery outcome (`delivered`, `pushkey invalid`,
  transient failures) show which queue side the notification came from.
  The poller's own messages drop their former `url=` field in exchange.
- Optional `name` per `[[poll]]` table replaces the URL as that log label.
  A name used by more than one table is ignored with a startup warning
  naming it and the affected URLs -- it never prevents the start.
- Startup validation of the queue settings: a zero `max_entries`,
  `entry_ttl_secs` or `lease_secs` would put the queue into a degenerate state
  -- drop everything, expire everything on arrival, or hand everything straight
  back for another attempt -- while still looking like a healthy gateway. Those
  are now refused at startup instead.

### Fixed
- An explicitly requested config file (`-c`/`--config` or `$PINCERBELL_CONF`)
  that does not exist now fails startup instead of silently running with the
  built-in defaults (no apps) -- which looked like a healthy gateway that
  delivered nothing at all. The implicit default `./pincerbell.toml` may still
  be absent.
- Graceful shutdown also reacts to SIGTERM -- Docker's and systemd's stop
  signal -- not just Ctrl-C. Previously a container ignored it until the
  stop grace period ran out and it was killed, and under systemd the process
  ended at once without finishing in-flight requests.
- Web Push no longer follows redirects. Its endpoint URL is client-controlled,
  so a 3xx from a (compromised or misconfigured) push service could have
  re-targeted the request outside the `allowed_endpoints` allowlist -- an SSRF
  the allowlist was meant to prevent. A redirect response is now handled like
  any other non-success status.
- APNs device tokens are percent-encoded into the request URL's path segment,
  so a pushkey carrying URL metacharacters (`?`, `#`, `/`, ...) cannot alter
  the request target.
- Web Push `allowed_endpoints` entries match case-insensitively; an entry
  written with capitals never matched before, because URL hosts are
  lowercased.
- A trailing slash in an `api_root` override no longer yields a doubled slash
  in the request URL (FCM, APNs).
- The poll side's per-request timeout no longer wraps around for a
  pathological `poll_timeout_secs` near `u64::MAX`, which would have made
  every long-poll fail against the queue side's 60 s cap.

## [0.2.0] - 2026-08-25

The queue/poll relay release: split deployments across networks that
cannot reach each other directly.

### Added
- Queue/poll relay for split deployments where the homeserver-facing system
  cannot reach the push services: a queue-side instance (`[queue]`) buffers
  notifications in a bounded in-memory ring buffer and serves them over
  HTTPS long-poll (`/_pincerbell/v1/poll` + `/_pincerbell/v1/ack`, shared
  bearer token); a poll-side instance (`[[poll]]`, several upstreams
  supported) fetches outbound and delivers via its configured apps.
  - The app list lives on the poll side only: with `[queue]` configured,
    every app_id without an explicit `[apps]` entry is queued (explicit
    entries still deliver directly) and `reject_unknown_apps` has no
    effect on the queue side.
  - At-least-once via lease/ack — un-acknowledged entries redeliver after
    the lease expires, the existing duplicate suppression absorbs the
    repeats; transient poll-side failures simply leave the entry unacked.
  - Count-only notifications coalesce per device to the newest badge
    state; event content never crosses the relay.
  - Invalid pushkeys reported by the poll side answer `rejected` on the
    homeserver's *next* notify — one delivery attempt later, the earliest
    the push-gateway API allows.
  - The buffer is deliberately in-memory and non-persistent: pushes are
    contentless wake-up signals, clients resync on next open, and a
    restart merely costs a wake-up.
- Per-mode example configurations (`pincerbell.toml.example` for direct
  operation, `pincerbell-queue.toml.example` / `pincerbell-poll.toml.example`
  for the relay roles, all parse-checked by a test) and a worked relay
  deployment walkthrough in `docs/queue-poll-relay.md`.

## [0.1.0] - 2026-07-24

First release. An independent Matrix Push Gateway, implemented from scratch
against the public [Push Gateway API
specification](https://spec.matrix.org/latest/push-gateway-api/) — not a
port of any other gateway.

### Added
- `POST /_matrix/push/v1/notify` with spec-faithful wire types, plus a
  `/health` endpoint. Devices of one notification are delivered
  concurrently.
- Duplicate suppression for homeserver retries: a TTL-bounded, size-capped
  in-memory record of delivered (event_id, app_id, pushkey) triples. Only
  successful deliveries are recorded, so a failed attempt never shadows its
  own retry; count-only notifications are idempotent and always pass.
- Delivery backends, configured per app_id in `pincerbell.toml`:
  - **FCM** (Firebase Cloud Messaging, HTTP v1): OAuth2 via the
    service-account JWT flow, data-only messages.
  - **APNs** (HTTP/2 provider API): token-based auth from a .p8 signing
    key; `alert` pushes with a rewritable fallback alert
    (`mutable-content`) and PushKit `voip` pushes at full priority.
  - **Web Push** (RFC 8030/8291/8292): VAPID authorization and aes128gcm
    payload encryption, verified against RFC 8291's own test vector; a
    mandatory `allowed_endpoints` allowlist guards against SSRF.
  - **Log sink** for development and testing.
- Push payloads carry notification metadata only — event content is never
  forwarded to any push service, and message content is never logged.
- Conservative rejection policy throughout: only a definitive
  "token/subscription gone" answer (FCM `UNREGISTERED`, APNs
  `Unregistered`, Web Push 404/410) rejects a pushkey; transient failures
  answer 502 so the homeserver retries.
- Docker packaging: static musl binary on bare Alpine, compose example,
  `keys/` service directory for credential files (gitignored and excluded
  from the image).

[0.3.0]: https://github.com/isnogudus/pincerbell/releases/tag/v0.3.0
[0.2.0]: https://github.com/isnogudus/pincerbell/releases/tag/v0.2.0
[0.1.0]: https://github.com/isnogudus/pincerbell/releases/tag/v0.1.0
