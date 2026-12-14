# Queue/poll relay: a worked example

This walks through a complete split deployment. The scenario: the
homeserver runs at a provider whose network cannot reach the push services
(FCM, APNs, ...), so notifications are buffered there and fetched by a
second pincerbell on a network that can deliver them.

```
provider network                          delivering network
┌──────────┐   /notify   ┌────────────┐                ┌────────────┐
│ Synapse  ├────────────►│ pincerbell │   HTTPS        │ pincerbell │──► FCM
│          │◄────────────┤ (queue)    │◄─── long-poll ─┤ (poll)     │──► APNs
└──────────┘  rejected   └────────────┘   poll + ack   └────────────┘──► ...
```

Both roles are the same binary; only the config differs. The poll side
opens the connection — outbound only — so it needs no inbound port, and the
queue side needs no route to any push service.

## 1. Shared token

Both sides authenticate with the same bearer token, read from a file in the
`keys/` service directory:

```sh
openssl rand -base64 32 > keys/queue-token
```

Copy the file to both hosts. Whitespace is trimmed, so a trailing newline
is fine.

## 2. Queue side (next to the homeserver)

Copy [`pincerbell-queue.toml.example`](../pincerbell-queue.toml.example) to
`pincerbell.toml`:

```toml
listen = "0.0.0.0:8300"

[queue]
auth_token_file = "/etc/pincerbell/keys/queue-token"
```

That is the whole file. No `[apps]` tables: with `[queue]` configured,
every app_id without an explicit entry is queued — the app list lives on
the poll side only. (An explicit `[apps]` entry would still deliver
directly, for mixed operation.)

Homeserver and client apps notice nothing: pushers point at the queue
side's `/_matrix/push/v1/notify` exactly as they would at a normal gateway.

### TLS proxy

Put a TLS-terminating reverse proxy in front of the queue side and make
sure its read timeout exceeds the long-poll hold (up to 60 s), e.g. nginx:

```nginx
location /_pincerbell/ {
    proxy_pass http://127.0.0.1:8300;
    proxy_read_timeout 90s;   # > the 60 s long-poll cap
}
location /_matrix/push/ {
    proxy_pass http://127.0.0.1:8300;
}
```

Only the homeserver needs `/_matrix/push/`; only the poll side needs
`/_pincerbell/` — restrict each further if your setup allows.

The poll side keeps its connections alive on its own: TCP keepalive
probes after 30 s of silence, HTTP/2 PINGs every 20 s when the proxy
negotiates h2 (`http2 on;` in nginx ≥ 1.25, `listen 443 ssl http2;`
before), and it drops pooled connections idle for more than 20 s. A
stateful firewall or NAT between the two sides therefore sees traffic at
least every 30 s even while a long-poll waits; if its idle timeout is
shorter still, lower the hold below it — `poll_timeout_secs` at the top
level for all upstreams, or `timeout_secs` in one `[[poll]]` table.

## 3. Poll side (on the delivering network)

Copy [`pincerbell-poll.toml.example`](../pincerbell-poll.toml.example) to
`pincerbell.toml`:

```toml
[[poll]]
url = "https://push-edge.example.org"
auth_token_file = "/etc/pincerbell/keys/queue-token"

[apps."org.example.androidapp"]
kind = "fcm"
service_account_file = "/etc/pincerbell/keys/service-account.json"

[apps."org.example.iosapp"]
kind = "apns"
key_file = "/etc/pincerbell/keys/AuthKey_ABC123DEFG.p8"
key_id   = "ABC123DEFG"
team_id  = "TEAM123456"
topic    = "org.example.iosapp"
```

The `[apps]` tables are exactly the ones a direct deployment would have
(all kinds and options in
[`pincerbell.toml.example`](../pincerbell.toml.example)). More `[[poll]]`
tables poll more queue sides; each upstream gets its own loop with
reconnect backoff. Settings that concern every upstream go to the top
level once — `poll_timeout_secs` (long-poll hold, default 30) and
`poll_max_batch` (entries per poll, default 100) — and a `[[poll]]` table
overrides them with its own `timeout_secs` / `max_batch` where needed.

Networks that only reach out through forward proxies are covered too — a
top-level `proxy` routes delivery to the push services, and each `[[poll]]`
entry takes its own `proxy` when the queue side sits behind a different
one (an empty string there forces a direct connection):

```toml
proxy = "http://internet-proxy.internal:3128"

[[poll]]
url = "https://push-edge.example.org"
auth_token_file = "/etc/pincerbell/keys/queue-token"
proxy = "http://queue-proxy.internal:3128"
```

Through a forward proxy the poll side opens a `CONNECT` tunnel and runs
TLS end-to-end inside it, so the keepalive layers split: TCP keepalive
probes only reach the proxy, while HTTP/2 PINGs travel through the tunnel
to the queue side and count as traffic on every hop. For Squid this means:

- The tunnel is subject to Squid's `read_timeout` (default 15 min of
  silence — fine for a 60 s long-poll unless lowered) and to
  `client_lifetime` (default 1 day of total connection age). The poll loop
  reuses one tunnel indefinitely, so Squid closes it once a day; expect one
  `poll failed, backing off` warning per day per upstream, followed by an
  immediate reconnect. That is normal.
- Whether the Squid → queue-side leg carries TCP keepalives is Squid's
  business, not pincerbell's. Enable h2 on the queue side's reverse proxy
  so the PINGs cover that leg too.
- If Squid *bumps* TLS (`ssl_bump`, the case `tls_ca_file` exists for), it
  speaks HTTP/1.1 towards the poll side and no h2 PINGs happen. Then only
  TCP keepalive and the short pool idle timeout remain, and a middlebox
  timeout below 60 s has to be met by lowering `poll_timeout_secs`.
- The queue side's port must be in Squid's `SSL_ports` ACL, or the default
  `http_access deny CONNECT !SSL_ports` rule refuses the tunnel (443 is
  allowed out of the box).

## 4. Verify

Start both sides and send a test notification to the queue side:

```sh
curl -s https://push-edge.example.org/_matrix/push/v1/notify \
  -H 'content-type: application/json' \
  -d '{"notification": {
        "event_id": "$test:example.org",
        "room_id": "!test:example.org",
        "counts": {"unread": 1},
        "devices": [{"app_id": "org.example.androidapp", "pushkey": "test"}]}}'
```

The queue side logs `queued for poll side`, and within moments the poll
side logs the delivery attempt (here: an FCM error, since "test" is no real
registration token). The poll side's startup log shows, per upstream, the
result of a one-shot `/health` preflight (`upstream health check: ok` --
probed over the same proxy/TLS path the poll loop uses) followed by a
`polling upstream queue` line; `/health` answers `ok` on both sides. For
the preflight to see an `ok`, the queue side's reverse proxy must route
`/health` too -- an unexpected-status warning there usually just means it
does not, and only proves reachability.

Every poll-side log line that belongs to an upstream -- its preflight,
poll failures, and each delivery outcome of an entry fetched from it --
carries that upstream as span context -- the `[[poll]]` table's optional
`name`, else the URL without its scheme -- so with several `[[poll]]`
tables the origin of a notification is visible:

```
INFO poll{upstream="push-edge.example.org"}: pincerbell::gateway: delivered app_id=org.example.androidapp pushkey=... event_id=$test:example.org
WARN poll{upstream="push-edge-2.example.org"}: pincerbell::poller: poll failed, backing off error=...
```

`grep 'upstream="push-edge-2'` isolates one queue side. A `name` is
worth setting when the URLs are IP addresses or long look-alikes; the
`polling upstream queue` startup line shows which URL a name stands for.
A name given to more than one table is not an error: the startup log
warns which name and which URLs are affected, the name is ignored, and
those upstreams fall back to their URL label.

## What to expect operationally

- **Delivery is at-least-once.** Unacknowledged entries redeliver after
  `lease_secs`; the poll side's duplicate suppression absorbs the repeats.
- **Push services are delivered side by side, each in order.** The poll
  side splits every batch by app: the apps are worked through concurrently,
  the notifications of one app strictly in queue order, so a device's
  unread count can never be overtaken by an older one. A slow push service
  only slows down its own app.
- **A failing push service is paused.** After three transient failures in a
  row the poll side leaves that app alone for 60 seconds, then tries a
  single notification: success resumes delivery, another failure pauses it
  again. Meanwhile the app's notifications stay in the queue (they redeliver
  after `lease_secs` until `entry_ttl_secs` drops them) and the other apps
  are delivered without delay. The log says `pausing its deliveries` and
  `resuming its deliveries` once each, not once per notification.
- **A poll-side outage is invisible to the homeserver.** The queue buffers
  (by default up to 262 144 metadata-only entries, entries older than
  `entry_ttl_secs` are dropped) and drains within seconds of the poll side
  reconnecting.
- **Invalid pushkeys are reported one attempt late.** The push service's
  verdict reaches the queue side with the acknowledgement, and the
  homeserver sees `rejected` on its *next* notify for that pushkey — the
  earliest the push-gateway API allows.
- **A queue-side restart loses the buffer.** That is deliberate: pushes
  are contentless wake-up signals and clients resync on next open, so the
  loss costs a wake-up, not data.
