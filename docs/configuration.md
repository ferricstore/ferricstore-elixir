# Transports and configuration

How to reach a server: which transport, how to sign in, TLS, how long to wait, and how many connections. For most
applications the address and a user are all there is to set.

```elixir
{:ok, client} =
  FerricStore.start_link(
    url: "ferric://127.0.0.1:6388",
    client_name: "web-1",
    connect_timeout: 2_000
  )

"PONG" = FerricStore.ping(client)
```

All options go to `FerricStore.start_link/1`, to `FerricStore.SDK.start_link/1`, or next to the module in a
supervision tree: `{FerricStore, url: "…"}`.

## Choose a transport

| URL | Transport | Port unless given |
| --- | --- | --- |
| `ferric://host` | native, over TCP | 6388 |
| `ferrics://host` or `ferric+tls://host` | native, over TLS | 6389 |
| `https://host` | HTTP over TLS | 443 |
| `http://host` | HTTP. The SDK does not send a password over it, and servers want one. | 80 |

**Take the native transport** when you can. It is faster, answers waiting claims at once, and can do everything.

Take HTTP where only HTTPS gets through, or where a process lives for one request, as in a serverless function. It
cannot do what needs a connection of its own: Pub/Sub, [push subscriptions](push.md), events, and the commands `AUTH`, `CLIENT`,
`MULTI` and `WATCH`. Those return an error without asking the server. The server must have its HTTP port switched on, with `FERRICSTORE_HTTP_ENABLED`.

## Sign in

A `ferricstore2` server asks for a password as soon as it has a user with one.

```elixir
FerricStore.start_link(
  url: "ferrics://store.internal",
  username: "mailer",
  password: System.fetch_env!("STORE_PASSWORD")
)
```

The native transport also takes both in the URL, `ferrics://mailer:secret@store.internal`. Special characters are
written as in any URL, for example `%40` for `@`. With a wrong password `start_link` returns `{:error, {:auth, details}}`.

Give each application a user that may do only what it needs. `FerricStore.SDK.Management.set_user/4` makes one:

```elixir
# Everything but administration, and only what starts with "mail:".
password = System.fetch_env!("MAILER_PASSWORD")
rules = ["on", ">" <> password, "+@all", "-@admin", "-@dangerous", "~mail:*"]

FerricStore.SDK.Management.set_user(client, "mailer", rules)
```

The pattern `~mail:*` is about keys, and about the partitions of Flows, or their ids when they have no partition. A claim that names no
partition looks everywhere, so a user with such a pattern has to name one.

> #### The first user locks the door {: .warning}
>
> From the moment that a server has a user with a password, every new connection must sign in, those of your other
> applications too. Give all of them their users before you make the first one.

Send passwords over TLS only. On the native transport the password goes over the line as it is.

## Temporary logins

Rather than handing out static credentials to ephemeral or autoscaled workers, an issuer with
`+acl|issue` can mint short-lived, least-privilege credentials scoped to specific Flow types
and tenant key patterns (`ferricstore2` `v0.2.17` or newer at cluster format level 4):

```elixir
login =
  FerricStore.issue_temporary_login(client,
    ttl_seconds: 300,
    max_seconds: 3_600,
    name: "mailer",
    types: ["mail", "sms"],
    rules: ["~acme:*", "+@worker"]
  )

true = FerricStore.TemporaryLogin.can_self_renew?(login)

# Passwords are always redacted by inspect/1 and to_string/1.
true = String.contains?(inspect(login), "[REDACTED]")

renewal = FerricStore.renew_temporary_login(client, login.username, 600)
true = renewal.expires_at_ms >= login.expires_at_ms

logins = FerricStore.list_temporary_logins(client)
true = Enum.any?(logins, &(&1.username == login.username))

1 = FerricStore.revoke_temporary_logins(client, login.username)
```

For explicit `{:ok, value}` / `{:error, reason}` tuples use `FerricStore.ACL.TemporaryLogins`
(or `FerricStore.SDK.issue_temporary_login/2`, `renew_temporary_login/4`,
`revoke_temporary_logins/3`, and `list_temporary_logins/2`).

### Automatic zero-config worker self-renewal

When a `FerricStore.Queue.Worker` (pull or push) or `FerricStore.Workflow.Worker` connects
using a temporary login issued with `:max_seconds`, it automatically starts a linked
`FerricStore.Flow.LoginKeeper` with zero configuration required:

  * Clients with no username or username `"default"` send zero extra commands.
  * On startup, the keeper probes `ACL RENEW <username> TTL 604800`. Permanent users and
    non-renewable logins (`max_expires_at_ms == nil`) are silently ignored with zero retries.
  * Renewable logins are renewed automatically at `40%..60%` of their remaining server-clock
    lifetime (clamped to remaining headroom before `max_expires_at_ms`).
  * **Clock-skew safety:** Expiration at `max_expires_at_ms` is always a pure server-clock
    comparison (`expires_at_ms >= max_expires_at_ms`). Remaining lifetime is tracked on the
    monotonic clock using a 4-tier calibration hierarchy: (1) server clock hints in
    `ACL RENEW` or `STARTUP` when present, (2) HTTP `Date` response headers (minus a 1s
    conservative margin) and exact Flow claim lease timestamps (`lease_expires_at_ms` /
    `lease_deadline_ms - lease_ms`), (3) the anchored monotonic offset once calibrated, and
    (4) a bounded wall-clock fallback that switches to a safe short cadence whenever client
    clock skew is detected.
  * Transient errors (`BUSY`, `REROUTE`, `ERR flow store unavailable`, timeouts, and
    disconnects) retry with exponential backoff (`1s -> 2s -> 4s -> 8s -> 16s`, capped at
    `30s`).
  * When `max_expires_at_ms` is reached or the login is revoked (`WRONGPASS`, `NOAUTH`,
    `ERR no temporary login`, `NOPERM`), the worker stops claiming immediately, drains held
    Flows cleanly, invokes the optional `:on_login_expiring` callback once with a
    `FerricStore.LoginExpiringEvent` (rescuing any exception so draining completes), and
    exits normally.

## TLS

`ferrics://` and `https://` check the certificate of the server against the authorities of your operating system, and its name
against the host in the URL. For a certificate of your own authority, say where that is:

```elixir
FerricStore.start_link(
  url: "ferrics://store.internal:6389",
  cacertfile: "/etc/ssl/store-ca.pem"
)
```

| Option (native) | |
| --- | --- |
| `:cacertfile`, `:cacerts` | The authority that signed the certificate, as a file or as decoded certificates. |
| `:server_name` | The name in the certificate, when it is not the host of the URL. |
| `:tls` | `true` for TLS together with `:seeds`. |
| `:verify` | `false` accepts every certificate. Only for a test on your own machine: anybody in between can then read along. |

HTTP connections are shared by all clients of the application, so their authority is set in its configuration:

```elixir
import Config

config :ferricstore_sdk,
  http_pool_transport_options: [verify: :verify_peer, cacertfile: "/etc/ssl/store-ca.pem"]
```

## How long to wait

Every function takes `:timeout`, in milliseconds. It is 5,000 unless you say otherwise.

```elixir
# Better no answer than one after half a second.
case FerricStore.Flow.get(client, "order-1001", timeout: 500) do
  {:error, %FerricStore.Error{raw: :timeout}} -> :unknown
  nil -> :no_such_order
  flow -> flow["state"]
end
```

A claim with `:block_ms` (or another blocking command such as `BLPOP` or `XREAD` with `BLOCK`) waits
that much longer by itself, on its own lane so it holds up no other call on a native connection. If a
raw command with an indefinite wait (such as `BLPOP key 0`, `XREAD BLOCK 0 …`, or `FLOW.CLAIM_DUE`
with `BLOCK 0`) times out or is cancelled, the native client gracefully retires that connection: new
requests use a fresh connection, sibling in-flight requests finish cleanly, and the socket closes once
they complete so the server cancels the abandoned wait instead of stealing future items. After a
`:timeout` you do not know whether a write happened; [Retries](retries.md#errors-that-a-call-returns)
says what is safe to repeat. The server learns of the limit too, and does not start on a request whose
caller has given up.

| Option of the client | Unless given | |
| --- | --- | --- |
| `:connect_timeout` | `5_000` | to open a connection |
| `:send_timeout` | `5_000` | to hand a request to the network. A server that stops reading loses the connection. |
| `:topology_refresh_timeout` | `5_000` | to learn the nodes of the cluster, at the start too |
| `:heartbeat_interval` | `30_000` | a sign of life on an idle connection, or `:infinity` for none |
| `:heartbeat_timeout` | `5_000` | how long that may stay unanswered |
| `:drain_timeout` | `5_000` | what open requests get when a server that stops asks the client to go |

## Connections and limits

**One client serves the whole application.** Requests of all processes share its connections, and thousands a second fit through.
Over native TCP (`ferric://`, `ferrics://`) and HTTP/2 (`http2: true`), workers may share it too: a claim that waits at the server, with `:block_ms`, holds up no other request. Over HTTP/1.1 (`http2: false`, the default for `http://` and `https://`), a client runs one request at a time per connection (`max_connections: 1`), so blocking workers need `max_connections` above 1, `http2: true`, or a dedicated client.

| Option | Unless given | Above it |
| --- | --- | --- |
| `:connections_per_endpoint` | `2` | The second one opens when the first is busy. Requests share them. |
| `:max_in_flight` | `256` | requests without an answer on one connection; then `:connection_backpressure` |
| `:max_connections` | `64` | connections to all nodes together |
| `:max_request_bytes` | 16 MiB | the request is refused before it is sent |
| `:max_response_bytes` | 64 MiB | the answer is an error |
| `:max_batch_items` | `100_000` | items of one call |
| `:warm_connections` | off | `true` opens the connections at the start and not with the first request |

These protect your application. When you meet `:connection_backpressure`, look for a loop that starts a process for each item
before you raise the number.

There are more, for clusters in networks that you do not trust: `:max_frame_bytes`, `:max_response_buffer_bytes`,
`:max_in_flight_per_lane`, `:max_pending_requests`, `:max_connecting`, `:max_server_chunk_streams`, `:max_server_chunk_bytes`,
`:server_chunk_timeout`, `:max_event_subscribers`, `:max_event_queue` and `:max_refresh_candidates`. A server that behaves never
reaches them.

## Clusters

Give one address, or several in case that one is down. The client learns the others from the first that answers, sends each
request to the node that has the data, and follows when that changes:

```elixir
FerricStore.start_link(
  seeds: [{"store-1.internal", 6389}, {"store-2.internal", 6389}],
  tls: true,
  trusted_hosts: ["store-3.internal"]
)
```

`:endpoint_policy` says which of the learned addresses it may connect to:

| Value | Connects to |
| --- | --- |
| `:seed_hosts` | the hosts that you named in `:url`, `:seeds` and `:trusted_hosts`. This is what happens unless you choose. |
| `:any` | every address that the cluster names. For a network that you trust, where nodes come and go. |
| `{:allow_hosts, hosts}` | these hosts |
| `:none` | exactly the addresses that you gave, port included |

So a client with one seed and nothing else does not use the other nodes of the cluster. If requests fail with an error about an endpoint
that is not allowed, that is why. `:endpoint_validator` takes a function of your own for the same decision.

A server in a container or behind a NAT must tell clients an address that they can reach; see
[Troubleshooting](troubleshooting.md#the-client-connects-and-then-every-request-fails).

## HTTP

`ferricstore2` serves HTTP/1.1 (`http2: false`, the default) and requires authentication on every HTTP request once ACL users are configured:

```elixir
FerricStore.start_link(
  url: "https://store.example.com",
  username: "mailer",
  password: System.fetch_env!("STORE_PASSWORD"),
  http2: false
)
```

| Option | Unless given | |
| --- | --- | --- |
| `:username`, `:password` | none | need `https://`. They cannot stand in the URL. |
| `:bearer_token` | none | instead of a user, for a proxy in front that checks it |
| `:headers` | none | more headers for each request |
| `:timeout` | `30_000` | for the whole request, or `:infinity`. Each function's own `:timeout` comes first, and that is 5,000. |
| `:http2` | `false` | leave `false` for `ferricstore2` (HTTP/1.1); set `true` only behind an HTTP/2-capable proxy |
| `:max_connections` | `1` | connections with HTTP/1.1. Raise it to the number of calls that you make at the same time. |
| `:max_concurrent_requests` | as `:max_connections`, or 100 with HTTP/2 | |
| `:max_batch_items` | `1_000` | commands in one request |
| `:max_request_bytes` | 1 MiB | less than the native 16 MiB. For large payloads raise it, and `FERRICSTORE_HTTP_MAX_BODY_BYTES` of the server too. |
| `:max_response_bytes` | 16 MiB | |

A [pipeline](key-value.md#several-keys-at-once) becomes one HTTP request. Redirects are followed, with the sign-in, so use only addresses that you trust.

## Codecs

How your values become bytes is not a matter of the client. A queue or a workflow has its codec; see [Codecs](data.md#codecs).
