# Changelog

## Unreleased

## 0.25.0 - 2027-01-01

- Added `ferricstore2` `v0.2.18` support for **Preferred States (ADR-066)** (requires `ferricstore2`
  `0.2.18+`):
  - Added `:prefer_states` on `FerricStore.Flow.claim_due/3`, `complete_and_claim/4`,
    `open_push_subscription/3` (`FerricStore.Flow.PushSubscription`), `FerricStore.Queue.Worker`,
    `FerricStore.Workflow.Worker` (including 0-arity dynamic providers and multi-state workflow
    claims), and `FerricStore.SDK.Flow.claim_due/3`. Refuses `:prefer_states` on
    `FerricStore.SDK.Flow.reclaim/3`.
  - Validates 1..16 unique non-empty states (refusing `"running"` and `"any"`), checks membership
    against `:state`/`:states` when specified, enforces
    `max(1, length(prefer_partitions)) * max(1, length(prefer_states)) <= 64`, and shares
    `:prefer_window_ms` with `:prefer_partitions`.
  - Encodes bit `0x40` in compact binary claim bodies (`0x0203`, `0x025C`, `0x025D`), gates on
    the `claim_state_preference: true` handshake capability (refusing locally on older servers
    before sending), and translates HTTP refusals cleanly.
- Added `ferricstore2` `v0.2.18` support for **Worker Heartbeat & Opt-in Worker Pool (ADR-067)**
  (requires `ferricstore2` `0.2.18+`):
  - Added leader-routed `FerricStore.Flow.Workers` (`heartbeat/5`, `leave/4`, `list/3`),
    `FerricStore.Flow` helpers (`worker_heartbeat/5`, `worker_leave/4`, `list_workers/3`), and
    `FerricStore.SDK.Flow` commands (`worker_heartbeat/3`, `worker_leave/3`, `workers/3`) gated
    on the `worker_heartbeat: true` handshake capability.
  - Added opt-in `:worker_pool` support (off by default) to `FerricStore.Queue.Worker` (pull and
    push modes) and `FerricStore.Workflow.Worker`, with fast-fail on older servers, unique
    per-process default pool member names (appending cryptographically random hex bytes when
    `:worker` is omitted so separate BEAM VMs never collide), periodic renewal every
    `div(ttl_ms, 3)`, `settling` handling, partition slicing to
    `min(16, div(64, max(1, length(prefer_states))))`, and clean `FLOW.WORKER_LEAVE` after
    finishing or releasing held jobs on stop/drain.
  - Added zero-overfill, zero-leak draining push resubscription on
    `FerricStore.Flow.PushSubscription.resubscribe/3` and push-mode `FerricStore.Queue.Worker`
    pool updates: opens replacement subscriptions with `0` initial credits and routes all new
    `grant_credits/3` calls to them while superseded subscriptions remain open until their
    remaining credits drain to `0` (bounded by `:max_draining_subscriptions`, deferring switches
    when the cap is reached; draining subscriptions may still deliver up to their remaining
    credits under the previous preference). Uses strictly monotonic, never-reused subscription
    IDs, sends best-effort async `UNSUBSCRIBE` cleanup on timed-out or unknown-outcome subscribes,
    and retries refused pool switches on subsequent heartbeats with deduplicated warning logs.
- Added `ferricstore2` `v0.2.18` support for **Finished Flow S3 Archive (ADR-068)** (requires
  `ferricstore2` `0.2.18+`):
  - Added type-level `:archive` support on `FerricStore.Flow.policy_set/3` (`archive: "audit"` or
    `archive: nil` / `:none` to clear) and `:archive` decoding on `FerricStore.Flow.PolicySnapshot`,
    gated on the `flow_archive: true` handshake capability without requiring `"archive"` in the
    server's `FLOW.POLICY.SET` handshake schema field list.
  - Added `FerricStore.Flow.Archive` (`status/2`, `get/3`, `list/3`, `stream/3`, `restore/3`,
    `erase/3`, `classify_restore_error/1`), `FerricStore.Flow` helpers (`archive_status/2`,
    `archive_get/3`, `archive_list/3`, `archive_stream/3`, `archive_restore/3`,
    `archive_erase/3`), and `FerricStore.SDK.Flow` archive commands (`archive_status/3`,
    `archive_get/3`, `archive_list/3`, `archive_restore/3`, `archive_erase/3`), gated on
    `flow_archive: true`.
  - `Archive.get/3` returns `{:ok, nil}` only when no pack holds the Flow and never converts
    errors into `nil`; `Archive.stream/3` lazily pages until `cursor == nil` (including across
    empty pages) and deduplicates `{partition_key, id, version}`; `Archive.restore/3` classifies
    restore errors via `classify_restore_error/1`; `Archive.erase/3` defaults `:timeout` to
    `60_000` ms and never treats errors or timeouts as done.
- Updated `scripts/ensure_ferricstore2.sh` and CI/release workflows to test against `ferricstore2`
  `v0.2.18`.

## 0.24.0 - 2026-12-31

- Added the temporary logins client API (`ACL ISSUE`, `ACL RENEW`, `ACL REVOKE`, `ACL ISSUED`)
  for `ferricstore2` `v0.2.17`:
  - Typed functions on `FerricStore` (`issue_temporary_login/2`, `renew_temporary_login/4`,
    `revoke_temporary_logins/3`, `list_temporary_logins/2`), `FerricStore.SDK`, and
    `FerricStore.ACL.TemporaryLogins` (`issue/2`, `renew/4`, `revoke/3`, `list/2`), with
    client-side input validation and clear, non-retryable errors for older servers and unfinalized
    cluster upgrades.
  - Typed structs `FerricStore.TemporaryLogin` (redacting `:password` in `Inspect` and
    `String.Chars` so credentials do not leak into logs or errors),
    `FerricStore.TemporaryLoginRenewal`, `FerricStore.IssuedTemporaryLogin`, and
    `FerricStore.LoginExpiringEvent`.
- Added automatic zero-config worker self-renewal for temporary logins in
  `FerricStore.Queue.Worker` (both pull and push modes) and `FerricStore.Workflow.Worker`:
  - Automatically renews short-lived worker logins up to their `max_expires_at_ms` ceiling using
    clock-skew-safe monotonic scheduling (calibrated from renewal hints, HTTP `Date` headers, and
    Flow claim lease timestamps) with jitter and exponential retry backoff; unauthenticated and
    `"default"` clients send zero extra commands.
  - Added the optional `:on_login_expiring` worker callback and graceful drain on
    `max_expires_at_ms` or active revocation (`WRONGPASS`, `NOAUTH`, `ERR no temporary login`,
    `NOPERM`): workers stop claiming immediately, release unstarted jobs, finish running handlers,
    invoke `:on_login_expiring` at most once, and exit cleanly. Native reconnects always re-run
    `AUTH` and stop without spinning on revoked credentials.
  - Worker settlements and drain releases now briefly retry local `:client_backpressure` so
    background login or lease renewals on concurrency-1 HTTP/1.1 clients cannot drop a job outcome.
- **Changed:** Targeted the Rust `ferricstore2` workflow server exclusively (`~> 0.2.17`),
  updating `FerricStore.Compatibility` (`minimum_server_version/0` -> `"0.2.17"`,
  `server_version_requirement/0` -> `"~> 0.2.17"`), documentation, package metadata, and CI/release
  integration suites to run directly against the pinned `ferricstore2` `v0.2.17` binary over native
  TCP, embedded node, and authenticated TLS HTTP/1.1 while retaining existing public client APIs for
  compatibility.
- Updated `mint` in `mix.lock` from `1.12.1` to `1.12.2` to pick up the security update.

## 0.23.0 - 2026-12-27

- Added `mix ferricstore.check`, which finds mistakes in workflow code before it runs: a state
  without a handler, a loop without an end, an outcome that is not returned, a handler that returns
  `:ok`. It also points at work that a second run of a handler would do twice: calls without an
  idempotency key, keys that change with each run, and changes such as `inc: [amount: -1]`. It reads
  the code only, and needs no server. See [Check a workflow](docs/check.md).
- Fixed `LeaseKeeper` and `DurableStepClaim.credentials/1` omitting `"partition_key"` when a
  claimed Flow has no partition (`nil` or `""`), and updated `FlowRouting` to treat `nil`
  `"partition_key"` in Flow payloads as absent while still rejecting invalid non-binary values.
  Previously, every lease renewal for unpartitioned Flows silently failed locally in `FlowRouting`.
- Fixed `LeaseKeeper` renewal bursts on low-concurrency clients (such as HTTP/1.1 with default
  `max_concurrent_requests: 1`) by capping renewal concurrency to the client's admission limit,
  retrying transient `:client_backpressure`, and stopping cleanly on release. Clarified in the
  guides and `Flow.claim_due/3` docs that sharing a client with blocking workers works natively
  over native TCP and HTTP/2, whereas HTTP/1.1 requires `max_connections > 1`, `http2: true`, or a
  dedicated client.
- Fixed `ConnectionDiscardedResponse.grace_timeout/2` and `WaitingLanes.wait_ms/1` so cancelling a
  blocking call with `timeout: :infinity` honors `server_wait` instead of falling back to the 5s
  grace period, and timing out or cancelling an indefinite `BLOCK 0` wait gracefully retires and
  drains that native connection (routing new callers to a fresh connection, letting sibling
  in-flight requests finish cleanly, and closing the socket once they complete so the server
  cancels the abandoned endless wait instead of stealing future items).
- Fixed `LeaseKeeper` per-job renewal intervals so a transient renewal failure after a
  `Workflow.step/3` with a shorter lease retries at the shortened interval instead of falling back
  to the worker's longer interval.
- Fixed `Codec.JSON.encode/1` to preserve `Jason.Encode.key/2` atom-key semantics (encoding
  `%{nil => 1}` as `{"nil":1}` rather than `{"":1}`) and sort mixed atom/string keys
  deterministically.
- Fixed `Workflow.Worker` multi-state `:all` claims missing `"run_state"` so they release cleanly
  instead of attempting an invalid `FLOW.transition(to_state: :all)`.
- Fixed `Workflow.Outcome.apply/3` so a `{:retry, opts}` whose secondary codec-encoded fields
  (such as `:payload`) are also unstorable falls back to failing the Flow cleanly rather than
  leaving the job unsettled.
- Scoped duplicate map-key tolerance (`first_wins`) in `Protocol.ValueCodec` to non-`STATUS_OK`
  error frames in `Protocol.ResponseDecoder`, restoring strict duplicate-key rejection on
  `Protocol.decode_value/1` and normal `STATUS_OK` maps.
- Fixed `BlockingBudget` so `FETCH_OR_COMPUTE` with `ttl_ms: 0` is not treated as an infinite wait
  and positional or option-value arguments named `"block"` on `FLOW.CLAIM_DUE` /
  `FLOW.SCHEDULE.FIRE_DUE` are not misread as `BLOCK <ms>`.
- Hardened `WorkerDrain.child_shutdown/1` against non-keyword `:claim_opts` and non-integer
  `:block_ms`, and extended `WorkerClaim.limited?/1` to match `"GOVERNANCE_LIMIT_EXCEEDED"` in
  string and HTTP error responses (including compact `WorkerPull.fused/3` refusals).

## 0.22.0 - 2026-12-26

- Fixed `FerricStore.Workflow.Worker`, which ran the handler of the wrong state after a crash.
  A claim for one state also brings Flows whose lease ran out in another one, and the worker ran
  the handler of the state it had asked for: an order whose worker died in `"charge"` could be
  shipped without a charge. It now runs the handler of the state the Flow is in, and puts the
  Flow back when it has none for it. So a state that `step/3` or `advance/3` moves to needs a
  handler.
- Workers extend the lease of every Flow they hold until its handler is done, in queue and workflow
  workers and in `Queue.run_once/3`. A handler may now take longer than `:lease_ms`, which says only
  how long the work of a crashed worker waits for another one. `lease_renewal: false` turns it off.
- A worker that its supervisor stops now finishes the handlers that run, for up to the new
  `:drain_timeout` (25 seconds), and hands back the jobs that it has not started. It used to be
  killed in the middle of a batch.
- A handler that returns something the codec cannot store ends its Flow as `failed` with a clear
  error. The work used to be done again and again.
- Workers log what goes wrong, once for each reason: claims that fail, jobs that were not completed
  and leases that were lost. They used to say nothing.
- Workers of a type with a running limit ask for fewer Flows when the limit is near, and wait when it
  is reached. They used to be refused for ever.
- A workflow worker of several states with `:block_ms` waits for all of them in one claim. Each state
  used to wait for the others.
- Commands that wait at the server (`:block_ms`, `BLPOP`, `XREAD` with `BLOCK`, `fetch_or_compute/4`)
  no longer hold up other calls of the same client over native TCP and HTTP/2 (over HTTP/1.1,
  which defaults to 1 concurrent request per connection, raise `:max_connections`, enable
  `http2: true`, or use a dedicated client). They get their waiting time on top of the `:timeout`.
- **Changed:** the server's clock counts for single commands. The SDK no longer sends the time of this
  machine unless you set `:now_ms` or `:run_at_ms`, so a wrong clock no longer delays new work.
  `create_many/3`, `complete_many/3` and `complete_and_claim/4` still send it.
- `Flow.policy_set/3` takes `:max_running` for a state, the limit on how many Flows run at once, and
  `:governance` for the server's own form of it. `:retention` for a whole type works; every server used
  to refuse it. `states: nil` no longer crashes.
- `Flow.value_mget/3` and `Children.child_results/3` read values over 64 KiB whole from ferricstore2.
  The call used to end in `:expected_binary_or_nil`. So did the replay of a `step/3` with such a result.
  With a `:max_bytes` the error now names the value and its size.
- The JSON and Term codecs write the keys of maps in order. A Flow that another program made again
  with the same payload could be refused as if it were a different one.
- The connection of a push subscription or a PubSub session closes when the process that owns it dies.
- Governance refusals of FerricStore 0.12.26 and older, which name a key twice, can be read: the error
  has their code.
- The first request over HTTP/2 waits for its connection until its deadline. It used to fail with
  `:pool_not_available` after half a second.
- Documentation: every public module, function, type, callback and struct field has a
  description, and every function and module an example. New guides for concepts, queues,
  retries, children, signals, schedules, limits and approvals, push subscriptions, queries,
  history, key-value stores and an embedded node; the others were rewritten, and the README
  is now a short front page. The tests fail when a public item has no description or an
  example does not compile, and run the examples against real servers.

## 0.21.0 - 2026-12-24

- Implemented `Exception.message/1` on `FerricStore.Flow.QueryError` to format
  `message`, `[code]`, optional `(line, column, byte)` position, `detail`, and
  `Hint:` while keeping all structured fields intact.
- Fixed `FerricStore.Flow.QueryResponse.Diagnostic` to unwrap
  `%FerricStore.HTTP.Error{details: ...}` before matching generic maps so
  non-2xx HTTP gateway query diagnostics decode cleanly to
  `%FerricStore.Flow.QueryError{}`.
- Formatted client-side Flow query and query-option validation errors in
  `FerricStore.Result` as human-readable `%FerricStore.Error{}` messages while
  preserving `error.raw`.
- Documented `FerricStore.embedded/1` and `FerricStore.EmbeddedNode` (including
  the `ferricstore2` Flow-only scope), and expanded the FQL1 cookbook, pitfalls,
  and `FerricStore.Flow.history/3` options in `README.md` and `docs/client.md`.
- Deprecated `FerricStore.SDK.flow_query/3`, `FerricStore.SDK.flow_history/4`,
  `FerricStore.SDK.Management.flow_query/3`, and
  `FerricStore.SDK.Management.flow_history/4`, which send legacy Elixir-only
  `FERRICSTORE.TELEMETRY` `FLOW_QUERY` / `FLOW_HISTORY` commands unsupported on
  `ferricstore2` and embedded nodes. Use `FerricStore.Flow.query/3`
  (`FLOW.QUERY`) and `FerricStore.Flow.history/3` (`FLOW.HISTORY`) instead.

## 0.20.0 - 2026-12-23

- Release (ferricstore2 0.2.11 or newer): `Flow.release/3`, `Queue.release/3`,
  `Workflow.release/3`, `Flow.release_many/3` and `Queue.release_many/3` hand
  claimed Flows back with no attempt spent, due at once or at `:run_at_ms`, with
  an optional `:reason` for the history. Handlers of `Queue.run_once/3`,
  `Queue.Worker` and `Workflow.Worker` may return `{:release, opts}`; before, a
  queue handler's `{:release, keyword_list}` completed its job with that as the
  result. `Flow.policy_set/3` takes `max_releases`, and `FLOW.GET` records count
  `"releases"`. Native opcodes 0x0261 and 0x0262.
- `Queue.Worker.drain/2` and `Workflow.Worker.drain/2` stop a worker's claims,
  release the jobs that have not started, let running handlers finish until
  `:timeout` (25 seconds) and then stop them and release their jobs.
- `Flow.PushSubscription.drain/2` ends a subscription and returns the jobs nobody
  received.
- The workers refuse a `:concurrency` that is not a positive integer when they
  start, with `{:invalid_option, :concurrency, value}`. Before, they started and
  crashed on their first batch.
- Preferred partitions (ferricstore2 0.2.12 or newer): `:prefer_partitions` in
  claim options names up to 16 partitions a claim takes Flows from first, best
  first; `:prefer_window_ms` bounds how long another Flow can be passed over for
  them. In the `:claim_opts` of `Queue.Worker` and `Workflow.Worker`,
  `:prefer_partitions` may be a function that is asked before each claim.
  `complete_and_claim` and `open_push_subscription` take both too. Older servers
  refuse a claim that prefers, and a worker whose claim is refused for that
  stops with `{:claim_refused, error}`.
- Fixed `Queue.Worker` pull-mode completion handling to retain pending
  completions for retry when a fused `complete_and_claim` reports a completion
  error alongside newly claimed jobs, and reused a per-worker `Task.Supervisor`
  with O(1) running-task lookup in `Queue.Worker` and `Workflow.Worker`.
- Fixed pipelined `FLOW.COMPLETE_MANY` + `FLOW.CLAIM_DUE` over HTTP clients to
  stay on plain `PIPELINE` instead of attempting native-only fused
  `FLOW.COMPLETE_AND_CLAIM`, and accepted atom partition selectors (`:any`,
  `:auto`, `:global`) in Flow routing and compact claim encoding.
- Fixed `Flow.release_many/3` and `Queue.release_many/3` to accept full claimed
  Flow record maps, `Flow.policy_set/3` to allow `max_releases: nil`,
  `:prefer_window_ms` validation to enforce the unsigned 32-bit wire maximum
  (`4_294_967_295`) and detect server preference refusals across both preference
  options, and `Workflow.Outcome` to reject non-keyword outcome options cleanly
  while preserving caller-supplied option overrides.

## 0.19.1 - 2026-12-22

- Fixed `FerricStore.Queue.Worker` with compact claims
  (`claim_opts: [payload: false, include_record: false]`) over HTTP: it stopped
  after its first batch, whose jobs were handled but never completed. The
  worker completed and claimed in one `FLOW.COMPLETE_AND_CLAIM`, which the HTTP
  transport has no form for, and retried it without end. It now runs the two
  commands apart there, and on native servers without the combined command.
- `Flow.complete_and_claim/4`, and its `Queue` and `Workflow` forms, now fall
  back to `Flow.complete_many/3` then `Flow.claim_due/3` over HTTP instead of
  returning an error. `fallback: false` keeps the error.
- A queue worker with `mode: :auto` and an `http://` or `https://` `:target`
  now pulls. Before, it did not start, with `{:invalid_url_scheme, "https"}`.
- Tested with `mint` 1.12.1, which fixes five advisories in the HTTP client
  library under the SDK's HTTP transport, one of them critical
  (CVE-2026-144982). Applications resolve their own version: run
  `mix deps.update mint`.

## 0.19.0 - 2026-12-11

- Native `HELLO` now requests `flow_claim_jobs_v1`, `flow_query_result_v1`,
  `flow_record_v1`, and `ok_list_v1` in `compact_response_codecs` while keeping
  `compact_flow_responses: false` so Elixir FerricStore servers preserve
  full-record `FLOW.CLAIM_DUE` replies and servers with per-codec selection
  (`ferricstore2`) enable each listed codec.
- `Flow.value_mget/3` on native connections now encodes compact `0x9D`
  `FLOW.VALUE.MGET` request frames when only `refs` and optional `max_bytes`
  are supplied.
- Fixed compact OK-list (`0x81`) decoding for 1-item bulk Flow mutations so
  `count = 1` decodes to `["OK"]` instead of scalar `"OK"`.

## 0.18.0 - 2026-12-11

- `Flow.complete_and_claim/4` now works on servers that do not advertise
  `flow_complete_and_claim_v1`: it runs `Flow.complete_many/3` then
  `Flow.claim_due/3` instead of returning an error (`fallback: false` keeps
  the error, `:flow_complete_and_claim_unsupported`). The SDK decides before
  sending, so a request the server may have run is never sent again.
- A pipeline of exactly two typed commands, `FLOW.COMPLETE_MANY` then
  `FLOW.CLAIM_DUE`, is sent as one `FLOW.COMPLETE_AND_CLAIM` when the server
  advertises it, and as a plain `PIPELINE` otherwise.
- `Flow.PushSubscription.stream/2`: a lazy `Enumerable` of push batches
  (`auto_credits: true` grants a credit per received job). It halts on local
  close or timeout and raises `FerricStore.Error` when the server ends the
  subscription.
- `FerricStore.Queue.Worker`, a supervised queue worker. Pull mode completes
  the jobs the handler finished before its next claim, and retries a
  completion that failed as a whole. With compact claims
  (`claim_opts: [payload: false, include_record: false]`) it completes and
  claims in one round trip; claims with payloads keep two calls, so every
  batch has the same job shape. Push mode needs compact claims, since push
  batches carry no payload; `mode: :auto` uses push when `:target` is set,
  claims are compact and the server supports push. When the server ends the
  subscription the worker stops with `{:push_closed, reason}`.
- `FerricStore.Workflow.Worker`, a supervised workflow worker that claims
  every registered state each cycle and applies the handler's outcome
  (complete, transition, advance, retry, fail or wait for children).
- `Queue.enqueue_many/3`, `Queue.complete_many/3`,
  `Queue.complete_and_claim/3`, `Queue.open_push_subscription/3`,
  `Workflow.complete_and_claim/4` and `Workflow.open_push_subscription/4`.
- Embedded `ferricstore2` node: `FerricStore.embedded/1` starts a local
  `ferricstore2` process (loopback, ephemeral port, durable `data_dir`) and
  returns a connected client; `FerricStore.close/2` stops the node, and so
  does the owner's exit. `FerricStore.Embedded.url/1` returns its URL. The
  binary comes from `:binary_path`, `FERRICSTORE_BINARY` or `PATH`.
- Pub/Sub sessions (`FerricStore.PubSub`, `FerricStore.PubSub.Session`,
  `FerricStore.PubSub.Message`): `SUBSCRIBE`, `PSUBSCRIBE` and sharded
  `SSUBSCRIBE` with `recv/2` and `stream/2`, plus `SPUBLISH`,
  `PUBSUB SHARDCHANNELS` and `PUBSUB SHARDNUMSUB`. Closing a session sends
  `SUNSUBSCRIBE` only after `ssubscribe/3`.
- Commands sent with `FerricStore.command/4` route to the owner of their keys
  when all keys share a slot (`FerricStore.CommandRouting`), including the
  FerricStore 0.12.16-0.12.17 commands (sorted-set algebra, blocking pops,
  stream groups, `LMPOP`, `LCS`, `SORT`, `BITFIELD`, hash field expiration,
  Bloom/Cuckoo inserts).
- `wait_for_children/4` accepts per-child `:state`, `:priority`,
  `:run_at_ms`, `:attributes`, `:values` and `:value_refs`, and shared
  `:attributes`, `:values`, `:value_refs` and `:retention_ttl_ms`.
- `FerricStore.Codec.JSON`, a JSON codec backed by `Jason`, matching the
  Python and TypeScript SDKs.

## 0.17.0 - 2026-12-10

- `Flow.complete_and_claim/4` completes claimed jobs and claims the next batch
  in one round trip and returns `%{completed: ..., claimed: [...]}`. It needs
  a server that advertises `flow_complete_and_claim_v1` (ferricstore2 0.2.2
  or newer); other servers return an error. Native opcode 0x025C.
- Push delivery (servers that advertise `flow_push_batch_v1`):
  `Flow.open_push_subscription/3` starts a `Flow.PushSubscription` on its own
  connection. The server claims for you and pushes at most as many Flows as
  you granted credits; read batches with `PushSubscription.recv/2`, add
  credits with `grant_credits/3` (no reply by default) and stop with
  `close/2`. Native opcodes 0x025D-0x0260.

## 0.16.0 - 2026-12-05

- Flow forks (server 0.12.25+). `FerricStore.Flow.Fork.fork/3` copies a Flow
  as it stood at a history event into isolated runs of a fork group's arm;
  `Fork.get/3` summarizes a group by arm and `Fork.cancel/3` closes it.
  `Flow.claim_due/3` takes `fork_group:` and `fork_arm:` to claim one arm
  (not with a partition). `FerricStore.SDK.Flow` has `fork/3`, `fork_get/3`
  and `fork_cancel/3` for opcodes 0x0259-0x025B.

## 0.15.0 - 2026-12-04

- Queue and workflow claims returned `"payload" => nil` for a payload above
  64 KiB: a claim returns such payloads as a reference, and the SDK never read
  it. `Flow.claim_due/3`, and with it `Queue.claim/2`, `Queue.run_once/3` and
  `Workflow.claim/3`, now read every omitted payload in one
  `FLOW.VALUE.MGET` per batch, so `job["payload"]` is whole; a claim that
  passes `payload_max_bytes:` keeps its limit and the record's
  `"payload_ref"` and `"payload_size"`. README section on large payloads.

- Connect to a server that serves only some commands, such as the
  workflow-only ferricstore2 node. The connection contract now checks each
  schema and opcode a server advertises in HELLO and no longer refuses one
  that leaves commands out; a call to a command it leaves out fails with the
  server's own error. A malformed `opcodes` or `events` capability is still
  refused.
- Subscribe to `TOPOLOGY_CHANGED` only when HELLO's `events` lists it, at
  startup and on every reconnect.

## 0.14.0 - 2026-11-09

- Add `FerricStore.Workflow.wait_for_children/4` and
  `FerricStore.Flow.Children.wait_for_children/4`, which create child Flows and
  park the claimed parent in one fenced `FLOW.SPAWN_CHILDREN`, and
  `child_results/3` on both, which reads a child group's statuses and every
  child's decoded result or error in one value read
  (`FerricStore.Flow.ChildGroupResults`). Fan-in needs FerricStore 0.11.19 or
  newer.
- Test against the immutable FerricStore OSS 0.12.19 image (from 0.12.18).
  The 0.11.4 compatibility floor remains unchanged.

## 0.13.1 - 2026-11-07

- Test against the immutable FerricStore OSS 0.12.18 image (from 0.12.17).
  The 0.11.4 compatibility floor remains unchanged.

## 0.13.0 - 2026-11-01

- Accept FerricStore 0.12: `server_version_requirement/0` is now
  `"~> 0.11.4 or ~> 0.12.0"` (it was `"~> 0.11.4"`, which excluded 0.12.0).
- Add `FerricStore.SDK.Admin.cluster_features/1` and `cluster_features_raise/2`
  for FerricStore 0.12.0 cluster feature levels (`CLUSTER.FEATURES` 0x0311 and
  `CLUSTER.FEATURES.RAISE` 0x0312). The connection contract does not require
  them, so servers back to the 0.11.4 floor still connect.
- Refresh current-server integration and documentation pins to the immutable
  FerricStore OSS 0.12.17 image. The 0.11.4 compatibility floor remains unchanged.
- Update the verification lock to patched Mint 1.10.2 and compatible HPAX 1.1.0
  to satisfy the dependency security audit.
- Update the test-only Bandit to 1.14.1 (and Plug.Crypto to 2.2.1) for
  EEF-CVE-2026-111101, -114216 and -114213, which `mix hex.audit` reports.
- Require the test-only Bandit server at `~> 1.13` (locked at 1.13.1) for
  EEF-CVE-2026-105659 and EEF-CVE-2026-105660, which fail `mix hex.audit`.

## 0.12.5 - 2026-09-22

- Retire cancelled native control responses and preserve authoritative late
  `WINDOW_UPDATE` capacity changes without delivering duplicate caller results.
- Validate the release against FerricStore OSS 0.11.21 using the immutable Quay
  image `quay.io/ferricstore/ferricstore:0.11.21@sha256:d297c91414ecf206671685d6e74efcec715e5f14a96c5cef09ac5d8c4664c74b`.

## 0.12.4 - 2026-09-20

- Route acknowledged native responses that arrive after their deadline through
  the pending-request delivery path so they return one controlled `:timeout`
  result instead of being dispatched late or twice.
- Validate the release against FerricStore OSS 0.11.20 using the immutable Quay
  image `quay.io/ferricstore/ferricstore:0.11.20@sha256:aeec52c27c3afb6e462f659c16b75898d9e9fd6833c8830194f7252ef4916e4f`.

## 0.12.3 - 2026-09-19

- Add native Flow worker-contract coverage for nested retry policies, complete
  claim and reclaim records, selected values, and codec-encoded rewind reasons.

## 0.12.2 - 2026-09-01

- Document chainable state advancement, durable closure replay, provider
  idempotency, and waiting-workflow claim release in the README, quickstart,
  workflow guide, and generated HexDocs.
- Align package metadata and public compatibility guidance with the patch
  release.

## 0.12.1 - 2026-09-01

- Distinguish locally unsent, definitely rejected, and uncertain durable
  mutations across native TCP and HTTP; keep HTTP 408, response loss, and
  future native statuses outcome-unknown without replaying the write.
- Make closed-client and request-preparation failures explicitly safe before
  submission, preserve server-compatible stale-lease rejections, and document
  caller-owned closure execution and server-time lease semantics.
- Verify release tag/version identity and compare an existing Hex package's
  immutable checksum before treating a publish retry as complete.
- Reject whitespace-only and invalid-UTF-8 durable step names before lease
  validation, closure execution, or network I/O.

## 0.12.0 - 2026-08-31

- Add chainable `FerricStore.Flow.advance/3` and durable
  `FerricStore.Flow.step/3`, with workflow-configured convenience wrappers,
  stable cross-SDK journal names, codec-consistent replay, strict lease and
  fencing validation, and a deprecated low-level `step_continue` migration
  path.
- Fail closed on malformed journal references, missing committed values, and
  incomplete full-record responses so a durable closure cannot be rerun from
  ambiguous metadata.
- Expose `FerricStore.Flow.DurableMutationOutcomeUnknownError` when a
  `FLOW.STEP_CONTINUE` response is lost or invalid, without automatically
  retrying a mutation that may already have committed.
- Cover the APIs with focused command tests and live native TCP, TLS HTTP/1.1,
  and HTTP/2 integration tests while keeping the existing command surface
  unchanged.
- Exercise live lease takeover, stale-worker fencing, external-effect
  idempotency, committed replay, and signal-driven waiting handoff on every
  supported transport.

## 0.11.14 - 2026-08-23

- Run the complete HTTP-compatible integration surface against an authenticated
  TLS listener in CI and release validation while preserving native-only
  session coverage.
- Replace the advisory-affected Cowboy/Cowlib test stack with Bandit and require
  a clean Hex advisory audit in CI and release gates.
- Document the reproducible HTTPS integration runner, keep its temporary TLS
  directory owner-only, and delete the CA key before the container starts.
- Reject sandbox and fetch-or-compute coordination commands locally over HTTP
  because they require state retained by a native TCP connection.

## 0.11.13 - 2026-08-23

- Preserve absolute request deadlines across the HTTP coordinator boundary and
  make synchronous caller death and asynchronous cancellation release monitored
  admission leases without exceeding the configured concurrency bound.
- Reject malformed HTTP options, duplicate or unsafe request headers, ambiguous
  typed-map responses, malformed server error metadata, and oversized raw
  binary payloads before JSON/Base64 allocation without raising.
- Keep generic PING payload behavior aligned with native TCP, fail HTTP event
  waits locally, and add direct HTTP/1.1 keep-alive and cancellation coverage.
- Support long-lived blocking commands and mixed ordered pipelines through the
  HTTP gateway. Finite sequential waits extend the implicit SDK deadline,
  `BLOCK 0` removes it, and explicit request deadlines remain authoritative.
- Validate the preserved native protocol v1 and FerricStore `~> 0.11.4`
  compatibility floor against the immutable FerricStore 0.11.10 Quay image.

## 0.11.12 - 2026-08-22

- Make native integration fixture shutdown idempotent when an intentionally
  failed connection races its linked fake server during test cleanup.

## 0.11.11 - 2026-08-22

- Mark HTTP-only live tests as skipped when the configured integration endpoint
  is native TCP, while retaining their dedicated HTTP SDK tag for HTTP URLs.

## 0.11.10 - 2026-08-22

- Keep HTTP-only live tests out of the native TCP integration filter while
  retaining their dedicated HTTP SDK integration coverage.

## 0.11.9 - 2026-08-22

- Add stateless HTTP and HTTPS transports behind the existing command, Flow,
  and pipeline APIs while retaining native TCP as the default.
- Reuse bounded Finch HTTP/1.1 pools and multiplexed HTTP/2 connections with
  TLS authentication, retained redirect headers, admission limits, bounded
  envelopes, and whole-request deadlines.
- Encode typed Flow commands through transport-neutral native descriptors,
  reject connection-affine operations locally, and cover the exact 67-command
  Flow surface against FerricStore HTTP and OSS 0.11.9.
- Preserve the FerricStore `~> 0.11.4` native compatibility floor and native
  wire protocol v1.

## 0.11.7 - 2026-08-22

- Validate the unchanged native protocol v1 and FerricStore `~> 0.11.4`
  compatibility floor against FerricStore 0.11.8, including authenticated and
  live integration coverage.
- Keep the existing native TCP command, pipeline, topology, Pub/Sub, and Flow
  query behavior unchanged while FerricStore adds transport-neutral gateway
  support.

## 0.11.6 - 2026-08-19

- Validate the unchanged native protocol v1 and FerricStore `~> 0.11.4`
  compatibility floor against FerricStore 0.11.6.
- Move live integration from GHCR to the immutable FerricStore 0.11.6 image on
  Quay.io.
- Make the GOAWAY reconnection test tolerate the short, valid overlap between a
  dead connection and its replacement in the client pool.

## 0.11.5 - 2026-08-03

- Negotiate FerricStore 0.11.5's compact Stream producer capability and encode
  homogeneous auto-ID `XADD` pipelines with mode 34 when callers request the
  existing compact return contract. Default maps, pair returns, request
  contexts, legacy servers, and unsupported XADD grammar retain the generic
  pipeline path.
- Negotiate compact Pub/Sub mode 35 and encode homogeneous `PUBLISH channel
  message` pipelines with the same compact-return opt-in. Legacy servers,
  default return shapes, request contexts, and unsupported command grammar
  retain the generic native pipeline path.
- Retain FerricStore `~> 0.11.4` compatibility and native wire protocol v1.

- Add bounded `fields:` projections to every FQL-backed Flow collection helper
  while retaining complete records when the option is omitted.
- Build compact Flow query records once and validate typed record lists in one
  bounded traversal without copying raw convenience results.
- Size-gate Flow query decoder heap preallocation, leaving tiny and non-query
  responses on the default heap.
- Add CI and release reduction budgets for complete, projected, count, and raw
  Flow query client paths.

## 0.11.4 - 2026-07-28

- Document the complete durable-schedule recurrence response, including
  creation time, interval period, cron expression, timezone, and overlap retry
  configuration.
- Require FerricStore `~> 0.11.4` while retaining native wire protocol v1.

## 0.6.2 - 2026-07-27

- Add typed specialized-plan capabilities and complete query-index service,
  field, lifecycle, validation, retirement, and statistics status structs.
- Enforce server-aligned query parameter, diagnostic, cursor, quality, usage,
  and selected-index response bounds before exposing results.
- Preserve binary query text while using allocation-light ASCII keyword checks
  for explain routing and the existing bounded native request path.
- Pin live integration and the reviewed OSS fallback revision to FerricStore
  0.11.3 while retaining `~> 0.11.0` compatibility and native wire v1.

## 0.6.1 - 2026-07-26

- Validate the unchanged compact FQL1 query/result contract against
  FerricStore 0.11.2's fused index execution and corrected compact
  `EXPLAIN ANALYZE` response path.
- Pin live integration and the reviewed OSS fallback revision to FerricStore
  0.11.2 while retaining `~> 0.11.0` compatibility and native wire v1.

## 0.6.0 - 2026-07-26

- Require FerricStore 0.11.0 while retaining native wire protocol v1 and the
  existing FQL1 query/result contracts.
- Add typed `%QueryIndex{}` and `%QueryIndexFormat{}` management responses with
  bounded covering fields and opaque per-generation codec identities.
- Reject missing, duplicate, oversized, invalid UTF-8, and malformed nullable
  index metadata, with focused and live OSS catalog coverage.

## 0.5.1 - 2026-07-24

- Require FerricStore 0.10.3 for result projections and the negotiated compact
  FQL1 result codec while retaining native wire protocol v1.
- Add `FerricStore.Flow.QueryProjection` for bounded, source-aware sparse
  run/event selectors and validate the decoder against the shared server corpus.
- Ignore well-formed unknown future response codecs while retaining global
  opcode uniqueness and strict validation for supported codecs.
- Negotiate the named FQL1 result codec without enabling the broader compact
  Flow response surface.

## 0.5.0

- Require FerricStore 0.10.0 and negotiate the complete OSS FQL1 query,
  explain, index-status, result-shape, and diagnostic contracts during HELLO.
- Add typed `query/4`, `explain/4`, `explain_analyze/4`, and
  `query_indexes/3` APIs with bounded inputs, opaque cursors, actionable
  diagnostics, and exact unsigned 64-bit index generations.
- Compile collection convenience functions to partition-scoped FQL and remove
  the superseded collection opcodes from the native command surface.
- Cover pagination, count, explain/analyze, index status, eventual projection,
  and scoped query ACL behavior in unit and live integration tests.
- Pin live integration to the immutable FerricStore 0.10.2 release and exact
  OSS core commit while retaining `~> 0.10.0` compatibility.
- Reject incompatible index-status contracts during HELLO, validate FQL text
  identifiers and explain fingerprints, and preserve Flow metadata
  normalization in collection query builders.
- Keep `list`, `search`, `terminals`, `failures`, lineage, and `stuck`
  conveniences on the unified query opcode, and reject unbounded collection
  shapes before transport.
- Default updated-time collection conveniences to newest-first order so they
  use native descending indexes; pass `rev: false` for explicit ascending order.
- Reject malformed UTF-8 query response text and quality labels over 64 bytes
  before returning server metadata.

## 0.4.2

- Preserve already-decoded acknowledged results across fatal connection
  shutdown while failing unresolved work exactly once.
- Bound terminal acknowledgement draining and ignore stale request timeouts
  after response delivery has begun.
- Split connection, coordinator, and topology lifecycle work into focused,
  size-enforced runtime modules and stabilize asynchronous replacement tests.
- Repair the end-to-end KV benchmark and enforce acknowledged-response
  throughput floors in CI and release validation.

## 0.4.1

- Preserve acknowledged mutation results while topology changes gracefully
  drain or replace their native connections.
- Keep replacement sessions within configured capacity while pending requests
  finish, and retire overlapping sessions without terminating in-flight work.

## 0.4.0

- Require FerricStore 0.9.1 while retaining native wire protocol v1.
- Support per-state FIFO/parallel policies, deep patch and full replacement,
  generation compare-and-swap, and typed policy snapshots.
- Return a dedicated stale-policy-generation error and disable automatic retry
  for every mutation carrying `expected_generation`.
- Default `Workflow.install_policy/2` to full replacement.

## 0.3.0

- Require FerricStore 0.8.0 while retaining native wire protocol v1.
- Negotiate compact response codecs and response limits through `HELLO`.
- Enforce tokenized fetch completion, Flow fencing contracts, `max_active_ms`,
  canonical lineage fields, atomic single-slot MSET/MSETNX, and safe retries.
- Remove reserved Flow-key routing and tolerate future compact Flow extensions.
