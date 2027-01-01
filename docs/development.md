# Development

For those who change the SDK itself: what to run before a pull request, the tests against `ferricstore2`, and the rules that the tests enforce.

## Before a pull request

```bash
mix hex.audit
mix format --check-formatted
mix compile --warnings-as-errors
mix credo --strict
mix test --cover --exclude integration
mix run bench/sdk_hot_path_benchmark.exs \
  --iterations 1 --frames 1000 --packet-bytes 17 --keys 1000
mix run bench/flow_query_client_benchmark.exs \
  --iterations 500 --records 100 --heap-samples 0 \
  --max-full-decode-reductions 24000 \
  --max-projected-decode-reductions 10000 \
  --max-count-decode-reductions 1000 \
  --max-raw-validation-reductions 300
mix hex.build
```

These need no server. CI runs the same, with more limits on the first benchmark.

The coverage gate is 70% and only goes up: new code must not lower it, and it is raised when tests cover more. Only generated `Inspect`
implementations are left out of the report.

## Tests against `ferricstore2`

```bash
scripts/test_integration.sh
```

The script ensures `ferricstore2 v0.2.18` is available via `scripts/ensure_ferricstore2.sh` (using `FERRICSTORE_BINARY` if set, otherwise downloading and SHA-256 verifying the pinned release binary), starts it natively, waits until it answers, runs `mix test --only integration`, and stops the server.
`FERRICSTORE_BINARY` takes another binary path, and `FERRICSTORE_TEST_PORT` another port:

```bash
FERRICSTORE_TEST_PORT=6389 scripts/test_integration.sh
```

The same contract over HTTP/1.1, with TLS and a user who signs in:

```bash
scripts/test_http_integration.sh
```

This script starts `ferricstore2 v0.2.18` with HTTPS enabled, makes a certificate authority of its own, bootstraps ACL users via `POST /v1/commands`, checks that nobody gets in without signing in and that a user with few rights is refused a `FLOW.CREATE`, and sets
`FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD`, `FERRICSTORE_CA_FILE`, and `FERRICSTORE_HTTP2=false` for the tests. Tests that need a connection of their own run only over the native
transport.

## Embedded-node and documentation example tests

```bash
FERRICSTORE_BINARY="$(scripts/ensure_ferricstore2.sh)" mix test --only embedded_node
```

They start their own `ferricstore2` node on a free port in a temporary directory and run every Flow, queue, workflow, and guide example.

## Documentation

The documentation is part of the tests:

| Test | Fails when |
| --- | --- |
| `test/ferric_store/architecture/documentation_completeness_test.exs` | a public module, function, type, callback or struct field has no text, or a public function or module has no example |
| `test/ferric_store/architecture/documentation_examples_test.exs` | an example in a comment, a guide or the README does not compile, or calls something that is not there |
| `test/ferric_store/doctest_test.exs` | an `iex>` example gives another result |
| `test/ferric_store/documentation_flow_run_test.exs` | an example for Flows or the guides does not do what it shows. Runs with `--only embedded_node`. |

How to write one:

  * The first sentence says what it does for the caller. Then what is not obvious: units, what happens without an option, what comes back when nothing is found, what to do
    about an error.
  * An example shows a use, with real-looking work. It shows its result by matching on it, so that the run can check it.
  * Each example is compiled alone. It may use `client`, `sdk`, `url`, `queue`, `workflow`, `worker`, `job`, `jobs`, `subscription`, `session` and `node` without
    making them. Calls into an application go to `MyApp`, whose functions are in `test/support/my_app.ex`.
  * The examples of a guide run from top to bottom, as one program.

`mix docs` builds the pages that HexDocs shows.

## Architecture tests

The rules of the code are tests in `test/ferric_store/architecture/`. They read the calls between compiled modules with `ArchTest.Collector.calls/2`, so they add nothing
to the code that they check.

- Protocol primitives own opcode metadata and must not call client/workflow or
  SDK-internal APIs.
- `FerricStore.Client` is a facade over `FerricStore.SDK.Native.Client` and must
  not own transport state.
- Native request validation/submission lives in `ClientRequests`; the
  coordinator owns state transitions and stays below the enforced source-size
  ceiling. The limit counts lines of code, not comments and documentation.
- `FerricStore.SDK.Native.Connection` is the only socket session and owns raw
  socket, frame stream, response identity, and outbound request encoding.
- The topology coordinator must delegate socket I/O and must not spawn a task
  per request.
- Admission, batch completion, connection-pool transitions, event subscription
  state, connection policy, route-key selection, and event delivery stay in
  focused modules rather than accumulating in the coordinator. Route epochs are
  opaque server change tokens and are not ordered numerically.
- User endpoint validation must remain isolated outside the topology
  coordinator.
- Codec modules must stay transport independent.
- Production modules must not contain debug `IO.puts`/`IO.inspect` calls.
- Production modules must not call `Process.sleep/1`.

## Performance

After a change to a file on the hot path, run the benchmarks of [Benchmarks](benchmark.md) again. The one for the parser and for grouped keys needs no server:

```bash
mix run bench/sdk_hot_path_benchmark.exs
```

The hot path is:

- `lib/ferric_store/client.ex`
- `lib/ferric_store/protocol.ex`
- `lib/ferric_store/sdk/kv.ex`
- `lib/ferric_store/sdk/native/client.ex`
- `lib/ferric_store/sdk/native/client_requests.ex`
- `lib/ferric_store/sdk/native/connection.ex`
- `lib/ferric_store/transport/frame_stream.ex`
- `lib/ferric_store/transport/socket.ex`
- `lib/ferric_store/flow.ex`
- `bench/queue_benchmark.exs`

CI enforces both offline benchmark gates (`bench/sdk_hot_path_benchmark.exs` and
`bench/flow_query_client_benchmark.exs`) on every pull request and release.

The workflow benchmark can be noisy in the first seconds after `ferricstore2` starts. Wait a moment before recording numbers.
