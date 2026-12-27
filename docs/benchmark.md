# FerricStore Elixir SDK benchmarks

Offline hot-path regression gates and live `ferricstore2` workflow throughput benchmarks.

## Client-only hot paths

Use the offline benchmark after changing frame buffering, response aggregation,
or connection dispatch. It measures fragmented frame append/decode, request
encoding, trusted-MGET preparation plus ordered reconstruction, and compact
MSET preparation across a 16-shard topology without needing a FerricStore
server. The fake coordinator reverses shard responses so the benchmark cannot
accidentally use the dense single-group shortcut:

```bash
mix run bench/sdk_hot_path_benchmark.exs \
  --iterations 5 \
  --frames 10000 \
  --body-bytes 32 \
  --packet-bytes 1337 \
  --keys 10000
```

CI also supplies maximum average latency and reduction budgets for frame
append/decode, bounded request encoding, MGET admission/reconstruction, and
MSET preparation. The benchmark exits non-zero when any budget is exceeded, so
the smoke workload is a performance regression gate rather than output-only
instrumentation. The MSET workload uses unrelated keys and therefore exercises
the canonical per-slot grouping policy, including the cost of many small slot
groups; it does not use the removed shard-level atomicity mode.

### Flow query client allocations

Use the offline Flow query benchmark after changing FQL result decoding,
projection handling, response-worker heaps, or collection response validation:

```bash
mix run bench/flow_query_client_benchmark.exs \
  --iterations 1000 \
  --records 100 \
  --heap-samples 50
```

It compares complete 18-field records, sparse 3-field records, count results,
and raw convenience-list validation. It reports wire bytes, shared and flat
term words, latency, reductions, garbage collections, and response-worker
memory. CI and release use deterministic reduction ceilings and disable the
timing-based heap samples:

```bash
mix run bench/flow_query_client_benchmark.exs \
  --iterations 500 --records 100 --heap-samples 0 \
  --max-full-decode-reductions 24000 \
  --max-projected-decode-reductions 10000 \
  --max-count-decode-reductions 1000 \
  --max-raw-validation-reductions 300
```

## Live `ferricstore2` workflow throughput

Start `ferricstore2 v0.2.15` locally (using `scripts/ensure_ferricstore2.sh` or `FERRICSTORE_BINARY`):

```bash
FERRICSTORE_BIN="$(scripts/ensure_ferricstore2.sh)"
"$FERRICSTORE_BIN" --data-dir /tmp/ferricstore2-bench --host 127.0.0.1 --port 6398
```

Elixir workflow benchmark command:

```bash
mix run bench/queue_benchmark.exs \
  --url ferric://127.0.0.1:6398 \
  --flows 100000 \
  --producers 16 \
  --workers 16 \
  --worker-connections 16 \
  --create-batch 500 \
  --create-mode many \
  --create-auto-buckets \
  --create-inflight-batches 2 \
  --claim-batch 500 \
  --claim-partition-batch 16 \
  --claim-drain-batches 2 \
  --complete-async-depth 1 \
  --server-shards 16
```

Notes:

- Elixir workflow uses the native multiplex client, auto-bucket `FLOW.CREATE_MANY`, compact claim responses, and batched terminal completion.
- `Flow.claim_due/3` defaults to attributes for ease of use. The benchmark passes `include_attributes: false` for the `claim_job_only` throughput profile.
- `bench/kv_benchmark.exs` is retained only for offline/legacy compatibility; `ferricstore2` is a workflow-only server and does not serve KV `SET`/`GET` commands.
