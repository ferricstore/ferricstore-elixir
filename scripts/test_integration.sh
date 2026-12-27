#!/usr/bin/env bash
set -euo pipefail

script_dir="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
bin="$("$script_dir/ensure_ferricstore2.sh")"

HOST="${FERRICSTORE_TEST_HOST:-127.0.0.1}"
PORT="${FERRICSTORE_TEST_PORT:-6388}"

if command -v mix >/dev/null 2>&1; then
  MIX=(mix)
elif command -v mise >/dev/null 2>&1; then
  MIX=(mise exec -- mix)
else
  echo "mix is required" >&2
  exit 1
fi

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/ferricstore-elixir-integration.XXXXXX")"
data_dir="${work_dir}/data"
stdout_log="${work_dir}/server.out"
stderr_log="${work_dir}/server.err"
mkdir -p "$data_dir"
server_pid=""

cleanup() {
  status=$?
  if [[ "$status" -ne 0 ]]; then
    [[ -f "$stdout_log" ]] && cat "$stdout_log" >&2 || true
    [[ -f "$stderr_log" ]] && cat "$stderr_log" >&2 || true
  fi
  if [[ -n "$server_pid" ]] && kill -0 "$server_pid" 2>/dev/null; then
    kill "$server_pid" 2>/dev/null || true
    for _ in $(seq 1 30); do
      kill -0 "$server_pid" 2>/dev/null || break
      sleep 0.1
    done
    kill -9 "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  rm -rf "$work_dir"
}

trap cleanup EXIT

env -u FERRICSTORE_BINARY "$bin" \
  --data-dir "$data_dir" \
  --host "$HOST" \
  --port "$PORT" \
  >"$stdout_log" 2>"$stderr_log" &
server_pid=$!

ready=false
for _ in $(seq 1 150); do
  if grep -q '^READY ' "$stdout_log" 2>/dev/null; then
    ready=true
    break
  fi
  if ! kill -0 "$server_pid" 2>/dev/null; then
    echo "ferricstore2 exited before becoming ready" >&2
    exit 1
  fi
  sleep 0.1
done

if [[ "$ready" != true ]]; then
  echo "ferricstore2 did not become ready on ${HOST}:${PORT}" >&2
  exit 1
fi

bound_port="$(grep '^READY ' "$stdout_log" | head -n 1 | sed -E 's/.*port=([0-9]+).*/\1/')"
URL="${FERRICSTORE_TEST_URL:-ferric://${HOST}:${bound_port}}"

FERRICSTORE_TEST_URL="$URL" "${MIX[@]}" run -e '
  {:ok, client} = FerricStore.SDK.start_link(url: System.fetch_env!("FERRICSTORE_TEST_URL"), endpoint_policy: :any)
  {:ok, "PONG"} = FerricStore.SDK.ping(client)
  FerricStore.SDK.close(client)
' >/dev/null

FERRICSTORE_TEST_URL="$URL" "${MIX[@]}" test --only integration "$@"
