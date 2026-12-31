#!/usr/bin/env bash
set -euo pipefail

script_dir="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
bin="$("$script_dir/ensure_ferricstore2.sh")"

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/ferricstore-elixir-http-integration.XXXXXX")"
tls_dir="${work_dir}/tls"
data_dir="${work_dir}/data"
stdout_log="${work_dir}/server.out"
stderr_log="${work_dir}/server.err"
mkdir -p "$tls_dir" "$data_dir"

username="sdk-http"
password="sdk-http-secret"
denied_username="sdk-http-denied"
denied_password="sdk-http-denied-secret"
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
  case "$work_dir" in
    "${TMPDIR:-/tmp}"/ferricstore-elixir-http-integration.*|/tmp/ferricstore-elixir-http-integration.*)
      rm -rf "$work_dir"
      ;;
  esac
}
trap cleanup EXIT

for command in openssl curl grep; do
  command -v "$command" >/dev/null 2>&1 || {
    echo "$command is required" >&2
    exit 1
  }
done

if command -v mix >/dev/null 2>&1; then
  MIX=(mix)
elif command -v mise >/dev/null 2>&1; then
  MIX=(mise exec -- mix)
else
  echo "mix is required" >&2
  exit 1
fi

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=FerricStore SDK Test CA" -keyout "$tls_dir/ca.key" -out "$tls_dir/ca.pem" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout "$tls_dir/server.key" -out "$tls_dir/server.csr" >/dev/null 2>&1
printf '%s\n' "subjectAltName=DNS:localhost,IP:127.0.0.1" "extendedKeyUsage=serverAuth" >"$tls_dir/extensions.cnf"
openssl x509 -req -in "$tls_dir/server.csr" -CA "$tls_dir/ca.pem" -CAkey "$tls_dir/ca.key" -CAcreateserial -days 1 -out "$tls_dir/server.pem" -extfile "$tls_dir/extensions.cnf" >/dev/null 2>&1
chmod 700 "$tls_dir"
chmod 600 "$tls_dir/ca.key" "$tls_dir/server.key"
chmod 644 "$tls_dir/ca.pem" "$tls_dir/server.pem"
rm -f "$tls_dir/ca.key" "$tls_dir/ca.srl" "$tls_dir/server.csr" "$tls_dir/extensions.cnf"

env -u FERRICSTORE_BINARY "$bin" \
  --data-dir "$data_dir" \
  --host 127.0.0.1 \
  --port 0 \
  --http-enabled true \
  --http-bind 127.0.0.1 \
  --http-port 0 \
  --http-tls-enabled true \
  --http-tls-cert-file "$tls_dir/server.pem" \
  --http-tls-key-file "$tls_dir/server.key" \
  --http-max-body-bytes 16777216 \
  >"$stdout_log" 2>"$stderr_log" &
server_pid=$!

ready=false
for _ in $(seq 1 150); do
  if grep -q '^READY .*http_port=' "$stdout_log" 2>/dev/null; then
    ready=true
    break
  fi
  if ! kill -0 "$server_pid" 2>/dev/null; then
    echo "ferricstore2 exited before becoming ready" >&2
    exit 1
  fi
  sleep 0.1
done
[[ "$ready" = true ]] || {
  echo "ferricstore2 HTTPS listener did not become ready" >&2
  exit 1
}

port="$(grep '^READY ' "$stdout_log" | head -n 1 | sed -E 's/.*http_port=([0-9]+).*/\1/')"

health_ready=false
for _ in $(seq 1 60); do
  if curl --silent --show-error --fail --cacert "$tls_dir/ca.pem" "https://127.0.0.1:$port/health" >/dev/null 2>&1; then
    health_ready=true
    break
  fi
  sleep 0.2
done
[[ "$health_ready" = true ]] || {
  echo "ferricstore2 HTTPS /health endpoint did not respond" >&2
  exit 1
}

curl --silent --show-error --fail --cacert "$tls_dir/ca.pem" \
  -u default: \
  "https://127.0.0.1:$port/v1/commands" \
  -H 'content-type: application/json' \
  -d '{"commands":[["ACL","SETUSER","sdk-http","on",">sdk-http-secret","+@all","~*"],["ACL","SETUSER","sdk-http-denied","on",">sdk-http-denied-secret","-@all","+ping","~*"]]}' >/dev/null

body='{"commands":[["PING"]]}'
unauthenticated="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' --cacert "$tls_dir/ca.pem" -H 'content-type: application/json' --data "$body" "https://127.0.0.1:$port/v1/commands")"
[[ "$unauthenticated" = 401 ]] || {
  echo "unauthenticated HTTP request returned $unauthenticated, expected 401" >&2
  exit 1
}

denied_response="$(curl --silent --show-error --cacert "$tls_dir/ca.pem" --user "$denied_username:$denied_password" -H 'content-type: application/json' --data '{"commands":[["FLOW.CREATE","sdk-http-acl-probe","TYPE","acl-probe"]]}' "https://127.0.0.1:$port/v1/commands")"
if ! (printf '%s' "$denied_response" | grep -Eq '"status"[[:space:]]*:[[:space:]]*"error"' &&
  printf '%s' "$denied_response" | grep -Eqi 'noperm'); then
  echo "ACL authorization probe unexpectedly allowed FLOW.CREATE: $denied_response" >&2
  exit 1
fi

authenticated="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' --cacert "$tls_dir/ca.pem" --user "$username:$password" -H 'content-type: application/json' --data "$body" "https://127.0.0.1:$port/v1/commands")"
[[ "$authenticated" = 200 ]] || {
  echo "authenticated HTTP request returned $authenticated, expected 200" >&2
  exit 1
}

env FERRICSTORE_INTEGRATION=1 \
  FERRICSTORE_TEST_URL="https://127.0.0.1:$port" \
  FERRICSTORE_USERNAME="$username" \
  FERRICSTORE_PASSWORD="$password" \
  FERRICSTORE_CA_FILE="$tls_dir/ca.pem" \
  FERRICSTORE_HTTP2=false \
  MIX_ENV=test \
  "${MIX[@]}" test --include integration \
    test/ferric_store/client_integration_test.exs \
    test/ferric_store/worker_integration_test.exs \
    test/ferric_store/release_integration_test.exs \
    test/ferric_store/temporary_login_integration_test.exs \
    test/ferric_store/v0218_integration_test.exs
