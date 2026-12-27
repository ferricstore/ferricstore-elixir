#!/usr/bin/env bash
set -euo pipefail

VERSION="0.2.15"

if [[ -n "${FERRICSTORE_BINARY:-}" ]]; then
  if [[ -x "$FERRICSTORE_BINARY" ]]; then
    printf '%s\n' "$FERRICSTORE_BINARY"
    exit 0
  fi

  echo "FERRICSTORE_BINARY is set to '$FERRICSTORE_BINARY' but is not executable" >&2
  exit 1
fi

os="$(uname -s)"
arch="$(uname -m)"

case "$os" in
  Linux) os_slug="linux" ;;
  Darwin) os_slug="darwin" ;;
  *)
    echo "Unsupported OS for ferricstore2 v${VERSION}: $os" >&2
    exit 1
    ;;
esac

case "$arch" in
  x86_64|amd64) arch_slug="x64" ;;
  aarch64|arm64) arch_slug="arm64" ;;
  *)
    echo "Unsupported architecture for ferricstore2 v${VERSION}: $arch" >&2
    exit 1
    ;;
esac

platform="${os_slug}-${arch_slug}"

case "$platform" in
  linux-x64)
    expected_sha256="37864f9cf8dec43e931d04624c9edc54a7e101d4903fa6eb7cfab01432f4b28d"
    ;;
  linux-arm64)
    expected_sha256="73c6ad5743bb9d234676bb400e32ca4fb057ee30ae1a4fdafb022389b0da961e"
    ;;
  darwin-arm64)
    expected_sha256="7caf21a2be2e09e9835d9aafe0f8ec8573987328b1c97f9ad93987b098742f6f"
    ;;
  darwin-x64)
    expected_sha256="2576d1b453067dd47c78660c6e69a24f8ba109789d875fabe064433bf86aa061"
    ;;
  *)
    echo "Unsupported platform for ferricstore2 v${VERSION}: $platform" >&2
    exit 1
    ;;
esac

cache_root="${FERRICSTORE_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ferricstore2}"
cache_dir="${cache_root}/v${VERSION}-${platform}"
bin_path="${cache_dir}/ferricstore2"
stamp_path="${cache_dir}/.sha256"

if [[ -x "$bin_path" && -f "$stamp_path" ]] && [[ "$(cat "$stamp_path")" == "$expected_sha256" ]]; then
  printf '%s\n' "$bin_path"
  exit 0
fi

for cmd in curl tar; do
  command -v "$cmd" >/dev/null 2>&1 || {
    echo "$cmd is required to download ferricstore2" >&2
    exit 1
  }
done

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    echo "sha256sum or shasum is required to verify ferricstore2" >&2
    exit 1
  fi
}

url="https://github.com/ferricstore/ferricstore2/releases/download/v${VERSION}/ferricstore2-v${VERSION}-${platform}.tar.gz"
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/ferricstore2-download.XXXXXX")"
cleanup() {
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

tarball="${tmp_dir}/ferricstore2.tar.gz"
echo "Downloading ferricstore2 v${VERSION} (${platform})..." >&2
curl --fail --silent --show-error --location --output "$tarball" "$url"

actual_sha256="$(sha256_file "$tarball")"
if [[ "$actual_sha256" != "$expected_sha256" ]]; then
  echo "SHA-256 mismatch for ferricstore2 v${VERSION} (${platform}): expected ${expected_sha256}, got ${actual_sha256}" >&2
  exit 1
fi

extract_dir="${tmp_dir}/extract"
mkdir -p "$extract_dir"
tar -xzf "$tarball" -C "$extract_dir"

extracted_bin="$(find "$extract_dir" -type f -name ferricstore2 | head -n 1)"
if [[ -z "$extracted_bin" || ! -f "$extracted_bin" ]]; then
  echo "ferricstore2 binary not found in archive ${url}" >&2
  exit 1
fi

mkdir -p "$cache_dir"
chmod +x "$extracted_bin"
mv -f "$extracted_bin" "$bin_path"
printf '%s\n' "$expected_sha256" > "$stamp_path"

printf '%s\n' "$bin_path"
