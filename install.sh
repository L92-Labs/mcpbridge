#!/bin/sh
# mcpbridge installer: downloads the right release binary from GitHub.
#
#   curl -fsSL https://raw.githubusercontent.com/L92-Labs/mcpbridge/main/install.sh | sh
#
# Env: MCPBRIDGE_VERSION (default: latest release), MCPBRIDGE_INSTALL_DIR
# (default: ~/.local/bin).
set -eu

REPO="L92-Labs/mcpbridge"
VERSION="${MCPBRIDGE_VERSION:-latest}"
INSTALL_DIR="${MCPBRIDGE_INSTALL_DIR:-$HOME/.local/bin}"

os=$(uname -s)
arch=$(uname -m)
case "$os" in
    Linux) os_part="unknown-linux-musl" ;;
    Darwin) os_part="apple-darwin" ;;
    *) echo "unsupported OS: $os" >&2; exit 1 ;;
esac
case "$arch" in
    x86_64|amd64) arch_part="x86_64" ;;
    aarch64|arm64) arch_part="aarch64" ;;
    *) echo "unsupported arch: $arch" >&2; exit 1 ;;
esac
TARGET="${arch_part}-${os_part}"

if [ "$VERSION" = "latest" ]; then
    URL="https://github.com/${REPO}/releases/latest/download/mcpbridge-${TARGET}.tar.gz"
else
    URL="https://github.com/${REPO}/releases/download/${VERSION}/mcpbridge-${TARGET}.tar.gz"
fi

TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
echo "Downloading mcpbridge ${VERSION} for ${TARGET}..."
curl -fsSL "$URL" -o "$TMP/mcpbridge.tar.gz"

# Verify the archive before extracting it.
curl -fsSL "$(dirname "$URL")/SHA256SUMS" -o "$TMP/SHA256SUMS"
want=$(awk -v archive="mcpbridge-${TARGET}.tar.gz" '$2 == archive { print $1 }' "$TMP/SHA256SUMS")
[ -n "$want" ] || { echo "missing checksum for ${TARGET}" >&2; exit 1; }
if command -v sha256sum >/dev/null 2>&1; then
    got=$(sha256sum "$TMP/mcpbridge.tar.gz")
else
    got=$(shasum -a 256 "$TMP/mcpbridge.tar.gz")
fi
[ "${got%% *}" = "$want" ] || { echo "checksum mismatch!" >&2; exit 1; }
echo "checksum OK"

mkdir -p "$INSTALL_DIR"
tar xzf "$TMP/mcpbridge.tar.gz" -C "$TMP"
mv "$TMP/mcpbridge" "$INSTALL_DIR/mcpbridge"
chmod +x "$INSTALL_DIR/mcpbridge"
echo "Installed to $INSTALL_DIR/mcpbridge"
case ":$PATH:" in
    *":$INSTALL_DIR:"*) ;;
    *) echo "NOTE: $INSTALL_DIR is not in your PATH" ;;
esac
"$INSTALL_DIR/mcpbridge" --version
