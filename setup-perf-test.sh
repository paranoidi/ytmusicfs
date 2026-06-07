#!/bin/bash
# Rebuild the app, force-clean stale mount + cache, then mount fresh
# for a clean performance test of the first ls after initialization.
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
MOUNT_POINT="${1:-$HOME/Music/yt}"
BROWSER="${2:-firefox}"

echo "=== Rebuilding ==="
cd "$PROJECT_DIR"
uv tool install --force --reinstall . 2>&1 | tail -1

echo ""
echo "=== Cleaning up ==="

# Kill any stale FUSE mount that ytmusicfs unmount can't see.
if mount | grep -qF "$MOUNT_POINT"; then
    echo "Stale mount detected at $MOUNT_POINT — force-unmounting..."
    fusermount -uz "$MOUNT_POINT"
    sleep 0.5
fi

# Also try the app-level unmount in case the process is still alive.
ytmusicfs unmount 2>/dev/null || true

# Clear persistent cache.
echo "Removing cache directory..."
rm -rf ~/.cache/ytmusicfs

echo "=== Mounting fresh with debug logging ==="
ytmusicfs mount --mount-point "$MOUNT_POINT" --browser "$BROWSER" --debug

echo "=== Ready ==="
echo "Find any slow getattr/readdir logs via:"
echo "  ytmusicfs logs --tail 200 | grep -E 'getattr.*took|readdir.*took|hot cache'"
