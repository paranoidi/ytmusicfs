#!/usr/bin/env python3
"""Debug: what happens when mkdir is called from mount root."""

import errno
from unittest.mock import MagicMock, patch

from ytmusicfs.filesystem import YouTubeMusicFS


def test_mkdir_from_root():
    """Simulate user running `mkdir "Daft Punk"` from mount root."""
    # Create minimal fs with mocks
    with (
        patch("ytmusicfs.filesystem.ThreadManager") as tm,
        patch("ytmusicfs.filesystem.YTDLPUtils"),
        patch("ytmusicfs.filesystem.YTMusicAuthAdapter"),
        patch("ytmusicfs.filesystem.YouTubeMusicClient") as mc,
        patch("ytmusicfs.filesystem.TrackProcessor"),
        patch("ytmusicfs.filesystem.CacheManager") as cache,
        patch("ytmusicfs.filesystem.ContentFetcher") as fetcher,
        patch("ytmusicfs.filesystem.PathRouter"),
        patch("ytmusicfs.filesystem.FileHandler"),
        patch("ytmusicfs.filesystem.MetadataManager"),
    ):
        fs = YouTubeMusicFS(cache_dir="/tmp/cache_test", browser="brave")
        fs.cache = cache.return_value
        fs.client = mc.return_value
        fs.fetcher = fetcher.return_value
        fs.logger = __import__("logging").getLogger("test")

        # Test: mkdir from root
        path = "/Daft Punk"
        print(f"\n--- mkdir('{path}') ---")
        parts = path.strip("/").split("/")
        print(f"  parts: {parts}")
        print(f"  len(parts): {len(parts)}")

        try:
            fs.mkdir(path, 0o755)
        except OSError as e:
            print(
                f"  OSError: errno={e.errno} ({errno.errorcode.get(e.errno, '?')}), msg={e}"
            )
        except Exception as e:
            print(f"  Exception: {type(e).__name__}: {e}")

        # Test: mkdir with playlists prefix
        path = "/playlists/Daft Punk"
        print(f"\n--- mkdir('{path}') ---")
        parts = path.strip("/").split("/")
        print(f"  parts: {parts}")
        print(f"  len(parts): {len(parts)}")

        try:
            fs.mkdir(path, 0o755)
        except OSError as e:
            print(
                f"  OSError: errno={e.errno} ({errno.errorcode.get(e.errno, '?')}), msg={e}"
            )
        except Exception as e:
            print(f"  Exception: {type(e).__name__}: {e}")


if __name__ == "__main__":
    test_mkdir_from_root()
