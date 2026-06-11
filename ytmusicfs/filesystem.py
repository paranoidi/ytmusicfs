#!/usr/bin/env python3

import errno
import json
import logging
import os
import stat
import threading
import time
import traceback
from collections import deque
from contextlib import suppress
from pathlib import Path
from typing import Any

from fuse import FUSE, FuseOSError, Operations

from ytmusicfs import __version__
from ytmusicfs.auth_adapter import YTMusicAuthAdapter
from ytmusicfs.cache import CacheManager
from ytmusicfs.client import YouTubeMusicClient
from ytmusicfs.content_fetcher import ContentFetcher
from ytmusicfs.file_handler import FileHandler
from ytmusicfs.metadata import MetadataManager
from ytmusicfs.path_router import PathRouter
from ytmusicfs.processor import TrackProcessor
from ytmusicfs.repair import LikedSongsRepairer
from ytmusicfs.thread_manager import ThreadManager
from ytmusicfs.yt_dlp_utils import YTDLPUtils

FUSE_ATTR_TIMEOUT = 5
FUSE_ENTRY_TIMEOUT = 1
FUSE_NEGATIVE_TIMEOUT = 0


class YouTubeMusicFS(Operations):
    """YouTube Music FUSE filesystem implementation."""

    METADATA_DIR = "/.ytmusicfs"
    STATUS_FILE = "/.ytmusicfs/status.json"
    MIN_AUDIO_SIZE = 1024 * 1024
    ESTIMATED_BYTES_PER_SECOND = 16 * 1024
    FUSE_ATTR_TIMEOUT = FUSE_ATTR_TIMEOUT
    FUSE_ENTRY_TIMEOUT = FUSE_ENTRY_TIMEOUT
    FUSE_NEGATIVE_TIMEOUT = FUSE_NEGATIVE_TIMEOUT
    PRECACHE_TRACKS_PER_DIRECTORY = 8
    PRECACHE_MAX_QUEUE_DEPTH = 64
    PRECACHE_IDLE_SECONDS = 2.0
    PLAYLIST_PREFETCH_IDLE_SECONDS = 8.0
    PLAYLIST_PREFETCH_BACKOFF_SECONDS = 5
    MIN_API_INTERVAL = 0.75  # Seconds between consecutive YouTube API calls to avoid throttling
    REMOVE_RETRY_BACKOFF = [1.0, 2.0, 4.0]  # Retry delays for remove_playlist_items (seconds)

    def __init__(
        self,
        cache_dir: str | None = None,
        browser: str = "",
    ):
        """Initialize the FUSE filesystem with YouTube Music API.

        Args:
            cache_dir: Directory for persistent cache (optional)
            browser: Browser to use for cookies (e.g., 'chrome', 'firefox', 'brave')
        """
        # Get or create the logger
        self.logger = logging.getLogger("YTMusicFS")

        # Initialize the ThreadManager first
        self.thread_manager = ThreadManager(logger=self.logger)
        self.logger.info("ThreadManager initialized")

        # Initialize YTDLPUtils with the ThreadManager
        self.yt_dlp_utils = YTDLPUtils(
            thread_manager=self.thread_manager, logger=self.logger
        )
        self.logger.debug("YTDLPUtils initialized with ThreadManager")

        # Initialize the authentication adapter first
        auth_adapter = YTMusicAuthAdapter(
            browser=browser,
            yt_dlp_utils=self.yt_dlp_utils,
            logger=self.logger,
        )

        # Initialize the client component with the authentication adapter
        self.client = YouTubeMusicClient(
            auth_adapter=auth_adapter,
            logger=self.logger,
        )

        # Store the adapter reference for downstream consumers/tests
        self.auth_adapter = auth_adapter
        # Backwards compatibility with older attribute name used in tests
        self.oauth_adapter = auth_adapter

        # Initialize the cache component
        self.cache = CacheManager(
            thread_manager=self.thread_manager,
            cache_dir=cache_dir,
            logger=self.logger,
        )

        # Initialize the track processor component with cache access
        self.processor = TrackProcessor(logger=self.logger, cache_manager=self.cache)

        # Initialize the content fetcher component
        self.fetcher = ContentFetcher(
            client=self.client,
            processor=self.processor,
            cache=self.cache,
            logger=self.logger,
            yt_dlp_utils=self.yt_dlp_utils,
            browser=browser,
        )

        # Set the callback for caching directory listings with attributes
        self.fetcher.cache_directory_callback = self._cache_directory_listing_with_attrs

        # Initialize the path router
        self.router = PathRouter()

        # Set the content fetcher in the router
        self.router.set_fetcher(self.fetcher)

        # Also explicitly set the cache manager
        self.router.set_cache(self.cache)

        # Initialize the metadata manager
        self.metadata_manager = MetadataManager(
            cache=self.cache,
            logger=self.logger,
            thread_manager=self.thread_manager,
            content_fetcher=self.fetcher,
        )

        # Store parameters for future reference
        self.request_cooldown = 1.0  # Default to 1 second cooldown
        self.last_api_call_time = 0.0  # Timestamp of last YouTube API call for throttling

        # Debounce mechanism for repeated requests - use ThreadManager for locks
        self.last_access_time = {}  # {operation_path: last_access_time}
        self.last_access_lock = self.thread_manager.create_lock()
        self.last_access_results = {}  # {operation_path: cached_result}
        self.read_error_log_times = {}
        self.read_error_log_cooldown = 60.0
        self.hot_metadata_lock = self.thread_manager.create_lock()
        self.hot_attrs_by_path: dict[str, dict[str, Any]] = {}
        self.hot_video_ids_by_path: dict[str, str] = {}
        self.hot_dir_entries: dict[str, list[str]] = {}
        self.precache_lock = self.thread_manager.create_lock()
        self.precache_queue: deque[tuple[str, str]] = deque()
        self.precache_queued_paths: set[str] = set()
        self.precache_worker_running = False
        self.stats_lock = self.thread_manager.create_lock()
        self.stats = {
            "open": 0,
            "read": 0,
            "getattr": 0,
            "readdir": 0,
            "getattr_hot_hits": 0,
            "getattr_fallbacks": 0,
            "readdir_hot_hits": 0,
            "readdir_fallbacks": 0,
            "video_id_hot_hits": 0,
            "video_id_fallbacks": 0,
            "getattr_total_ms": 0,
            "readdir_total_ms": 0,
            "read_total_ms": 0,
            "stream_extractions": 0,
            "probe_eof_skips": 0,
            "range_416_eof": 0,
            "background_downloads": 0,
            "progressive_cache_writes": 0,
            "range_cache_hits": 0,
            "range_cache_writes": 0,
            "unavailable_cache_hits": 0,
            "precache_queued": 0,
            "precache_started": 0,
            "precache_completed": 0,
            "precache_skipped": 0,
            "precache_failed": 0,
        }
        self.last_fs_activity = time.time()
        self.refresh_state_lock = self.thread_manager.create_lock()
        self.refresh_state = {
            "running": False,
            "phase": "idle",
            "last_started": None,
            "last_finished": None,
            "last_result": None,
            "backoffs": 0,
            "playlist_prefetch": {
                "queued": 0,
                "completed": 0,
                "skipped": 0,
                "failed": 0,
                "current": None,
            },
        }

        # Store the browser parameter
        self.browser = browser

        # Initialize the file handler component
        self.file_handler = FileHandler(
            thread_manager=self.thread_manager,
            cache_dir=self.cache.cache_dir,
            cache=self.cache,
            logger=self.logger,
            update_file_size_callback=self._update_file_size,
            yt_dlp_utils=self.yt_dlp_utils,
            browser=self.browser,
            record_stat_callback=self._record_stat,
            get_file_size_callback=self._get_advertised_file_size,
            on_stream_unavailable=self._auto_repair_on_stream_unavailable,
        )

        # Register exact path handlers
        self.router.register(
            "/",
            lambda: [
                ".",
                "..",
                "playlists",
                "liked_songs",
                "albums",
            ],
        )

        # Use the unified playlist handling for all playlist types
        self.router.register(
            "/playlists",
            lambda: self.fetcher.readdir_playlist_by_type("playlist", "/playlists"),
        )
        self.router.register(
            "/liked_songs",
            lambda: self.fetcher.readdir_playlist_by_type(
                "liked_songs", "/liked_songs"
            ),
        )
        self.router.register(
            "/albums",
            lambda: self.fetcher.readdir_playlist_by_type("album", "/albums"),
        )

        # Register dynamic handlers with wildcard capture
        # Use a unified approach for content fetching since all are just different playlist types
        self.router.register_dynamic(
            "/playlists/*",
            lambda path, playlist_name: [
                ".",
                "..",
                *self.fetcher.fetch_playlist_content(
                    self._get_playlist_id_from_name(playlist_name, "playlist"),
                    path,
                ),
            ],
        )
        self.router.register_dynamic(
            "/albums/*",
            lambda path, album_name: [
                ".",
                "..",
                *self.fetcher.fetch_playlist_content(
                    self._get_playlist_id_from_name(album_name, "album"),
                    path,
                ),
            ],
        )

        # Initialize path validation with common static paths
        self.cache.mark_valid("/", is_directory=True)
        self.cache.mark_valid("/playlists", is_directory=True)
        self.cache.mark_valid("/liked_songs", is_directory=True)
        self.cache.mark_valid("/albums", is_directory=True)
        self._prime_hot_metadata_from_cache()

        self.logger.info("YTMusicFS initialized successfully")
        self.logger.debug(
            f"Using browser: {browser}, cache_dir: {self.cache.cache_dir}"
        )

    def _cache_directory_listing_with_attrs(
        self, dir_path: str, processed_tracks: list[dict[str, Any]]
    ) -> None:
        """Cache directory listing with file attributes for efficient getattr lookups.

        Args:
            dir_path: Directory path
            processed_tracks: List of processed track data with filename and metadata
        """
        now = time.time()
        listing_with_attrs = {}
        valid_filenames = set()
        unavailable_ids = self.cache.get_unavailable_video_ids()

        for track in processed_tracks:
            video_id = track.get("videoId")
            if video_id and video_id in unavailable_ids:
                continue

            filename = track.get("filename")
            if not filename:
                self.logger.warning(
                    f"Track missing filename in processed_tracks: {track}"
                )
                continue

            valid_filenames.add(filename)

            # Check if this is explicitly a directory
            is_directory = track.get("is_directory", False)
            if is_directory:
                attrs = {
                    "st_mode": stat.S_IFDIR | 0o755,
                    "st_atime": now,
                    "st_ctime": now,
                    "st_mtime": now,
                    "st_nlink": 2,
                    "st_size": 0,
                }
            else:
                attrs = {
                    "st_mode": stat.S_IFREG | 0o644,
                    "st_atime": now,
                    "st_ctime": now,
                    "st_mtime": now,
                    "st_nlink": 1,
                }
                attrs["st_size"] = self._audio_size_for_path(
                    f"{dir_path}/{filename}",
                    track.get("duration_seconds"),
                )

            # Preserve important metadata fields from the original track
            for key, value in track.items():
                if key in ["browseId", "channelId", "id", "playlistId", "videoId"]:
                    attrs[key] = value

            listing_with_attrs[filename] = attrs

        # Publish the in-memory snapshot before slower persistent cache writes.
        self._update_hot_metadata(dir_path, listing_with_attrs)

        # Cache the directory listing with attributes. This also persists child
        # path validity in a single batch, avoiding per-track SQLite writes.
        self.cache.set_directory_listing_with_attrs(dir_path, listing_with_attrs)
        # Also cache the filenames separately for backward compatibility
        self.cache.set(f"valid_files:{dir_path}", list(valid_filenames))
        # Mark this directory as valid
        self.cache.mark_valid(dir_path, is_directory=True)

    def _update_hot_metadata(
        self, dir_path: str, listing_with_attrs: dict[str, dict[str, Any]]
    ) -> None:
        entries: list[str] = []
        attrs_by_path: dict[str, dict[str, Any]] = {}
        video_ids_by_path: dict[str, str] = {}
        for filename, attrs in listing_with_attrs.items():
            if filename in (".", ".."):
                continue
            full_path = f"{dir_path}/{filename}"
            attrs_copy = dict(attrs)
            entries.append(filename)
            attrs_by_path[full_path] = attrs_copy
            video_id = attrs_copy.get("videoId")
            if isinstance(video_id, str) and video_id:
                video_ids_by_path[full_path] = video_id

        with self.hot_metadata_lock:
            self.hot_dir_entries[dir_path] = entries
            self.hot_attrs_by_path.update(attrs_by_path)
            self.hot_video_ids_by_path.update(video_ids_by_path)

    def _get_hot_readdir(self, path: str) -> list[str] | None:
        with self.hot_metadata_lock:
            entries = self.hot_dir_entries.get(path)
            if entries is None:
                return None
            attrs = {
                name: self.hot_attrs_by_path.get(f"{path}/{name}", {})
                for name in entries
            }
        unavailable_ids = self.cache.get_unavailable_video_ids()
        visible = [
            name
            for name in entries
            if not attrs[name].get("videoId")
            or attrs[name].get("videoId") not in unavailable_ids
        ]
        return [".", "..", *visible]

    def _get_hot_attrs(self, path: str) -> dict[str, Any] | None:
        with self.hot_metadata_lock:
            attrs = self.hot_attrs_by_path.get(path)
            return dict(attrs) if attrs else None

    def _get_hot_video_id(self, path: str) -> str | None:
        with self.hot_metadata_lock:
            return self.hot_video_ids_by_path.get(path)

    def _resolve_video_id(self, path: str) -> str:
        video_id = self._get_hot_video_id(path)
        if video_id:
            self._record_stat("video_id_hot_hits")
            return video_id
        self._record_stat("video_id_fallbacks")
        return self.metadata_manager.get_video_id(path)

    def _schedule_precache_for_entries(self, dir_path: str, entries: list[str]) -> None:
        candidates: list[tuple[str, str]] = []
        unavailable_ids = self.cache.get_unavailable_video_ids()
        for name in entries:
            if name in (".", "..") or not name.endswith(".m4a"):
                continue
            path = f"{dir_path}/{name}"
            video_id = self._get_hot_video_id(path)
            if not video_id or video_id in unavailable_ids:
                continue
            candidates.append((path, video_id))
            if len(candidates) >= self.PRECACHE_TRACKS_PER_DIRECTORY:
                break
        if not candidates:
            return

        start_worker = False
        with self.precache_lock:
            queue_headroom = self.PRECACHE_MAX_QUEUE_DEPTH - len(self.precache_queue)
            for path, video_id in candidates[:queue_headroom]:
                if path in self.precache_queued_paths:
                    continue
                self.precache_queue.append((path, video_id))
                self.precache_queued_paths.add(path)
                self._record_stat("precache_queued")
            if self.precache_queue and not self.precache_worker_running:
                self.precache_worker_running = True
                start_worker = True

        if start_worker:
            self.thread_manager.submit_task("io", self._run_precache_worker)

    def _run_precache_worker(self) -> None:
        try:
            while True:
                while time.time() - self.last_fs_activity < self.PRECACHE_IDLE_SECONDS:
                    time.sleep(0.25)

                with self.precache_lock:
                    if not self.precache_queue:
                        self.precache_worker_running = False
                        return
                    path, video_id = self.precache_queue.popleft()
                    self.precache_queued_paths.discard(path)

                if self.cache.is_track_unavailable(video_id):
                    self._record_stat("precache_skipped")
                    continue

                try:
                    self._record_stat("precache_started")
                    if self.file_handler.precache(path, video_id):
                        self._record_stat("precache_completed")
                    else:
                        self._record_stat("precache_skipped")
                except Exception as exc:
                    self._record_stat("precache_failed")
                    self.logger.debug("Pre-cache failed for %s: %s", path, exc)
        finally:
            with self.precache_lock:
                if self.precache_queue:
                    self.thread_manager.submit_task("io", self._run_precache_worker)
                else:
                    self.precache_worker_running = False

    def _clear_hot_metadata(self) -> None:
        with self.hot_metadata_lock:
            self.hot_attrs_by_path.clear()
            self.hot_video_ids_by_path.clear()
            self.hot_dir_entries.clear()

    def _invalidate_hot_paths(self, paths: list[str]) -> None:
        with self.hot_metadata_lock:
            for path in paths:
                self.hot_attrs_by_path.pop(path, None)
                self.hot_video_ids_by_path.pop(path, None)

    def _prime_hot_metadata_from_cache(self) -> None:
        for dir_path in ("/liked_songs", "/playlists", "/albums"):
            listing = self.cache.get_directory_listing_with_attrs(dir_path)
            if isinstance(listing, dict) and listing:
                self._update_hot_metadata(dir_path, listing)

    def readdir(self, path: str, fh: int | None = None) -> list[str]:
        """Read directory contents with optimized caching.

        Args:
            path: Directory path
            fh: File handle (unused)

        Returns:
            List of directory entries
        """
        self._record_stat("readdir")
        start_time = time.time()
        self.logger.debug(f"readdir: {path}")

        # Priority 1: Check fixed paths directly
        if path == "/":
            return [".", "..", "playlists", "liked_songs", "albums", ".ytmusicfs"]

        if path == self.METADATA_DIR:
            return [".", "..", "status.json"]

        hot_listing = self._get_hot_readdir(path)
        if hot_listing is not None:
            self._record_stat("readdir_hot_hits")
            self._record_elapsed("readdir_total_ms", start_time)
            self._schedule_precache_for_entries(path, hot_listing)
            return hot_listing

        if path in ["/playlists", "/albums", "/liked_songs"]:
            # Make a direct call to the appropriate content function
            if path == "/playlists":
                result = self.fetcher.readdir_playlist_by_type("playlist", "/playlists")
                self._schedule_precache_for_entries(path, result)
                return result
            if path == "/albums":
                result = self.fetcher.readdir_playlist_by_type("album", "/albums")
                self._schedule_precache_for_entries(path, result)
                return result
            if path == "/liked_songs":
                result = self.fetcher.readdir_playlist_by_type(
                    "liked_songs", "/liked_songs"
                )
                self._schedule_precache_for_entries(path, result)
                return result

        # Priority 2: Check if we have a cached directory listing
        cache_key = f"{path}_listing_with_attrs"
        directory_listing = self.cache.get(cache_key)
        if directory_listing:
            self._record_stat("readdir_fallbacks")
            self._update_hot_metadata(path, directory_listing)
            self._record_elapsed("readdir_total_ms", start_time)
            result = [".", "..", *self._filter_unavailable_listing(directory_listing)]
            self._schedule_precache_for_entries(path, result)
            return result

        # Priority 3: Check operation cooldown cache for very recent requests
        operation_key = f"readdir:{path}"
        current_time = time.time()

        with self.last_access_lock:
            last_time = self.last_access_time.get(operation_key, 0)
            if (
                current_time - last_time < self.request_cooldown
                and operation_key in self.last_access_results
            ):
                self.logger.debug(
                    f"Using cached result for {operation_key} (within cooldown: {current_time - last_time:.3f}s)"
                )
                return self.last_access_results[operation_key]

            # Update the last access time for this operation
            self.last_access_time[operation_key] = current_time

        # Priority 4: Check entry type and validity
        entry_type = self.cache.get_entry_type(path)
        self.logger.debug(f"Entry type for {path}: {entry_type}")

        # If it's a file, return empty dir
        if entry_type == "file":
            self.logger.debug(f"Path is a file, not a directory: {path}")
            result = [".", ".."]
            with self.last_access_lock:
                self.last_access_results[operation_key] = result
            return result

        # Ignore hidden paths
        if any(part.startswith(".") for part in path.split("/") if part):
            self.logger.debug(f"Ignoring hidden path: {path}")
            result = [".", ".."]
            with self.last_access_lock:
                self.last_access_results[operation_key] = result
            return result

        # Priority 5: Use the router
        try:
            # VALIDATION: Use router's validation logic to reject invalid paths
            if not self.router.validate_path(path):
                self.logger.debug(f"Rejecting invalid path in readdir: {path}")
                result = [".", ".."]
                with self.last_access_lock:
                    self.last_access_results[operation_key] = result
                return result

            # Delegate directory listing to the router
            self.logger.debug(f"Routing path: {path}")
            try:
                result = self.router.route(path)
                self.logger.debug(f"Router returned {len(result)} entries for {path}")
            except Exception as router_error:
                self.logger.error(f"Router error for {path}: {router_error}")
                self.logger.error(traceback.format_exc())
                result = [".", ".."]
                with self.last_access_lock:
                    self.last_access_results[operation_key] = result
                return result

            # Mark this as a valid directory and cache all files for future validation
            if path != "/" and len(result) > 2:  # More than just "." and ".."
                # Mark the directory as valid in the cache
                self.cache.mark_valid(path, is_directory=True)

                # Cache valid filenames for simpler lookups
                filenames = [entry for entry in result if entry not in [".", ".."]]
                self.cache.set(f"valid_files:{path}", filenames)

                # Use batch caching for better performance
                batch_entries = {}
                for filename in filenames:
                    file_path = f"{path}/{filename}"
                    batch_entries[f"path_valid:{file_path}"] = True

                # Submit batch update in one operation if there are entries
                if batch_entries:
                    # Store batch of path validations at once
                    self.thread_manager.submit_task(
                        "io", self.cache.set_batch, batch_entries
                    )

            # Cache this result for the cooldown period
            with self.last_access_lock:
                self.last_access_results[operation_key] = result

            self._schedule_precache_for_entries(path, result)
            return result
        except Exception as e:
            self.logger.error(f"Error in readdir for {path}: {e}")
            self.logger.error(traceback.format_exc())
            result = [".", ".."]
            with self.last_access_lock:
                self.last_access_results[operation_key] = result
            return result

    def _get_video_id(self, path: str) -> str:
        """Get the video ID for a file using MetadataManager.

        Args:
            path: The path to get the video ID for

        Returns:
            Video ID for the file

        Raises:
            OSError: If the video ID could not be found
        """
        return self._resolve_video_id(path)

    def getattr(self, path: str, fh: int | None = None) -> dict[str, Any]:
        """Get file attributes with optimized caching.

        Args:
            path: File path
            fh: File handle (unused)

        Returns:
            File attributes
        """
        if path != self.STATUS_FILE:
            self._record_stat("getattr")
        # Start timing for performance analysis
        start_time = time.time()
        operation_key = f"getattr:{path}"

        # Add default values
        attrs = {
            "st_uid": os.getuid(),
            "st_gid": os.getgid(),
            "st_atime": time.time(),
            "st_mtime": time.time(),
            "st_ctime": time.time(),
        }

        audio_video_id = None
        if path.endswith(".m4a"):
            if self.cache.is_path_unavailable(path):
                raise FuseOSError(errno.ENOENT)
            with suppress(OSError):
                audio_video_id = self._resolve_video_id(path)
            if audio_video_id and self.cache.is_track_unavailable(audio_video_id):
                raise FuseOSError(errno.ENOENT)

        # CHECK COOLDOWN CACHE FIRST for frequent requests
        current_time = time.time()
        with self.last_access_lock:
            last_time = self.last_access_time.get(operation_key, 0)
            if (
                current_time - last_time < self.request_cooldown
                and operation_key in self.last_access_results
            ):
                self.logger.debug(
                    f"Using cached result for {operation_key} (within cooldown: {current_time - last_time:.3f}s)"
                )
                return self.last_access_results[operation_key]

            # Update the last access time for this operation
            self.last_access_time[operation_key] = current_time

        # CASE 1: Root directory
        if path == "/":
            attrs.update(
                {
                    "st_mode": stat.S_IFDIR | 0o555,
                    "st_nlink": 2,
                    "st_size": 4096,
                }
            )
            self.cache.mark_valid(path, is_directory=True)
            with self.last_access_lock:
                self.last_access_results[operation_key] = attrs
            return attrs

        if path == self.METADATA_DIR:
            attrs.update(
                {
                    "st_mode": stat.S_IFDIR | 0o555,
                    "st_nlink": 2,
                    "st_size": 4096,
                }
            )
            with self.last_access_lock:
                self.last_access_results[operation_key] = attrs
            return attrs

        if path == self.STATUS_FILE:
            status = self._get_status_json()
            attrs.update(
                {
                    "st_mode": stat.S_IFREG | 0o444,
                    "st_nlink": 1,
                    "st_size": len(status),
                }
            )
            with self.last_access_lock:
                self.last_access_results[operation_key] = attrs
            return attrs

        # CASE 2: Top-level directories
        if path in ["/playlists", "/albums", "/liked_songs"]:
            attrs.update(
                {
                    "st_mode": stat.S_IFDIR | 0o555,
                    "st_nlink": 2,
                    "st_size": 4096,
                }
            )
            self.cache.mark_valid(path, is_directory=True)
            with self.last_access_lock:
                self.last_access_results[operation_key] = attrs
            return attrs

        # CASE 3: Check cache directly - fastest path
        hot_attrs = self._get_hot_attrs(path)
        if hot_attrs:
            self._apply_real_audio_size(path, hot_attrs)
            self._record_stat("getattr_hot_hits")
            with self.last_access_lock:
                self.last_access_results[operation_key] = hot_attrs
            self._record_elapsed("getattr_total_ms", start_time)
            return hot_attrs

        # Validate cached attrs for playlist/album paths against the registry.
        # The persistent cache can contain stale entries from sessions where
        # a playlist was created but later deleted, or from buggy code that
        # left entries in the SQLite cache.  If the registry disagrees with
        # the cache, ignore the cache and fall through to CASE 4.
        _registry_listing = None
        if path.count("/") == 2 and path.split("/")[1] in ("playlists", "albums"):
            _parts = path.split("/")
            _cat = "playlist" if _parts[1] == "playlists" else "album"
            if self.fetcher.get_playlist_id_from_name(_parts[2], _cat) is not None:
                _registry_listing = self.cache.get_file_attrs_from_parent_dir(path)
        else:
            _registry_listing = self.cache.get_file_attrs_from_parent_dir(path)
        cached_attrs = _registry_listing
        if cached_attrs:
            self._apply_real_audio_size(path, cached_attrs)
            self._record_stat("getattr_fallbacks")
            with self.last_access_lock:
                self.last_access_results[operation_key] = cached_attrs
            processing_time = time.time() - start_time
            if processing_time > 0.1:
                self.logger.info(
                    f"getattr for {path} took {processing_time:.3f}s (from cache)"
                )
            self._record_elapsed("getattr_total_ms", start_time)
            return cached_attrs

        # CASE 4: File in a playlist - try to get from playlist registry
        if path.count("/") == 2:  # /category/item format
            parts = path.split("/")
            category = parts[1]

            # VALIDATION: First check if this is a valid path
            if not self.router.validate_path(path):
                self.logger.debug(f"Rejecting invalid level 2 path in getattr: {path}")
                raise FuseOSError(errno.ENOENT)

            if category in ["playlists", "albums"]:
                # Verify the playlist/album actually exists in the registry.
                # If not, return ENOENT so FUSE doesn't think it exists
                # (which would cause mkdir to fail with EEXIST for new names).
                type_filter = "playlist" if category == "playlists" else "album"
                exists = self.fetcher.get_playlist_id_from_name(parts[2], type_filter)
                if exists is None:
                    self.logger.debug(
                        f"Rejecting non-existent {type_filter} in getattr: {path}"
                    )
                    raise FuseOSError(errno.ENOENT)

                attrs.update(
                    {
                        "st_mode": stat.S_IFDIR | 0o555,
                        "st_nlink": 2,
                        "st_size": 4096,
                        "entry_timeout": 0,
                    }
                )

                with self.last_access_lock:
                    self.last_access_results[operation_key] = attrs
                processing_time = time.time() - start_time
                if processing_time > 0.1:
                    self.logger.info(
                        f"getattr for {path} took {processing_time:.3f}s (playlist/album dir)"
                    )
                return attrs

        # CASE 5: Use the router to validate - fallback approach
        try:
            if not self.router.validate_path(path):
                self.logger.debug(f"Path not valid: {path}")
                raise FuseOSError(errno.ENOENT)

            # For normal files, we need to set appropriate metadata
            if path.endswith(".m4a"):
                # Audio files
                video_id = audio_video_id or self._get_video_id(path)
                duration = self.cache.get_duration(video_id) if video_id else None
                size = self._audio_size_for_path(path, duration, video_id)

                # Set file mode and type
                mode = stat.S_IFREG | 0o444  # Regular file, read-only

                attrs.update(
                    {
                        "st_mode": mode,
                        "st_nlink": 1,
                        "st_size": size,
                    }
                )

                # Mark this as a valid file path
                self.cache.mark_valid(path, is_directory=False)
            else:
                # Assume directory as default for non-media files
                attrs.update(
                    {
                        "st_mode": stat.S_IFDIR | 0o555,
                        "st_nlink": 2,
                        "st_size": 4096,
                    }
                )
                self.cache.mark_valid(path, is_directory=True)

            # Cache the result for future access
            self.cache.update_file_attrs_in_parent_dir(path, attrs)

            with self.last_access_lock:
                self.last_access_results[operation_key] = attrs

            # Log slow getattr operations
            processing_time = time.time() - start_time
            if processing_time > 0.1:
                self.logger.info(
                    f"getattr for {path} took {processing_time:.3f}s (from router)"
                )

            return attrs
        except Exception as e:
            if isinstance(e, FuseOSError) and getattr(e, "errno", None) == errno.ENOENT:
                self.logger.debug(f"getattr miss for {path}: {e}")
                raise
            self.logger.error(f"Error in getattr for {path}: {e}")
            self.logger.error(traceback.format_exc())
            raise FuseOSError(errno.ENOENT) from e

    def open(self, path: str, flags: int) -> int:
        """Open file and return file handle.

        Args:
            path: File path
            flags: Open flags

        Returns:
            File handle
        """
        try:
            self.logger.debug(f"open: {path} (flags={flags})")

            if path == self.STATUS_FILE:
                return 0
            self._record_stat("open")

            if path.endswith(".m4a") and self.cache.is_path_unavailable(path):
                raise FuseOSError(errno.ENOENT)

            hot_video_id = self._get_hot_video_id(path)
            if hot_video_id:
                self._record_stat("video_id_hot_hits")
                if self.cache.is_track_unavailable(hot_video_id):
                    raise FuseOSError(errno.ENOENT)
                return self.file_handler.open(path, hot_video_id)

            # Check entry type from cache
            entry_type = self.cache.get_entry_type(path)

            # If it's a directory, raise error
            if entry_type == "directory":
                self.logger.debug(f"Cannot open directory as file: {path}")
                raise FuseOSError(errno.EISDIR)

            # If the path is not valid, raise error
            if entry_type is None and not self.router.validate_path(path):
                self.logger.debug(f"Invalid path in open: {path}")
                raise FuseOSError(errno.ENOENT)

            # Mark this path as valid in the cache
            self.cache.mark_valid(path, is_directory=False)

            # Extract the video ID from the path
            try:
                video_id = self._get_video_id(path)
                if not video_id:
                    self.logger.error(f"Could not extract video ID from path: {path}")
                    raise FuseOSError(errno.ENOENT)
            except Exception as e:
                self.logger.error(f"Error extracting video ID for {path}: {e}")
                raise FuseOSError(errno.ENOENT) from e

            # Delegate to file handler
            return self.file_handler.open(path, video_id)

        except Exception as e:
            if isinstance(e, FuseOSError):
                raise
            self.logger.error(f"Error in open for {path}: {e}")
            self.logger.error(traceback.format_exc())
            raise FuseOSError(errno.ENOENT) from e

    def read(self, path: str, size: int, offset: int, fh: int) -> bytes:
        """Read data from file.

        Args:
            path: File path
            size: Number of bytes to read
            offset: Offset to start reading from
            fh: File handle

        Returns:
            Bytes read from file
        """
        try:
            self.logger.debug(f"read: {path} (size={size}, offset={offset}, fh={fh})")

            if path == self.STATUS_FILE:
                data = self._get_status_json()
                return data[offset : offset + size]
            self._record_stat("read")

            # Delegate to file handler
            start_time = time.time()
            try:
                return self.file_handler.read(path, size, offset, fh)
            finally:
                self._record_elapsed("read_total_ms", start_time)

        except Exception as e:
            if isinstance(e, FuseOSError):
                raise
            if isinstance(e, OSError):
                error_code = e.errno or errno.EIO
                self._log_read_failure(path, e)
                raise FuseOSError(error_code) from e
            self.logger.error(f"Error reading {path}: {e}")
            self.logger.error(traceback.format_exc())
            raise FuseOSError(errno.EIO) from e

    def _filter_unavailable_listing(
        self, listing: dict[str, dict[str, Any]]
    ) -> dict[str, dict[str, Any]]:
        unavailable_ids = self.cache.get_unavailable_video_ids()
        return {
            filename: attrs
            for filename, attrs in listing.items()
            if not attrs.get("videoId") or attrs["videoId"] not in unavailable_ids
        }

    def _log_read_failure(self, path: str, error: OSError) -> None:
        now = time.time()
        last_logged = self.read_error_log_times.get(path, 0)
        if now - last_logged < self.read_error_log_cooldown:
            return
        self.read_error_log_times[path] = now
        self.logger.warning(f"Read failed for {path}: {error}")

    def _get_status_json(self) -> bytes:
        """Return lightweight filesystem status for mounted debug reads."""
        with self.stats_lock:
            stats = dict(self.stats)
        timings = {
            "getattr_avg_ms": self._average_ms(stats, "getattr_total_ms", "getattr"),
            "readdir_avg_ms": self._average_ms(stats, "readdir_total_ms", "readdir"),
            "read_avg_ms": self._average_ms(stats, "read_total_ms", "read"),
        }
        profiler = self._get_profiler_summary(stats, timings)
        with self.refresh_state_lock:
            refresh = dict(self.refresh_state)
        payload = {
            "version": __version__,
            "browser": self.browser,
            "cache_dir": str(self.cache.cache_dir),
            "generated_at": int(time.time()),
            "stats": stats,
            "timings": timings,
            "profiler": profiler,
            "refresh": refresh,
            "recent_handles": self.file_handler.get_recent_handles(),
        }
        return (json.dumps(payload, sort_keys=True) + "\n").encode("utf-8")

    def _get_profiler_summary(
        self, stats: dict[str, Any], timings: dict[str, float]
    ) -> dict[str, Any]:
        with self.precache_lock:
            precache_queue_depth = len(self.precache_queue)
            precache_active = self.precache_worker_running
        return {
            "getattr_hot_hit_rate": self._rate(
                stats.get("getattr_hot_hits", 0),
                stats.get("getattr_hot_hits", 0) + stats.get("getattr_fallbacks", 0),
            ),
            "readdir_hot_hit_rate": self._rate(
                stats.get("readdir_hot_hits", 0),
                stats.get("readdir_hot_hits", 0) + stats.get("readdir_fallbacks", 0),
            ),
            "video_id_hot_hit_rate": self._rate(
                stats.get("video_id_hot_hits", 0),
                stats.get("video_id_hot_hits", 0) + stats.get("video_id_fallbacks", 0),
            ),
            "stream_extractions": stats.get("stream_extractions", 0),
            "probe_eof_skips": stats.get("probe_eof_skips", 0),
            "range_416_eof": stats.get("range_416_eof", 0),
            "precache_queue_depth": precache_queue_depth,
            "precache_active": precache_active,
            "slowest_operation": max(timings, key=timings.get),
        }

    @staticmethod
    def _average_ms(stats: dict[str, Any], total_key: str, count_key: str) -> float:
        count = stats.get(count_key, 0)
        if not count:
            return 0.0
        return round(stats.get(total_key, 0.0) / count, 3)

    @staticmethod
    def _rate(numerator: Any, denominator: Any) -> float:
        if not denominator:
            return 0.0
        return round(float(numerator) / float(denominator), 3)

    def _record_stat(self, name: str) -> None:
        with self.stats_lock:
            self.stats[name] = self.stats.get(name, 0) + 1
            self.last_fs_activity = time.time()

    def _record_elapsed(self, name: str, start_time: float) -> None:
        elapsed_ms = (time.time() - start_time) * 1000
        with self.stats_lock:
            self.stats[name] = self.stats.get(name, 0.0) + elapsed_ms

    def _check_repair_notifications(self) -> None:
        """Check for repair triggers and apply cache invalidation."""
        try:
            # Check cache triggers first (clear takes priority)
            cache_action = self.cache.get_pending_cache_trigger()
            if cache_action:
                if cache_action == "clear":
                    self.cache.clear_all()
                else:
                    self.cache.clear_metadata()
                self._clear_hot_metadata()
                self.logger.info("Cache %s applied from trigger", cache_action)
                self.cache.clear_cache_trigger(cache_action)
                self.thread_manager.submit_task(
                    "api", self._automatic_refresh_after_mount
                )
                return

            # Check repair triggers
            trigger = self.cache.get_pending_repair_trigger()
            if trigger:
                repairs = trigger.get("repairs", [])
                if repairs:
                    self.cache.invalidate_repaired_paths(repairs)
                    self._invalidate_hot_paths(
                        [
                            str(repair.get("path"))
                            for repair in repairs
                            if repair.get("path")
                        ]
                    )
                self.cache.clear_repair_trigger()
        except Exception as exc:
            self.logger.warning("Failed to process repair triggers: %s", exc)

    def _auto_repair_on_stream_unavailable(
        self, video_id: str, path: str
    ) -> str | None:
        """Transparent local auto-repair for cached tracks with dead video IDs.

        Args:
            video_id: The unavailable YouTube video ID
            path: The filesystem path being played

        Returns:
            New video_id if a verified replacement was found, None otherwise.
        """
        if not path.startswith(("/liked_songs/", "/playlists/", "/albums/")):
            return None

        if self.cache.is_no_replacement(video_id):
            self.logger.debug("Auto-repair skipped for %s: known dead track", video_id)
            return None

        def _find_replacement() -> str | None:
            repairer = LikedSongsRepairer(
                client=self.client,
                cache=self.cache,
                processor=self.processor,
                yt_dlp_utils=self.yt_dlp_utils,
                browser=self.browser,
                sync_account=False,
                logger=self.logger,
            )
            unavailable = {"videoId": video_id, "path": path}
            repair = repairer._plan_one(unavailable)
            if repair:
                repairer._replace_cached_liked_track(
                    repair.old_video_id,
                    repair.path,
                    repair.old_track,
                    repair.replacement,
                )
                self.cache.clear_unavailable_track(repair.old_video_id, repair.path)
                self._replace_hot_video_id(repair.path, repair.new_video_id)
                self.cache.record_repair_trigger(
                    [
                        {
                            "old_video_id": repair.old_video_id,
                            "path": repair.path,
                            "new_video_id": repair.new_video_id,
                        }
                    ]
                )
                self.logger.info(
                    "Auto-repaired stream %s: %s -> %s",
                    path,
                    repair.old_video_id,
                    repair.new_video_id,
                )
                return repair.new_video_id
            return None

        future = self.thread_manager.submit_task("api", _find_replacement)
        try:
            return future.result(timeout=10.0)
        except TimeoutError:
            self.logger.warning("Auto-repair timed out for %s", path)
            return None

    def _replace_hot_video_id(self, path: str, video_id: str) -> None:
        with self.hot_metadata_lock:
            self.hot_video_ids_by_path[path] = video_id
            attrs = self.hot_attrs_by_path.get(path)
            if attrs:
                attrs["videoId"] = video_id

    def _automatic_refresh_after_mount(self) -> None:
        """Refresh large library data only after the mounted FS is idle."""
        self._set_refresh_state(
            running=False,
            phase="scheduled",
            last_result="waiting for idle filesystem",
        )
        if not self._sleep_refresh_delay(15):
            return

        while time.time() - self.last_fs_activity < 8:
            self._record_refresh_backoff()
            if not self._sleep_refresh_delay(5):
                return

        self._set_refresh_state(
            running=True,
            phase="liked_songs",
            last_started=int(time.time()),
            last_result=None,
        )
        try:
            self.fetcher.refresh_liked_songs_automatic()
        except Exception as exc:
            self.logger.warning("Automatic refresh failed: %s", exc)
            self._set_refresh_state(
                running=False,
                phase="idle",
                last_finished=int(time.time()),
                last_result=f"failed: {exc}",
            )
            return

        self._prefetch_playlist_album_contents()

        self._set_refresh_state(
            running=False,
            phase="idle",
            last_finished=int(time.time()),
            last_result="ok",
        )

    def _prefetch_playlist_album_contents(self) -> None:
        entries = [
            entry
            for entry in self.fetcher.PLAYLIST_REGISTRY
            if entry.get("type") in ("playlist", "album")
        ]
        self._set_playlist_prefetch_state(
            queued=len(entries),
            completed=0,
            skipped=0,
            failed=0,
            current=None,
        )
        if not entries:
            return

        self._set_refresh_state(phase="playlist_prefetch")
        for entry in entries:
            if self.thread_manager.is_shutdown():
                self._set_playlist_prefetch_state(current=None)
                self._set_refresh_state(last_result="cancelled during shutdown")
                return
            if not self._wait_for_playlist_prefetch_idle():
                return

            path = entry.get("path")
            playlist_id = entry.get("id")
            name = entry.get("name")
            if not isinstance(path, str) or not isinstance(playlist_id, str):
                self._increment_playlist_prefetch_state("skipped")
                continue
            if self.cache.get(f"{path}_processed"):
                self._increment_playlist_prefetch_state("skipped")
                continue

            self._set_playlist_prefetch_state(current=name or path)
            try:
                self.fetcher.fetch_playlist_content(
                    playlist_id,
                    path,
                    force_refresh=False,
                )
                self._increment_playlist_prefetch_state("completed")
            except Exception as exc:
                self._increment_playlist_prefetch_state("failed")
                self.logger.warning("Playlist prefetch failed for %s: %s", path, exc)
            finally:
                self._set_playlist_prefetch_state(current=None)

    def _wait_for_playlist_prefetch_idle(self) -> bool:
        while time.time() - self.last_fs_activity < self.PLAYLIST_PREFETCH_IDLE_SECONDS:
            self._record_refresh_backoff()
            if not self._sleep_refresh_delay(self.PLAYLIST_PREFETCH_BACKOFF_SECONDS):
                return False
        return True

    def _set_playlist_prefetch_state(self, **updates: object) -> None:
        with self.refresh_state_lock:
            state = dict(self.refresh_state.get("playlist_prefetch", {}))
            state.update(updates)
            self.refresh_state["playlist_prefetch"] = state

    def _increment_playlist_prefetch_state(self, key: str) -> None:
        with self.refresh_state_lock:
            state = dict(self.refresh_state.get("playlist_prefetch", {}))
            state[key] = int(state.get(key, 0)) + 1
            self.refresh_state["playlist_prefetch"] = state

    def _set_refresh_state(self, **updates: object) -> None:
        with self.refresh_state_lock:
            self.refresh_state.update(updates)

    def _record_refresh_backoff(self) -> None:
        with self.refresh_state_lock:
            self.refresh_state["backoffs"] = int(self.refresh_state["backoffs"]) + 1
            self.refresh_state["last_result"] = "backing off for filesystem activity"

    def _sleep_refresh_delay(self, seconds: int) -> bool:
        for _ in range(seconds):
            if self.thread_manager.is_shutdown():
                self._set_refresh_state(
                    running=False,
                    phase="idle",
                    last_result="cancelled during shutdown",
                )
                return False
            time.sleep(1)
        return True

    def _get_real_file_size(self, path: str, video_id: str | None = None) -> int | None:
        video_id = video_id or self._get_hot_video_id(path)
        if not video_id:
            with suppress(OSError):
                video_id = self.metadata_manager.get_video_id(path)
        if video_id:
            cached_audio_size = self._complete_cached_audio_size(video_id)
            if cached_audio_size is not None:
                return cached_audio_size

        cached_size = self.cache.get(f"filesize:{path}")
        if isinstance(cached_size, int):
            return cached_size
        return None

    def _apply_real_audio_size(self, path: str, attrs: dict[str, Any]) -> None:
        if not path.endswith(".m4a"):
            return
        real_size = self._get_real_file_size(path)
        if real_size is not None:
            attrs["st_size"] = real_size

    def _complete_cached_audio_size(self, video_id: str) -> int | None:
        cache_dir = Path(self.cache.cache_dir)
        audio_path = cache_dir / "audio" / f"{video_id}.m4a"
        status_path = cache_dir / "audio" / f"{video_id}.status"
        try:
            status = status_path.read_text().strip()
            if not status.startswith("complete:"):
                return None
            return audio_path.stat().st_size
        except OSError:
            return None

    def _get_advertised_file_size(self, path: str) -> int | None:
        real_size = self._get_real_file_size(path)
        if real_size is not None:
            return real_size
        cached_attrs = self.cache.get_file_attrs_from_parent_dir(path)
        if cached_attrs:
            size = cached_attrs.get("st_size")
            if isinstance(size, int):
                return size
        return None

    def _audio_size_for_path(
        self,
        path: str,
        duration_seconds: float | None = None,
        video_id: str | None = None,
    ) -> int:
        real_size = self._get_real_file_size(path, video_id)
        if real_size is not None:
            return real_size
        if duration_seconds:
            return max(
                int(duration_seconds * self.ESTIMATED_BYTES_PER_SECOND),
                self.MIN_AUDIO_SIZE,
            )
        return self.MIN_AUDIO_SIZE

    def release(self, path: str, fh: int) -> int:
        """Close the file.

        Args:
            path: File path
            fh: File handle

        Returns:
            0 on success
        """
        try:
            self.logger.debug(f"release: {path} (fh={fh})")

            # Delegate to file handler
            return self.file_handler.release(path, fh)

        except Exception as e:
            self.logger.error(f"Error releasing {path}: {e}")
            self.logger.error(traceback.format_exc())
            return 0  # Always return success for release

    def _update_file_size(self, path: str, size: int) -> None:
        """Update the cached file size for a path.

        Args:
            path: The file path
            size: The new file size
        """
        file_size_cache_key = f"filesize:{path}"
        self.cache.set(file_size_cache_key, size)

        # Also update the file attributes in the parent directory's cached listing
        attr = {
            "st_mode": stat.S_IFREG | 0o644,
            "st_atime": time.time(),
            "st_ctime": time.time(),
            "st_mtime": time.time(),
            "st_nlink": 1,
            "st_size": size,
        }
        self.cache.update_file_attrs_in_parent_dir(path, attr)
        with self.hot_metadata_lock:
            if path in self.hot_attrs_by_path:
                self.hot_attrs_by_path[path] = {
                    **self.hot_attrs_by_path[path],
                    **attr,
                }
        with self.last_access_lock:
            self.last_access_results.pop(f"getattr:{path}", None)

    def mkdir(self, path, mode):
        """Create a playlist (mkdir on /playlists/{name}).

        Args:
            path: The directory path for the new playlist.
            mode: Directory permissions (unused).

        Returns:
            0 on success.

        Raises:
            OSError: EPERM if path is not under /playlists/,
                     EIO if API call fails.
        """
        self.logger.debug(f"mkdir: {path}")

        parts = path.strip("/").split("/")
        if len(parts) != 2 or parts[0] != "playlists":
            self.logger.warning(f"mkdir not permitted for {path}")
            raise OSError(errno.EPERM, "Only /playlists/{name} can be created")

        playlist_name = parts[1]

        # Check if this playlist already exists in the registry
        if (
            self.fetcher.get_playlist_id_from_name(playlist_name, "playlist")
            is not None
        ):
            self.logger.warning(
                f"mkdir failed: playlist '{playlist_name}' already exists"
            )
            raise OSError(errno.EEXIST, "File exists")

        # Create via API — ytmusicapi returns the playlist ID as a string
        try:
            playlist_id = self.client.create_playlist(playlist_name)
        except Exception as exc:
            self.logger.error(f"Failed to create playlist {playlist_name}: {exc}")
            raise OSError(errno.EIO, str(exc)) from exc

        if not isinstance(playlist_id, str) or not playlist_id:
            self.logger.error(f"API returned no playlist ID for '{playlist_name}'")
            raise OSError(errno.EIO, "No playlist ID returned")
        sanitized_name = self.processor.sanitize_filename(playlist_name)
        entry = {
            "name": sanitized_name,
            "id": playlist_id,
            "type": "playlist",
            "path": path,
        }
        self.fetcher.PLAYLIST_REGISTRY.append(entry)

        # Force playlist registry refresh on next access so it persists
        self.cache.delete(self.fetcher.PLAYLIST_REGISTRY_CACHE_KEY)
        self.cache.set_refresh_metadata("playlist_registry", 0.0, "stale")

        # Clear the parent /playlists listing cache so readdir picks up the new entry
        self.cache.delete("/playlists_listing_with_attrs")
        self.cache.directory_listings_cache.pop("/playlists", None)
        with self.hot_metadata_lock:
            self.hot_dir_entries.pop("/playlists", None)

        self.logger.info(f"Created playlist {playlist_name} ({playlist_id})")
        return 0

    def rmdir(self, path):
        """Delete a playlist directory (rmdir on /playlists/{name}).

        Args:
            path: The directory path to remove.

        Returns:
            0 on success.

        Raises:
            OSError: EPERM if path is not a playlist directory,
                     ENOENT if playlist not found,
                     ENOTEMPTY if directory still has files,
                     EIO if API call fails.
        """
        self.logger.debug(f"rmdir: {path}")

        parts = path.strip("/").split("/")
        if len(parts) != 2 or parts[0] != "playlists":
            self.logger.warning(f"rmdir not permitted for {path}")
            raise OSError(errno.EPERM, "Only /playlists/{name} can be deleted")

        playlist_name = parts[1]

        # Verify directory is empty
        listing = self._get_hot_readdir(path)
        files = [e for e in (listing or []) if e not in (".", "..")]
        if files:
            self.logger.warning(
                f"rmdir failed: {path} is not empty ({len(files)} files)"
            )
            raise OSError(errno.ENOTEMPTY, "Directory not empty")

        # Resolve playlist ID
        playlist_id = self.fetcher.get_playlist_id_from_name(playlist_name, "playlist")
        if playlist_id is None:
            self.logger.error(f"Playlist not found: {playlist_name}")
            raise OSError(errno.ENOENT, "Playlist not found")

        # Delete via API
        try:
            self.client.delete_playlist(playlist_id)
        except Exception as exc:
            self.logger.error(f"Failed to delete playlist {playlist_name}: {exc}")
            raise OSError(errno.EIO, str(exc)) from exc

        # Remove from hot metadata — both the path itself and its parent listing
        with self.hot_metadata_lock:
            self.hot_dir_entries.pop(path, None)
            self.hot_attrs_by_path.pop(path, None)
            # Also remove from the parent /playlists listing
            parent_listing = self.hot_dir_entries.get("/playlists")
            if parent_listing is not None and playlist_name in parent_listing:
                parent_listing.remove(playlist_name)

        # Force playlist registry refresh on next access
        self.cache.delete(self.fetcher.PLAYLIST_REGISTRY_CACHE_KEY)
        self.cache.set_refresh_metadata("playlist_registry", 0.0, "stale")
        # Remove only the deleted playlist from the in-memory registry,
        # preserving all other entries so readdir isn't broken.
        self.fetcher.PLAYLIST_REGISTRY[:] = [
            e for e in self.fetcher.PLAYLIST_REGISTRY
            if e.get("id") != playlist_id
        ]

        # Also clear the cached /playlists directory listing so the deleted
        # playlist name isn't served from cache on the next readdir.
        self.cache.delete("/playlists_listing_with_attrs")
        self.cache.directory_listings_cache.pop("/playlists", None)

        # Clear the last_access result cache so the next getattr doesn't
        # return stale directory attributes for the deleted path.
        with self.last_access_lock:
            self.last_access_time.pop(f"getattr:{path}", None)
            self.last_access_results.pop(f"getattr:{path}", None)

        self.logger.info(f"Deleted playlist {playlist_name} ({playlist_id})")
        return 0

    def unlink(self, path: str) -> int:
        """Remove a track file from a user-owned playlist.

        Args:
            path: The file path to remove

        Returns:
            0 on success

        Raises:
            FuseOSError: EPERM for invalid paths, ENOENT for missing files,
                         EIO for API failures
        """
        self.logger.debug(f"unlink: {path}")

        # Only allow unlink under /playlists/*/*.m4a
        parts = path.strip("/").split("/")
        if len(parts) != 3 or parts[0] != "playlists" or not parts[2].endswith(".m4a"):
            self.logger.warning(
                f"unlink not permitted for path outside /playlists/*/*.m4a: {path}"
            )
            raise FuseOSError(errno.EPERM)

        playlist_name = parts[1]
        filename = parts[2]

        # Resolve playlist ID
        playlist_id = self.fetcher.get_playlist_id_from_name(playlist_name, "playlist")
        if playlist_id is None:
            self.logger.error(f"Playlist not found: {playlist_name}")
            raise FuseOSError(errno.ENOENT)

        # Resolve video ID
        video_id = self._get_hot_video_id(path)
        if video_id is None:
            try:
                video_id = self._resolve_video_id(path)
            except (OSError, FuseOSError):
                self.logger.error(f"Could not resolve video ID for {path}")
                raise FuseOSError(errno.ENOENT) from None

        if video_id is None:
            self.logger.error(f"Could not resolve video ID for {path}")
            raise FuseOSError(errno.ENOENT)

        # Get setVideoId — stash on demand if missing
        set_video_id = self.cache.get_set_video_id(playlist_id, video_id)
        if set_video_id is None:
            self.logger.info(
                f"setVideoId not cached for {path}; attempting on-demand stash"
            )
            self._throttle_api_call()
            self.fetcher._stash_set_video_ids(playlist_id)
            set_video_id = self.cache.get_set_video_id(playlist_id, video_id)

        # Execute removal via API with retries
        if set_video_id is not None:
            remove_ok = self._remove_with_retries(
                src_playlist_id=playlist_id,
                video_id=video_id,
                set_video_id=set_video_id,
                filename=filename,
                playlist_name=playlist_name,
            )
        else:
            # No setVideoId available — try remove without it (works for
            # non-duplicated YouTube-video sourced tracks in user playlists).
            self.logger.info(
                f"No setVideoId for {path}; attempting remove without it"
            )
            self._throttle_api_call()
            try:
                self.client.remove_playlist_items(
                    playlist_id,
                    [{"videoId": video_id}],
                )
                self.logger.info(
                    f"Remove succeeded for {path} (without setVideoId)"
                )
                remove_ok = True
            except Exception as exc:
                self.logger.error(
                    f"Failed to remove {path} from playlist "
                    f"(no setVideoId): {exc}"
                )
                remove_ok = False

        if not remove_ok:
            self.logger.error(f"Failed to remove {path} from playlist after retries")
            raise FuseOSError(errno.EIO)

        # Invalidate hot metadata
        self._invalidate_hot_paths([path])

        # Remove from hot directory entries so readdir reflects the change immediately
        parent_dir = f"/playlists/{playlist_name}"
        with self.hot_metadata_lock:
            entries = self.hot_dir_entries.get(parent_dir)
            if entries is not None and filename in entries:
                entries.remove(filename)

        # Invalidate persistent cache so next readdir re-fetches fresh content
        self.cache.delete(f"{parent_dir}_processed")
        self.cache.set_refresh_metadata(f"{parent_dir}_processed", 0.0, "stale")
        self.cache.delete(f"{parent_dir}_listing_with_attrs")
        self.cache.directory_listings_cache.pop(parent_dir, None)

        self.logger.info(
            f"Removed {filename} from playlist {playlist_name} ({playlist_id})"
        )
        return 0

    def rename(self, old: str, new: str) -> int:
        """Move a track from one playlist to another (copy + delete).

        Non-atomic: if add succeeds but the final remove fails after retries,
        the track is duplicated.

        Args:
            old: Source path (/playlists/{src_name}/{file}.m4a)
            new: Destination path (/playlists/{dst_name}/{file}.m4a)

        Returns:
            0 on success

        Raises:
            FuseOSError: EPERM for invalid paths, ENOENT for missing playlists,
                         EIO for API failures
        """
        self.logger.debug(f"rename: {old} -> {new}")

        # ── Validation ──────────────────────────────────────────────────────

        # 1. Parse old path
        old_parts = old.strip("/").split("/")
        if (
            len(old_parts) != 3
            or old_parts[0] != "playlists"
            or not old_parts[2].endswith(".m4a")
        ):
            self.logger.warning(
                f"rename not permitted for source outside /playlists/*/*.m4a: {old}"
            )
            raise FuseOSError(errno.EPERM)

        # 2. Parse new path
        new_parts = new.strip("/").split("/")
        if (
            len(new_parts) != 3
            or new_parts[0] != "playlists"
            or not new_parts[2].endswith(".m4a")
        ):
            self.logger.warning(
                f"rename not permitted for destination outside /playlists/*/*.m4a: {new}"
            )
            raise FuseOSError(errno.EPERM)

        old_playlist_name = old_parts[1]
        new_playlist_name = new_parts[1]
        filename = old_parts[2]

        # 3. Reject same-directory rename
        if old_playlist_name == new_playlist_name:
            self.logger.warning(
                f"rename rejected: source and destination playlists are the same: {old_playlist_name}"
            )
            raise FuseOSError(errno.EPERM)

        # 4. Resolve playlist IDs
        src_playlist_id = self.fetcher.get_playlist_id_from_name(
            old_playlist_name, "playlist"
        )
        if src_playlist_id is None:
            self.logger.error(f"Source playlist not found: {old_playlist_name}")
            raise FuseOSError(errno.ENOENT)

        dst_playlist_id = self.fetcher.get_playlist_id_from_name(
            new_playlist_name, "playlist"
        )
        if dst_playlist_id is None:
            self.logger.error(f"Destination playlist not found: {new_playlist_name}")
            raise FuseOSError(errno.ENOENT)

        # 5. Resolve video ID
        video_id = self._get_hot_video_id(old)
        if video_id is None:
            try:
                video_id = self._resolve_video_id(old)
            except (OSError, FuseOSError):
                self.logger.error(f"Could not resolve video ID for {old}")
                raise FuseOSError(errno.ENOENT) from None

        if video_id is None:
            self.logger.error(f"Could not resolve video ID for {old}")
            raise FuseOSError(errno.ENOENT)

        # 6. Get setVideoId from source playlist — stash on demand if missing
        set_video_id = self.cache.get_set_video_id(src_playlist_id, video_id)
        if set_video_id is None:
            self.logger.info(
                f"setVideoId not cached for {old}; attempting on-demand stash"
            )
            self._throttle_api_call()
            self.fetcher._stash_set_video_ids(src_playlist_id)
            set_video_id = self.cache.get_set_video_id(src_playlist_id, video_id)
        if set_video_id is None:
            self.logger.warning(
                f"No setVideoId for source track {old} — "
                f"cannot remove from playlist {old_playlist_name}"
            )
            raise FuseOSError(errno.EPERM)

        self.logger.info(
            f"rename: moving {filename} from playlist {old_playlist_name} "
            f"({src_playlist_id}) to {new_playlist_name} ({dst_playlist_id})"
        )

        # ── Execution (copy + delete) ───────────────────────────────────────

        # Step 1: Add to destination
        self._throttle_api_call()
        try:
            self.client.add_playlist_items(dst_playlist_id, [video_id])
        except Exception as exc:
            self.logger.error(
                f"Failed to add {filename} to playlist {new_playlist_name}: {exc}"
            )
            raise FuseOSError(errno.EIO) from exc

        # Step 2: Remove from source with retries and fallback
        remove_ok = self._remove_with_retries(
            src_playlist_id=src_playlist_id,
            video_id=video_id,
            set_video_id=set_video_id,
            filename=filename,
            playlist_name=old_playlist_name,
        )

        # ── Cache invalidation ──────────────────────────────────────────────
        if remove_ok:
            src_parent = f"/playlists/{old_playlist_name}"
            dst_parent = f"/playlists/{new_playlist_name}"

            for parent_dir in (src_parent, dst_parent):
                with self.hot_metadata_lock:
                    if parent_dir in self.hot_dir_entries:
                        del self.hot_dir_entries[parent_dir]
                self.cache.delete(f"{parent_dir}_processed")
                self.cache.set_refresh_metadata(f"{parent_dir}_processed", 0.0, "stale")
                self.cache.delete(f"{parent_dir}_listing_with_attrs")
                self.cache.directory_listings_cache.pop(parent_dir, None)

            self._invalidate_hot_paths([old])

            self.logger.info(
                f"rename: successfully moved {filename} from {old_playlist_name} "
                f"to {new_playlist_name}"
            )
        else:
            self.logger.error(
                f"rename: added {filename} to {new_playlist_name} but failed to "
                f"remove from {old_playlist_name} after retries — track duplicated"
            )

        return 0

    def _throttle_api_call(self) -> None:
        """Enforce minimum interval between consecutive YouTube API calls."""
        now = time.time()
        elapsed = now - self.last_api_call_time
        if elapsed < self.MIN_API_INTERVAL:
            sleep_time = self.MIN_API_INTERVAL - elapsed
            time.sleep(sleep_time)
        self.last_api_call_time = time.time()

    def _remove_with_retries(
        self,
        src_playlist_id: str,
        video_id: str,
        set_video_id: str,
        filename: str,
        playlist_name: str,
    ) -> bool:
        """Remove a track from a playlist with retry and backoff.

        setVideoId is required for user-owned playlists; callers must verify
        it is available before calling this method.

        Args:
            src_playlist_id: Source playlist ID
            video_id: YouTube video ID to remove
            set_video_id: setVideoId from cache (required)
            filename: Track filename (for logging)
            playlist_name: Source playlist display name (for logging)

        Returns:
            True if remove succeeded, False after all retries exhausted
        """
        for attempt, delay in enumerate(self.REMOVE_RETRY_BACKOFF, 1):
            self._throttle_api_call()
            try:
                self.client.remove_playlist_items(
                    src_playlist_id,
                    [{"videoId": video_id, "setVideoId": set_video_id}],
                )
                return True
            except Exception as exc:
                if attempt < len(self.REMOVE_RETRY_BACKOFF):
                    self.logger.warning(
                        f"remove attempt {attempt} for {filename} from "
                        f"{playlist_name} failed: {exc}; retrying in {delay}s"
                    )
                    time.sleep(delay)
                else:
                    self.logger.warning(
                        f"remove failed after {attempt} attempts for "
                        f"{filename} from {playlist_name}: {exc}"
                    )

        return False

    def init(self, path: str) -> None:
        """Start post-mount background work after FUSE daemonization."""
        self._check_repair_notifications()
        threading.Thread(
            target=self._automatic_refresh_after_mount, daemon=True
        ).start()
        threading.Thread(target=self._poll_repair_notifications, daemon=True).start()

    def _poll_repair_notifications(self) -> None:
        """Background thread that periodically checks for repair notifications."""
        while not self.thread_manager.is_shutdown():
            try:
                self._check_repair_notifications()
            except Exception as exc:
                self.logger.warning("Error polling repair notifications: %s", exc)
            for _ in range(5):
                if self.thread_manager.is_shutdown():
                    return
                time.sleep(1)

    def destroy(self, path: str) -> None:
        """Clean up when filesystem is unmounted.

        Args:
            path: Mount point path
        """
        self.logger.info("Destroying YTMusicFS instance")

        if hasattr(self, "yt_dlp_utils") and self.yt_dlp_utils is not None:
            try:
                self.yt_dlp_utils.cleanup()
            except Exception as e:
                self.logger.error(f"Error cleaning up yt-dlp resources: {e}")

        # Shutdown thread pool via ThreadManager
        if hasattr(self, "thread_manager") and self.thread_manager is not None:
            try:
                self.logger.info("Shutting down ThreadManager")
                self.thread_manager.shutdown(wait=True, timeout=10.0)
            except Exception as e:
                self.logger.error(f"Error shutting down ThreadManager: {e}")

        # Close the cache if it exists
        if hasattr(self, "cache") and self.cache is not None:
            try:
                self.cache.close()
            except Exception as e:
                self.logger.error(f"Error closing cache: {e}")

        self.logger.info("YTMusicFS destroyed successfully")

    def _get_playlist_id_from_name(
        self, name: str, type_filter: str | None = None
    ) -> str | None:
        """Get playlist ID from its name using the ContentFetcher.

        Args:
            name: The sanitized name of the playlist/album
            type_filter: Optional type to filter by ('playlist', 'album', 'liked_songs')

        Returns:
            The playlist ID if found, None otherwise
        """
        return self.fetcher.get_playlist_id_from_name(name, type_filter)


def mount_ytmusicfs(
    mount_point: str,
    cache_dir: str | None = None,
    foreground: bool = False,
    browser: str = "",
) -> None:
    """Mount the YouTube Music filesystem.

    Args:
        mount_point: Directory where the filesystem will be mounted
        cache_dir: Directory to store cache files (default: None)
        foreground: Run in the foreground (for debugging)
        browser: Browser to use for cookies (e.g., 'chrome', 'firefox', 'brave')
    """
    # Set fuse logger to WARNING level to suppress debug messages about unsupported operations
    logging.getLogger("fuse").setLevel(logging.WARNING)

    # Define FUSE options
    fuse_options = {
        "foreground": foreground,
        "nothreads": False,
        "fsname": "ytmusicfs",
        "uid": os.getuid(),  # Set mount UID to current user
        "gid": os.getgid(),  # Set mount GID to current group
        "attr_timeout": FUSE_ATTR_TIMEOUT,
        "entry_timeout": FUSE_ENTRY_TIMEOUT,
        "negative_timeout": FUSE_NEGATIVE_TIMEOUT,
    }

    FUSE(
        YouTubeMusicFS(
            cache_dir=cache_dir,
            browser=browser,
        ),
        mount_point,
        **fuse_options,
    )
