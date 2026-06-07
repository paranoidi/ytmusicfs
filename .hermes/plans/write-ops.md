# Write Operations: Delete (unlink) Implementation Plan

## Overview

Implement FUSE `unlink()` to remove tracks from user-owned playlists on YouTube Music.
This is the first and most valuable write operation — clean semantics, highest user value.

**Priority:** Delete only. Copy and Move deferred (see `write-ops.md` spec).

**Total: 5 focused tasks, ~2-3 days**

---

## Task 1: Add mutation methods to YouTubeMusicClient

**File:** `ytmusicfs/client.py`

Add two new API wrapper methods:

1. `remove_playlist_items(playlist_id: str, videos: list[dict]) -> dict | None`
   - Calls `self.ytmusic.remove_playlist_items(playlistId, videos)`
   - Each video dict needs `videoId` + `setVideoId`
   - Retry pattern matches existing `_call_with_json_retry`
   - Log the operation at info level

2. `get_playlist(playlist_id: str, limit: int = 10000) -> dict`
   - Already exists at line 66 — **no new method needed**
   - But verify it's callable and returns `setVideoId` per track
   - Note: `get_playlist()` already has retry logic via `_call_with_json_retry`

**Test:**
- `tests/test_client.py`: Add test for `remove_playlist_items` with mocked adapter
  - Test successful call returns expected result
  - Test retry on JSONDecodeError (same pattern as existing tests)

---

## Task 2: Stash setVideoId in the fetch/refresh pipeline

**File:** `ytmusicfs/content_fetcher.py`

After yt-dlp fetches playlist tracks, also call `client.get_playlist()` to retrieve
`setVideoId` per track. This is the critical pre-work that unblocks all mutations.

**Details:**
- In `_fetch_playlist_tracks()`, after `extract_playlist_content()`, call
  `self.client.get_playlist(playlist_id)` to get ytmusicapi data with `setVideoId`
- Create a mapping `{videoId: setVideoId}` from the API response
- Store each mapping in cache keyed as `set_video_id:{playlistId}:{videoId}`
- Only do this for user-owned playlists — skip if `setVideoId` data isn't present
  (non-owned playlists won't have `setVideoId`; this is expected)
- Cache TTL: match the playlist content cache TTL (same refresh cycle)

**Design choice:** Do NOT modify `yt_dlp_utils.py`. Keep `setVideoId` enrichment as a
content_fetcher concern. yt-dlp flat extraction cannot yield `setVideoId`, so calling
get_playlist() is the correct source.

**Cache helpers needed in `CacheManager`:**
- `set_set_video_id(playlist_id: str, video_id: str, set_video_id: str) -> None`
- `get_set_video_id(playlist_id: str, video_id: str) -> str | None`

**Test:**
- `tests/test_content_fetcher.py`: Test that `_fetch_playlist_tracks` caches setVideoId
- Verify mocked client.get_playlist() is called and mapping is stored

---

## Task 3: Implement unlink() in YouTubeMusicFS

**File:** `ytmusicfs/filesystem.py`

Add FUSE `unlink(path)` method that removes a track from a playlist.

**Behavior:**
1. Parse the path to extract playlist name and filename
2. Validate it's a mutation-allowed path:
   - Must be under `/playlists/<name>/<file>` (3+ segments after root)
   - Reject `/albums/*`, `/liked_songs/*`, `/`, metadata paths
   - Reject files in non-user-owned playlists (no `setVideoId`)
3. Resolve `playlistId` from the playlist registry via fetcher
4. Resolve `videoId` from hot metadata or cache
5. Fetch `setVideoId` from cache (stashed by Task 2)
6. If `setVideoId` is missing, raise `EPERM` (non-owned playlist)
7. Call `client.remove_playlist_items(playlistId, [{videoId, setVideoId}])`
8. Invalidate hot metadata for the parent directory
9. Invalidate cache for the parent directory listing
10. Return 0 on success

**Error handling:**
- `ENOENT`: path doesn't exist, file not in listing
- `EPERM`: can't delete from albums, liked_songs, root, or non-owned playlists
- Network errors from API: raise `EIO` with logged warning
- Track missing `videoId` or `setVideoId`: `ENOENT`

**Cache invalidation inline in the method:**
```python
parent_dir = os.path.dirname(path)
self._invalidate_hot_paths([path])
self.cache.set(f"unlink_invalidate:{parent_dir}", time.time())
```
The next readdir for that parent will re-fetch from YouTube.

Note: `setVideoId` is only valid as long as the track stays in that playlist.
Once removed, the `setVideoId` is gone. Cache the mapping with a reasonable TTL
or rely on the fact that the user just removed the track so we won't need it again
for that (playlistId, videoId) pair.

**Test:**
- `tests/test_filesystem.py`: Add unit tests for unlink()
  - Mock client and cache; verify flow
  - Test rejection paths (albums, liked_songs, non-owned)
  - Test successful removal + cache invalidation

---

## Task 4: Invalidate and refresh playlist directory after unlink

**File:** `ytmusicfs/filesystem.py` (and possibly `content_fetcher.py`)

After successful `unlink()`, ensure the directory listing reflects the removed track
on the next readdir. The cache invalidation in Task 3 is necessary but may not be
sufficient — we need to force a fresh content fetch on the next readdir.

**Approach:**
- After unlink, update the refresh metadata for the parent path's cache key
  so the next readdir triggers a fresh fetch:
  ```python
  cache_key = f"{parent_dir}_processed"
  self.cache.clear_refresh_metadata(cache_key)
  ```
- This causes `refresh_content()` to fetch fresh data next time
- Also remove the deleted file from the hot directory listing directly:
  ```python
  with self.hot_metadata_lock:
      if parent_dir in self.hot_dir_entries:
          filename = os.path.basename(path)
          if filename in self.hot_dir_entries[parent_dir]:
              self.hot_dir_entries[parent_dir].remove(filename)
          self.hot_attrs_by_path.pop(path, None)
          self.hot_video_ids_by_path.pop(path, None)
  ```

**Test:**
- Verify that after unlink, the hot metadata no longer contains the removed track
- Verify cache refresh metadata is cleared for the parent

---

## Task 5: Wire unlink into CLI validation and add testing

**File:** `ytmusicfs/cli.py`, `tests/test_filesystem.py`

No CLI changes needed — `unlink` is a FUSE operation. But verify:
- `ytmusicfs mount` succeeds with unlink-able filesystem
- Doctor doesn't report issues
- Full test suite passes

Add integration-style tests:
- Mock the full unlink path through filesystem
- Verify all cache and hot-metadata cleanup
- Verify error paths produce correct FUSE errno values

**Verification:** Run full test suite after all tasks.

---

## Files Changed Summary

| File | Changes |
|------|---------|
| `ytmusicfs/client.py` | Add `remove_playlist_items()` method |
| `ytmusicfs/cache.py` | Add `set_set_video_id()`, `get_set_video_id()`, `clear_refresh_metadata()` |
| `ytmusicfs/content_fetcher.py` | Stash `setVideoId` after fetch in `_fetch_playlist_tracks()` |
| `ytmusicfs/filesystem.py` | Add `unlink()` method, cache invalidation helpers |
| `tests/test_client.py` | Test `remove_playlist_items()` |
| `tests/test_cache.py` | Test setVideoId cache helpers |
| `tests/test_content_fetcher.py` | Test setVideoId stashing |
| `tests/test_filesystem.py` | Test `unlink()` path + errors |