# Write Operations: Delete, Copy, Move Between Playlists

## 1. ytmusicapi Capabilities

### Available mutation methods

| Method | What it does |
|--------|-------------|
| `add_playlist_items(playlistId, videoIds)` | Add songs to a playlist |
| `remove_playlist_items(playlistId, videos)` | Remove songs (requires `videoId` + `setVideoId`) |
| `edit_playlist(moveItem=...)` | Reorder items within the same playlist only |
| `edit_playlist(addPlaylistId=...)` | Append an entire other playlist to this one |
| `create_playlist(title, ...)` | Create a new empty playlist |
| `delete_playlist(playlistId)` | Delete an entire playlist |

No native cross-playlist move or copy exists in the YouTube Music API. Cross-playlist
move must be implemented as `remove + add` in two calls.

### Key constraint: setVideoId

`remove_playlist_items()` requires each item to have both `videoId` and `setVideoId`.
The `setVideoId` is a per-playlist-item opaque ID assigned by YouTube, unique within
each playlist. The ytmusicapi `get_playlist()` returns `setVideoId` for every track;
yt-dlp flat extraction does not.

**Current gap:** ytmusicfs fetches playlist content via `yt_dlp_utils.extract_playlist_content()`,
which uses yt-dlp and never sees `setVideoId`. Any mutation path must also call
ytmusicapi `get_playlist()` and stash `setVideoId` in the cache.

---

## 2. Feasibility Per Operation

### DELETE (remove track from playlist)

**FUSE op:** `unlink(path)`
**Feasibility:** HIGH
**Effort:** ~2-3 days

Steps:
1. Fetch `setVideoId` by calling ytmusicapi `get_playlist()` and caching
   `(playlistId, videoId) -> setVideoId`.
2. Add `remove_playlist_items(playlistId, videoId)` to `YouTubeMusicClient`.
3. Implement `unlink(path)` in `YouTubeMusicFS`.
4. Validate: only user-owned playlists (setVideoId present), reject albums and liked_songs.
5. Invalidate hot metadata + cache for the parent directory after removal.
6. Refresh directory listing to reflect the removed track.

Liked songs are excluded — removing a liked song uses `rate_song(videoId, "INDIFFERENT")`,
not `remove_playlist_items`.

### COPY (duplicate track to another playlist)

**FUSE op:** None exists natively. `cp` uses `read` + `write`.
**Feasibility:** LOW
**Effort:** High, brittle, not recommended.

Why:
- FUSE has no copy primitive. `cp` reads the entire source file then writes to dest.
- Implementing full `write` mode for audio files is architecturally wrong (ytmusicfs
  is a read-only streaming filesystem).
- Would require `create`, `write`, `truncate` — a massive change with no clean semantics.

Alternative: a CLI command (`ytmusicfs copy SRC DEST`) instead of FUSE-level copy.
This avoids FUSE write path entirely.

### MOVE (move track between playlists)

**FUSE op:** `rename(old, new)` — the kernel calls this when `mv` crosses directories.
**Feasibility:** MEDIUM
**Effort:** ~3-4 days

Steps:
1. Same `setVideoId` pre-work as delete.
2. Implement `rename(old, new)` in `YouTubeMusicFS`.
3. Parse src/dst paths, extract playlist IDs and filenames.
4. Resolve `videoId` and `setVideoId` for the source item.
5. Execute: `add_playlist_items(dstPlaylistId, [videoId])` then
   `remove_playlist_items(srcPlaylistId, [{videoId, setVideoId}])`.
6. Invalidate hot metadata + cache for both source and destination directories.
7. Refresh both directory listings.

Caveats:
- **Non-atomic.** Network failure between add and remove leaves the track duplicated.
  Mitigation: log the state, provide a repair mechanism.
- `rename` is also called for in-place renames (same dir). These must be rejected
  because filenames are derived from metadata, not user-controlled.
- Moving to/from liked_songs is special (different API for removing liked songs).
- Albums are read-only; reject moves involving albums.

---

## 3. Scope Restrictions

| Scope                           | Delete | Copy   | Move                |
|---------------------------------|--------|--------|---------------------|
| User-owned playlist (remove)    | YES    | N/A    | YES (non-atomic)    |
| User-owned playlist → another   | YES    | Complex| YES (non-atomic)    |
| User-owned playlist → liked     | YES    | Complex| Complex (different API) |
| Liked songs → playlist          | N/A    | Complex| Complex             |
| Albums                          | NO     | NO     | NO                  |
| Non-owned playlists             | NO     | NO     | NO (no setVideoId)  |

---

## 4. Pre-Work (Blocking All Three)

Before any mutation operation can land, the `setVideoId` gap must be closed.

1. In `content_fetcher.py` or `yt_dlp_utils.py`: add a call to ytmusicapi `get_playlist()`
   after the yt-dlp fetch to extract `setVideoId` per track.
2. Store `setVideoId` in cache keyed as `set_video_id:{playlistId}:{videoId}`.
3. Update playlist content response shape to include `setVideoId` so the filesystem
   can resolve it at mutation time.
4. Only user-owned playlists have `setVideoId`; skip non-owned playlists gracefully.

Estimated pre-work: 1 day.

---

## 5. Recommended Order

1. **Pre-work:** Stash `setVideoId` in cache (blocking dependency).
2. **Delete (`unlink`):** Highest value, cleanest semantics, lowest risk. ~2-3 days.
3. **Move (`rename`):** Skippable if delete is sufficient. ~3-4 days after pre-work.
4. **Copy:** CLI command only, not FUSE-level. Schedule separately if needed.
