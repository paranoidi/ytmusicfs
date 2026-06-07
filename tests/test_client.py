#!/usr/bin/env python3

from json import JSONDecodeError
from unittest.mock import Mock, patch

import pytest

from ytmusicfs.client import YouTubeMusicClient


def test_library_playlist_fetch_retries_transient_non_json_response():
    auth_adapter = Mock()
    auth_adapter.get_library_playlists.side_effect = [
        JSONDecodeError("Expecting value", "", 0),
        [{"title": "Playlist", "playlistId": "PL123"}],
    ]
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    with patch("ytmusicfs.client.time.sleep") as mock_sleep:
        result = client.get_library_playlists(limit=1000)

    assert result == [{"title": "Playlist", "playlistId": "PL123"}]
    assert auth_adapter.get_library_playlists.call_count == 2
    mock_sleep.assert_called_once_with(1.0)


def test_library_playlist_fetch_raises_after_persistent_non_json_response():
    auth_adapter = Mock()
    auth_adapter.get_library_playlists.side_effect = JSONDecodeError(
        "Expecting value", "", 0
    )
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    with (
        patch("ytmusicfs.client.time.sleep") as mock_sleep,
        pytest.raises(JSONDecodeError),
    ):
        client.get_library_playlists(limit=1000)

    assert auth_adapter.get_library_playlists.call_count == 3
    assert mock_sleep.call_count == 2


def test_remove_playlist_items_success():
    auth_adapter = Mock()
    expected = {"status": "OK"}
    auth_adapter.remove_playlist_items.return_value = expected
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    videos = [{"videoId": "abc123", "setVideoId": "set456"}]
    result = client.remove_playlist_items("PL123", videos)

    assert result == expected
    auth_adapter.remove_playlist_items.assert_called_once_with("PL123", videos)


def test_remove_playlist_items_retries_on_json_decode_error():
    auth_adapter = Mock()
    expected = {"status": "OK"}
    auth_adapter.remove_playlist_items.side_effect = [
        JSONDecodeError("Expecting value", "", 0),
        expected,
    ]
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    videos = [{"videoId": "abc123", "setVideoId": "set456"}]
    with patch("ytmusicfs.client.time.sleep") as mock_sleep:
        result = client.remove_playlist_items("PL123", videos)

    assert result == expected
    assert auth_adapter.remove_playlist_items.call_count == 2
    mock_sleep.assert_called_once_with(1.0)


def test_remove_playlist_items_raises_after_persistent_failure():
    auth_adapter = Mock()
    auth_adapter.remove_playlist_items.side_effect = JSONDecodeError(
        "Expecting value", "", 0
    )
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    videos = [{"videoId": "abc123", "setVideoId": "set456"}]
    with (
        patch("ytmusicfs.client.time.sleep") as mock_sleep,
        pytest.raises(JSONDecodeError),
    ):
        client.remove_playlist_items("PL123", videos)

    assert auth_adapter.remove_playlist_items.call_count == 3
    assert mock_sleep.call_count == 2


def test_add_playlist_items_success():
    auth_adapter = Mock()
    expected = {"status": "OK"}
    auth_adapter.add_playlist_items.return_value = expected
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    video_ids = ["abc123", "def456"]
    result = client.add_playlist_items("PL123", video_ids)

    assert result == expected
    auth_adapter.add_playlist_items.assert_called_once_with("PL123", video_ids)


def test_add_playlist_items_retries_on_json_decode_error():
    auth_adapter = Mock()
    expected = {"status": "OK"}
    auth_adapter.add_playlist_items.side_effect = [
        JSONDecodeError("Expecting value", "", 0),
        expected,
    ]
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    video_ids = ["abc123", "def456"]
    with patch("ytmusicfs.client.time.sleep") as mock_sleep:
        result = client.add_playlist_items("PL123", video_ids)

    assert result == expected
    assert auth_adapter.add_playlist_items.call_count == 2
    mock_sleep.assert_called_once_with(1.0)


def test_add_playlist_items_raises_after_persistent_failure():
    auth_adapter = Mock()
    auth_adapter.add_playlist_items.side_effect = JSONDecodeError(
        "Expecting value", "", 0
    )
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    video_ids = ["abc123", "def456"]
    with (
        patch("ytmusicfs.client.time.sleep") as mock_sleep,
        pytest.raises(JSONDecodeError),
    ):
        client.add_playlist_items("PL123", video_ids)

    assert auth_adapter.add_playlist_items.call_count == 3
    assert mock_sleep.call_count == 2


def test_delete_playlist_success():
    auth_adapter = Mock()
    auth_adapter.delete_playlist.return_value = {"status": "OK"}
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    result = client.delete_playlist("PL_123")

    assert result == {"status": "OK"}
    auth_adapter.delete_playlist.assert_called_once_with("PL_123")


def test_delete_playlist_retries_on_json_decode_error():
    auth_adapter = Mock()
    auth_adapter.delete_playlist.side_effect = [
        JSONDecodeError("Expecting value", "", 0),
        {"status": "OK"},
    ]
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    with patch("ytmusicfs.client.time.sleep") as mock_sleep:
        result = client.delete_playlist("PL_123")

    assert result == {"status": "OK"}
    assert auth_adapter.delete_playlist.call_count == 2
    mock_sleep.assert_called_once_with(1.0)


def test_delete_playlist_raises_after_persistent_failure():
    auth_adapter = Mock()
    auth_adapter.delete_playlist.side_effect = JSONDecodeError("Expecting value", "", 0)
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    with (
        patch("ytmusicfs.client.time.sleep") as mock_sleep,
        pytest.raises(JSONDecodeError),
    ):
        client.delete_playlist("PL_123")

    assert auth_adapter.delete_playlist.call_count == 3
    assert mock_sleep.call_count == 2


def test_create_playlist_success():
    auth_adapter = Mock()
    auth_adapter.create_playlist.return_value = {"id": "PL_NEW", "title": "New Mix"}
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    result = client.create_playlist("New Mix")

    assert result == {"id": "PL_NEW", "title": "New Mix"}
    auth_adapter.create_playlist.assert_called_once_with("New Mix", "", "PRIVATE")


def test_create_playlist_with_options():
    auth_adapter = Mock()
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    client.create_playlist("My List", "My desc", "PUBLIC")

    auth_adapter.create_playlist.assert_called_once_with("My List", "My desc", "PUBLIC")


def test_create_playlist_retries_on_json_decode_error():
    auth_adapter = Mock()
    auth_adapter.create_playlist.side_effect = [
        JSONDecodeError("Expecting value", "", 0),
        {"id": "PL_NEW"},
    ]
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    with patch("ytmusicfs.client.time.sleep") as mock_sleep:
        result = client.create_playlist("New Mix")

    assert result == {"id": "PL_NEW"}
    assert auth_adapter.create_playlist.call_count == 2
    mock_sleep.assert_called_once_with(1.0)


def test_create_playlist_raises_after_persistent_failure():
    auth_adapter = Mock()
    auth_adapter.create_playlist.side_effect = JSONDecodeError("Expecting value", "", 0)
    client = YouTubeMusicClient(auth_adapter=auth_adapter)

    with (
        patch("ytmusicfs.client.time.sleep") as mock_sleep,
        pytest.raises(JSONDecodeError),
    ):
        client.create_playlist("New Mix")

    assert auth_adapter.create_playlist.call_count == 3
    assert mock_sleep.call_count == 2
