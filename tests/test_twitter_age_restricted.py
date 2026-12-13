"""Unit tests for authenticated public-only X/Twitter 18+ age-restricted extraction."""
from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from instasaver import extractors, media
from instasaver.extractors import (
    COOKIE_HEALTH,
    ExtractedPost,
    MediaItem,
    TwitterAccessError,
    _extract_twitter_graphql_sync,
)
from instasaver.media import DownloadError, _is_auth_failure, cookie_path, fetch_media_turbo


def _sample_graphql_video(*, protected: bool = False, tid: str = "2124062274650308689") -> dict:
    return {
        "tweetResult": {
            "result": {
                "__typename": "Tweet",
                "rest_id": tid,
                "core": {
                    "user_results": {
                        "result": {
                            "legacy": {
                                "screen_name": "LUSTYVIDE0",
                                "name": "LUSTY VIDEO",
                                "protected": protected,
                                "possibly_sensitive": True,
                            }
                        }
                    }
                },
                "legacy": {
                    "full_text": "WATAA https://t.co/6Ew8NA0OF9",
                    "created_at": "Sat Nov 21 08:48:04 +0000 2026",
                    "favorite_count": 100,
                    "reply_count": 2,
                    "extended_entities": {
                        "media": [
                            {
                                "type": "video",
                                "media_url_https": "https://pbs.twimg.com/ext_tw_video_thumb/1/pu/img/a.jpg",
                                "original_info": {"width": 720, "height": 1280},
                                "video_info": {
                                    "duration_millis": 12400,
                                    "variants": [
                                        {"content_type": "application/x-mpegURL", "url": "https://video.twimg.com/a.m3u8"},
                                        {"content_type": "video/mp4", "bitrate": 632000, "url": "https://video.twimg.com/low.mp4"},
                                        {"content_type": "video/mp4", "bitrate": 2176000, "url": "https://video.twimg.com/hd.mp4"},
                                    ],
                                },
                            }
                        ]
                    },
                },
            }
        }
    }


def _patch_fake_twitter_ie(monkeypatch, responses: dict[str, dict], *, logged_in: bool = True):
    import yt_dlp
    import yt_dlp.extractor.twitter as tw_mod

    class _FakeYDL:
        def __init__(self, opts):
            self.opts = opts

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    class _FakeTwitterIE:
        _GRAPHQL_ENDPOINT = "fake/TweetResultByRestId"

        def __init__(self, ydl):
            self.is_logged_in = logged_in

        def _call_graphql_api(self, endpoint, tweet_id):
            return responses.get(str(tweet_id), {"tweetResult": {}})

    monkeypatch.setattr(yt_dlp, "YoutubeDL", _FakeYDL)
    monkeypatch.setattr(tw_mod, "TwitterIE", _FakeTwitterIE)


def test_graphql_extracts_public_age_restricted_video_for_non_owner(tmp_path, monkeypatch):
    ck = tmp_path / "twitter.txt"
    ck.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")
    _patch_fake_twitter_ie(monkeypatch, {"2124062274650308689": _sample_graphql_video(protected=False)})

    post, is_prot, verified_public = _extract_twitter_graphql_sync(
        "2124062274650308689", ck, allow_protected=False
    )
    assert post is not None
    assert post.engine == "x_graphql_auth"
    assert post.items[0].url == "https://video.twimg.com/hd.mp4"
    assert post.items[0].kind == "video"
    assert post.metadata["duration"] == 12
    assert is_prot is False
    assert verified_public is True


def test_graphql_blocks_protected_tweet_for_non_owner_but_allows_owner(tmp_path, monkeypatch):
    ck = tmp_path / "twitter.txt"
    ck.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")
    _patch_fake_twitter_ie(monkeypatch, {"999": _sample_graphql_video(protected=True, tid="999")})

    with pytest.raises(TwitterAccessError, match="закрытый"):
        _extract_twitter_graphql_sync("999", ck, allow_protected=False)

    post, is_prot, verified_public = _extract_twitter_graphql_sync("999", ck, allow_protected=True)
    assert post is not None
    assert is_prot is True
    assert verified_public is False


def test_graphql_fails_closed_when_protected_field_missing(tmp_path, monkeypatch):
    ck = tmp_path / "twitter.txt"
    ck.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")
    payload = _sample_graphql_video(protected=False, tid="777")
    del payload["tweetResult"]["result"]["core"]["user_results"]["result"]["legacy"]["protected"]
    _patch_fake_twitter_ie(monkeypatch, {"777": payload})

    with pytest.raises(TwitterAccessError, match="закрытый"):
        _extract_twitter_graphql_sync("777", ck, allow_protected=False)


def test_graphql_follows_embedded_video_url_and_reports_suspended_origin(tmp_path, monkeypatch):
    ck = tmp_path / "twitter.txt"
    ck.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")
    outer = {
        "tweetResult": {
            "result": {
                "__typename": "Tweet",
                "rest_id": "2123808979617038673",
                "core": {"user_results": {"result": {"legacy": {"screen_name": "LUSTYVIDE0", "protected": False}}}},
                "legacy": {
                    "full_text": "WATAA https://t.co/ut3mOLx6jx",
                    "entities": {
                        "urls": [{"expanded_url": "https://x.com/Mayraxxs/status/2122943215213167052/video/1"}]
                    },
                },
            }
        }
    }
    suspended = {"tweetResult": {"result": {"__typename": "TweetUnavailable", "reason": "Suspended"}}}
    _patch_fake_twitter_ie(monkeypatch, {"2123808979617038673": outer, "2122943215213167052": suspended})

    with pytest.raises(TwitterAccessError, match="заблокирован"):
        _extract_twitter_graphql_sync("2123808979617038673", ck, allow_protected=False)
    assert COOKIE_HEALTH.is_healthy(ck) is True


def test_cookie_path_allowed_sites_and_twitter_auth_marker(tmp_path):
    for name in ("twitter.txt", "instagram.txt", "youtube.txt", "yandex.txt"):
        (tmp_path / name).write_text("x", encoding="utf-8")

    pub = frozenset({"twitter"})
    assert cookie_path("https://x.com/lustyvide0/status/123", tmp_path, allowed_sites=pub) == tmp_path / "twitter.txt"
    assert cookie_path("https://instagram.com/reel/abc/", tmp_path, allowed_sites=pub) is None
    assert cookie_path("https://youtube.com/watch?v=123", tmp_path, allowed_sites=pub) is None
    assert cookie_path("https://music.yandex.ru/track/1", tmp_path, allowed_sites=pub) is None

    assert _is_auth_failure("ERROR: [twitter] 123: Not authorized. Sign in with cookies", is_twitter=True) is False
    assert _is_auth_failure("ERROR: [twitter] 123: HTTP Error 401: Unauthorized", is_twitter=True) is True


@pytest.mark.asyncio
async def test_fetch_media_turbo_uses_authenticated_x_graphql_after_fxtwitter_404(tmp_path, monkeypatch):
    ck = tmp_path / "twitter.txt"
    ck.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")
    out_file = tmp_path / "01_video.mp4"
    out_file.write_bytes(b"mp4bytes")

    monkeypatch.setattr(media, "extract_twitter", AsyncMock(return_value=None))
    fake_post = ExtractedPost(
        engine="x_graphql_auth",
        site="twitter",
        items=[MediaItem(url="https://video.twimg.com/hd.mp4", kind="video", ext=".mp4")],
        metadata={"id": "2124062274650308689", "uploader_id": "LUSTYVIDE0"},
    )
    monkeypatch.setattr(media, "extract_twitter_graphql", AsyncMock(return_value=(fake_post, False, True)))
    monkeypatch.setattr(media, "_materialize_post", AsyncMock(return_value=([out_file], None)))
    monkeypatch.setattr(media, "_ytdlp_inproc", AsyncMock(side_effect=AssertionError("yt-dlp should not run")))

    res = await fetch_media_turbo(
        "https://x.com/LUSTYVIDE0/status/2124062274650308689?s=46",
        tmp_path,
        "",
        AsyncMock(),
        cookies=ck,
        allow_protected=False,
    )
    assert res.engine == "x_graphql_auth"
    assert res.private is False
    assert res.files == [out_file]


@pytest.mark.asyncio
async def test_fetch_media_turbo_blocks_protected_x_and_never_runs_ytdlp(tmp_path, monkeypatch):
    ck = tmp_path / "twitter.txt"
    ck.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")

    monkeypatch.setattr(media, "extract_twitter", AsyncMock(return_value=None))
    monkeypatch.setattr(
        media,
        "extract_twitter_graphql",
        AsyncMock(side_effect=TwitterAccessError("Аккаунт в X закрытый. Бот скачивает только публичные публикации.")),
    )
    monkeypatch.setattr(media, "_ytdlp_inproc", AsyncMock(side_effect=AssertionError("yt-dlp must not run")))

    with pytest.raises(DownloadError, match="закрытый"):
        await fetch_media_turbo(
            "https://x.com/private_user/status/12345",
            tmp_path,
            "",
            AsyncMock(),
            cookies=ck,
            allow_protected=False,
        )
