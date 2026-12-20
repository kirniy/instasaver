"""Tests for resilient Instagram multi-tier fallback cascade (429 cooldown + distributed mirrors)."""
from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from instasaver import extractors, media
from instasaver.extractors import (
    ExtractedPost,
    MediaItem,
    _build_mirror_post,
    _parse_mirror_author,
    _parse_og_metas,
    clear_ig_direct_cooldown,
    ig_direct_in_cooldown,
    trip_ig_direct_cooldown,
)
from instasaver.media import DownloadError, fetch_media_turbo


@pytest.fixture(autouse=True)
def _reset_ig_cooldown():
    clear_ig_direct_cooldown()
    yield
    clear_ig_direct_cooldown()


def test_parse_og_metas_and_author_and_video_guard():
    html = (
        '<meta property="og:title" content="СВЯТ | УЧУ ТАНЦЕВАТЬ (@svyat_natural_beat)"/>'
        '<meta content="https://www.fxinstagram.com/video/DhA5GxIixc3.mp4" property="og:video"/>'
        '<meta property="og:video:width" content="720"/>'
        '<meta property="og:video:height" content="1280"/>'
        '<meta property="og:image" content="https://scontent-fra3-2.cdninstagram.com/thumb.jpg"/>'
        '<meta property="og:pubdate" content="2026-12-16T15:13:17.000Z"/>'
        '<meta property="og:description" content="Селекта &amp; Легенды"/>'
    )
    metas = _parse_og_metas(html)
    assert metas["og:video"] == "https://www.fxinstagram.com/video/DhA5GxIixc3.mp4"
    assert metas["og:description"] == "Селекта & Легенды"
    assert _parse_mirror_author(metas["og:title"]) == ("svyat_natural_beat", "СВЯТ | УЧУ ТАНЦЕВАТЬ")

    post = _build_mirror_post("ig_fxinstagram", "DhA5GxIixc3", metas, "https://www.fxinstagram.com/reel/DhA5GxIixc3/")
    assert post is not None
    assert post.items[0].kind == "video"
    assert post.items[0].width == 720 and post.items[0].height == 1280
    assert post.metadata["username"] == "svyat_natural_beat"
    assert post.metadata["upload_date"] == "20261216"

    # Guard: video card missing og:video must NEVER downgrade to poster JPG
    broken_vid_html = (
        '<meta property="og:type" content="video.other"/>'
        '<meta property="og:image" content="https://scontent-fra3-2.cdninstagram.com/poster.jpg"/>'
    )
    assert _build_mirror_post("ig_fxinstagram", "DhA5GxIixc3", _parse_og_metas(broken_vid_html), "https://www.fxinstagram.com/reel/DhA5GxIixc3/") is None


@pytest.mark.asyncio
async def test_ig_429_cooldown_routes_directly_to_mirror_cascade_with_failover(tmp_path, monkeypatch):
    # Simulate direct IP 429 cooldown: extract_instagram skips direct IG and mirrors take over!
    trip_ig_direct_cooldown(180.0, reason="test 429")
    assert ig_direct_in_cooldown() is True

    out_mp4 = tmp_path / "media.mp4"
    out_mp4.write_bytes(b"real-mp4-data")

    # Mirror 1 (fxinstagram) returns a post whose download fails with 502;
    # Mirror 2 (uuinstagram) succeeds cleanly!
    m1_post = ExtractedPost(
        engine="ig_fxinstagram", site="instagram",
        items=[MediaItem(url="https://www.fxinstagram.com/video/DhA5GxIixc3.mp4", kind="video", ext=".mp4")],
        metadata={"id": "DhA5GxIixc3"},
    )
    m2_post = ExtractedPost(
        engine="ig_uuinstagram", site="instagram",
        items=[MediaItem(url="https://scontent.cdninstagram.com/o1/v/real.mp4", kind="video", ext=".mp4")],
        metadata={"id": "DhA5GxIixc3"},
    )
    m1_fn = AsyncMock(return_value=m1_post)
    m2_fn = AsyncMock(return_value=m2_post)
    m3_fn = AsyncMock(side_effect=AssertionError("Mirror 3 should not be needed after Mirror 2 succeeds"))
    monkeypatch.setattr(media, "IG_MIRROR_EXTRACTORS", (("ig_fxinstagram", m1_fn), ("ig_uuinstagram", m2_fn), ("ig_kkinstagram", m3_fn)))

    calls = []

    async def _fake_materialize(post, folder, pool, progress):
        calls.append(post.engine)
        if post.engine == "ig_fxinstagram":
            raise DownloadError("HTTP 502")
        return [out_mp4], None

    monkeypatch.setattr(media, "_materialize_post", _fake_materialize)
    monkeypatch.setattr(media, "_ytdlp_inproc", AsyncMock(side_effect=AssertionError("yt-dlp must not run")))

    res = await fetch_media_turbo(
        "https://www.instagram.com/reel/DhA5GxIixc3/?knvt=YjZoMmJobXV6ZHdl",
        tmp_path, "", AsyncMock(),
    )
    assert res.engine == "ig_uuinstagram"
    assert res.files == [out_mp4]
    assert calls == ["ig_fxinstagram", "ig_uuinstagram"]
    assert m1_fn.await_count == 1 and m2_fn.await_count == 1


@pytest.mark.asyncio
async def test_extract_instagram_is_sequential_so_polaris_success_never_hits_embed(monkeypatch):
    pol_post = ExtractedPost(
        engine="ig_polaris", site="instagram",
        items=[MediaItem(url="https://scontent.cdninstagram.com/v.mp4", kind="video", ext=".mp4")],
        metadata={"id": "DhA5GxIixc3"},
    )
    monkeypatch.setattr(extractors, "_ig_polaris", AsyncMock(return_value=pol_post))
    embed_mock = AsyncMock(side_effect=AssertionError("_ig_embed should NOT be called when _ig_polaris succeeds"))
    monkeypatch.setattr(extractors, "_ig_embed", embed_mock)

    got = await extractors.extract_instagram("https://www.instagram.com/reel/DhA5GxIixc3/", pool=object())
    assert got is pol_post
    assert embed_mock.await_count == 0


def test_audit_regressions_false_429_share_url_grid_and_host_allowlist():
    # 1. Valid 200 JSON containing digits "429" inside a media_id must NOT trip rate-limit!
    ok_json = {"data": {"xig_polaris_media": {"if_not_gated_logged_out": {"id": "3585258042963233335"}}}}
    assert extractors._looks_like_ig_rate_limit(200, '{"id":"3585258042963233335"}', parsed_json=ok_json) is False
    # Structured GraphQL rate-limit error (code 1675004) MUST trip!
    rl_json = {"errors": [{"message": "Rate limit exceeded", "code": 1675004}]}
    assert extractors._looks_like_ig_rate_limit(200, "", parsed_json=rl_json) is True
    assert extractors._looks_like_ig_rate_limit(429, "") is True

    # 2. /share/reel/<token>/ must NOT be misparsed as shortcode!
    assert extractors.parse_instagram_shortcode("https://www.instagram.com/share/reel/BA12345678/") is None
    assert extractors.parse_instagram_shortcode("https://www.fxinstagram.com/reel/DhA5GxIixc3/") == "DhA5GxIixc3"
    assert extractors.parse_instagram_shortcode("https://www.uuinstagram.com/p/BsOGulcndj-/") == "BsOGulcndj-"

    # 3. Carousel /grid/ thumbnail must NEVER be returned as a fake single photo
    grid_metas = {"og:image": "https://www.uuinstagram.com/grid/DhA5GxIixc3"}
    assert _build_mirror_post("ig_uuinstagram", "DhA5GxIixc3", grid_metas, "https://www.uuinstagram.com/p/DhA5GxIixc3/") is None

    # 4. Untrusted arbitrary external domain in og:video must be rejected
    evil_metas = {"og:video": "https://evil.example.com/fake.mp4"}
    assert _build_mirror_post("ig_fxinstagram", "DhA5GxIixc3", evil_metas, "https://www.fxinstagram.com/reel/DhA5GxIixc3/") is None
