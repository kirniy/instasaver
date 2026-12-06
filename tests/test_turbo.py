import asyncio
import hashlib
import io
import json
import os
import time
from pathlib import Path
from types import SimpleNamespace

import aiohttp
from aiohttp import web
import pytest

from instasaver.app import App, url_key
from instasaver.extractors import (
    CookieHealth,
    _ig_embed,
    _parse_embed_context,
    _parse_ig_dash,
    _pick_best_ig_video,
    extract_instagram,
    extract_tiktok_tikwm,
    extract_twitter,
    is_short_or_share_url,
    normalize_social_url,
    parse_instagram_shortcode,
    shortcode_to_media_id,
)
from instasaver.fast_dl import download_many_fast, download_url_fast, fetch_thumbnail_fast
from instasaver.media import FetchResult, playback, run_process
from instasaver.mp4fast import fast_probe_mp4
from instasaver.net import HttpPool


# ---------------------------------------------------------------------------
# 1. mp4fast + playback zero-copy / hvc1 remux
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_mp4fast_and_zero_copy_h264(tmp_path):
    src = tmp_path / 'clip.mp4'
    code, _ = await run_process([
        'ffmpeg', '-nostdin', '-v', 'error', '-y',
        '-f', 'lavfi', '-i', 'color=c=red:s=360x640:d=2',
        '-f', 'lavfi', '-i', 'sine=frequency=440:duration=2',
        '-c:v', 'libx264', '-pix_fmt', 'yuv420p',
        '-c:a', 'aac', '-movflags', '+faststart', '-shortest', str(src),
    ])
    assert code == 0

    info = fast_probe_mp4(src)
    assert info is not None
    assert (info.width, info.height) == (360, 640)
    assert info.vcodec == 'h264'
    assert info.pix_fmt == 'yuv420p'
    assert info.sar_1_1 is True
    assert info.rotation == 0
    assert info.acodecs == ('aac',)
    assert info.faststart is True
    assert info.duration == 2

    # Prefetched CDN thumbnail should be reused with ZERO ffmpeg spawn!
    prefetched = tmp_path / 'cdn_thumb.jpg'
    prefetched.write_bytes(b'\xff\xd8\xff' + b'0' * 100)
    dest, meta, thumb = await playback(src, tmp_path, prefetched_thumb=prefetched)
    assert dest == src  # true zero-copy!
    assert (meta['width'], meta['height']) == (360, 640)
    assert thumb == prefetched


@pytest.mark.asyncio
async def test_mp4fast_non_faststart_and_hevc_remux(tmp_path, monkeypatch):
    src = tmp_path / 'tiktok_hevc.mp4'
    code, _ = await run_process([
        'ffmpeg', '-nostdin', '-v', 'error', '-y',
        '-f', 'lavfi', '-i', 'color=c=green:s=240x426:d=1',
        '-f', 'lavfi', '-i', 'sine=frequency=520:duration=1',
        '-c:v', 'libx265', '-pix_fmt', 'yuv420p', '-tag:v', 'hev1',
        '-c:a', 'aac', '-shortest', str(src),
    ])
    assert code == 0

    info = fast_probe_mp4(src)
    assert info is not None
    assert info.vcodec == 'hevc'
    assert info.vtag == 'hev1'
    assert info.pix_fmt == 'yuv420p'
    assert info.faststart is False

    # Default PREVIEW_ALLOW_HEVC=1 -> fast -c copy -tag:v hvc1 -movflags +faststart
    monkeypatch.setenv('PREVIEW_ALLOW_HEVC', '1')
    dest, meta, thumb = await playback(src, tmp_path)
    assert dest is not None and dest != src
    out_info = fast_probe_mp4(dest)
    assert out_info is not None
    assert out_info.vcodec == 'hevc'
    assert out_info.vtag == 'hvc1'
    assert out_info.faststart is True
    assert thumb is not None and thumb.is_file()

    # Decode check with ffmpeg -xerror
    vcode, _ = await run_process(['ffmpeg', '-nostdin', '-v', 'error', '-xerror', '-i', str(dest), '-f', 'null', '-'])
    assert vcode == 0

    # With PREVIEW_ALLOW_HEVC=0 -> transcodes to H.264
    monkeypatch.setenv('PREVIEW_ALLOW_HEVC', '0')
    dest2, meta2, _ = await playback(src, tmp_path, stem='h264_out')
    assert dest2 is not None
    out2 = fast_probe_mp4(dest2)
    assert out2 is not None and out2.vcodec == 'h264' and out2.faststart is True


def test_mp4fast_rejects_non_mp4(tmp_path):
    bad = tmp_path / 'not_mp4.bin'
    bad.write_bytes(b'not an mp4 file at all' * 10)
    assert fast_probe_mp4(bad) is None


# ---------------------------------------------------------------------------
# 2. fast_dl: parallel Range, edge-case fallbacks, SSRF & cross-origin headers
# ---------------------------------------------------------------------------

class _LoopbackPool(HttpPool):
    """Test-only HttpPool allowing local aiohttp test server connections."""

    @property
    def aio(self) -> aiohttp.ClientSession:
        if self._aio is None or self._aio.closed:
            self._aio = aiohttp.ClientSession()
        return self._aio

    async def safe_get(self, url: str, *, headers=None, max_redirects: int = 8, timeout=None):
        return await self.aio.get(url, headers=headers, allow_redirects=True, timeout=timeout)


@pytest.mark.asyncio
async def test_fast_dl_parallel_range_and_fallbacks(tmp_path, monkeypatch):
    payload_big = os.urandom(3 * 1024 * 1024 + 137)   # 3.0 MiB + odd tail
    payload_small = os.urandom(128 * 1024)             # 128 KiB (1-RTT)
    sha_big = hashlib.sha256(payload_big).hexdigest()
    sha_small = hashlib.sha256(payload_small).hexdigest()

    range_hits = []
    seen_headers = {}

    async def handle_big(req: web.Request):
        rh = req.headers.get('Range')
        if rh and rh.startswith('bytes='):
            s_str, e_str = rh[6:].split('-', 1)
            s = int(s_str)
            e = int(e_str) if e_str else len(payload_big) - 1
            e = min(e, len(payload_big) - 1)
            range_hits.append((s, e))
            return web.Response(
                status=206,
                body=payload_big[s:e + 1],
                headers={
                    'Content-Range': f'bytes {s}-{e}/{len(payload_big)}',
                    'Content-Type': 'video/mp4',
                },
            )
        return web.Response(status=200, body=payload_big, headers={'Content-Type': 'video/mp4'})

    async def handle_small(req: web.Request):
        seen_headers[req.path] = req.headers.get('X-Slide-Header', '')
        rh = req.headers.get('Range')
        if rh and rh.startswith('bytes='):
            s_str, e_str = rh[6:].split('-', 1)
            s, e = int(s_str), min(int(e_str), len(payload_small) - 1)
            return web.Response(
                status=206,
                body=payload_small[s:e + 1],
                headers={
                    'Content-Range': f'bytes {s}-{e}/{len(payload_small)}',
                    'Content-Type': 'image/jpeg',
                },
            )
        return web.Response(status=200, body=payload_small, headers={'Content-Type': 'image/jpeg'})

    async def handle_star_206(req: web.Request):
        # Broken CDN: sends 206 with unknown total `/*` on Range, full 200 without Range
        if 'Range' in req.headers:
            return web.Response(
                status=206,
                body=payload_small[:4096],
                headers={'Content-Range': 'bytes 0-4095/*', 'Content-Type': 'video/mp4'},
            )
        return web.Response(status=200, body=payload_small, headers={'Content-Type': 'video/mp4'})

    async def handle_flaky_range(req: web.Request):
        # Honors bytes=0-... as 206, but ignores Range (returns 200) on non-zero offsets!
        rh = req.headers.get('Range')
        if rh and rh.startswith('bytes=0-'):
            e = min(int(rh.split('-')[1]), len(payload_big) - 1)
            return web.Response(
                status=206,
                body=payload_big[:e + 1],
                headers={'Content-Range': f'bytes 0-{e}/{len(payload_big)}', 'Content-Type': 'video/mp4'},
            )
        return web.Response(status=200, body=payload_big, headers={'Content-Type': 'video/mp4'})

    async def handle_416(req: web.Request):
        if 'Range' in req.headers:
            return web.Response(status=416)
        return web.Response(status=200, body=payload_small, headers={'Content-Type': 'video/mp4'})

    async def handle_thumb(req: web.Request):
        from PIL import Image
        img = Image.new('RGB', (1200, 1600), color=(40, 120, 200))
        buf = io.BytesIO()
        img.save(buf, format='PNG')
        return web.Response(status=200, body=buf.getvalue(), headers={'Content-Type': 'image/png'})

    app = web.Application()
    app.router.add_get('/big.mp4', handle_big)
    app.router.add_get('/small1.jpg', handle_small)
    app.router.add_get('/small2.jpg', handle_small)
    app.router.add_get('/star206.mp4', handle_star_206)
    app.router.add_get('/flaky.mp4', handle_flaky_range)
    app.router.add_get('/r416.mp4', handle_416)
    app.router.add_get('/thumb.png', handle_thumb)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f'http://127.0.0.1:{port}'

    monkeypatch.setattr('instasaver.fast_dl.validate_url', lambda u: u)
    pool = _LoopbackPool()
    try:
        # 1. Parallel multi-range download (>1 MiB)
        out_big = await download_url_fast(f'{base}/big.mp4', tmp_path / 'big.mp4', pool=pool, concurrency=4)
        assert hashlib.sha256(out_big.read_bytes()).hexdigest() == sha_big
        assert len(range_hits) >= 2

        # 2. Small 1-RTT download
        out_sm = await download_url_fast(f'{base}/small1.jpg', tmp_path / 'sm.jpg', pool=pool)
        assert hashlib.sha256(out_sm.read_bytes()).hexdigest() == sha_small

        # 3. Ambiguous 206 with `/*` re-fetches full 200 OK instead of truncating
        out_star = await download_url_fast(f'{base}/star206.mp4', tmp_path / 'star.mp4', pool=pool)
        assert hashlib.sha256(out_star.read_bytes()).hexdigest() == sha_small

        # 4. Flaky CDN returning 200 on non-zero Range falls back cleanly without corruption!
        out_flaky = await download_url_fast(f'{base}/flaky.mp4', tmp_path / 'flaky.mp4', pool=pool)
        assert hashlib.sha256(out_flaky.read_bytes()).hexdigest() == sha_big

        # 5. 416 fallback to 200 OK
        out_416 = await download_url_fast(f'{base}/r416.mp4', tmp_path / 'r416.mp4', pool=pool)
        assert hashlib.sha256(out_416.read_bytes()).hexdigest() == sha_small

        # 6. Overflow guard cleans up .part file
        with pytest.raises(OverflowError):
            await download_url_fast(f'{base}/big.mp4', tmp_path / 'cap.mp4', pool=pool, max_bytes=1024)
        assert not (tmp_path / 'cap.mp4.part').exists()

        # 7. Carousel download_many_fast preserves order + per-item headers
        paths = await download_many_fast(
            [
                (f'{base}/small1.jpg', '01.jpg', {'X-Slide-Header': 'slide-1'}),
                (f'{base}/small2.jpg', '02.jpg', {'X-Slide-Header': 'slide-2'}),
            ],
            tmp_path / 'car',
            pool=pool,
        )
        assert [p.name for p in paths] == ['01.jpg', '02.jpg']
        assert seen_headers['/small1.jpg'] == 'slide-1'
        assert seen_headers['/small2.jpg'] == 'slide-2'

        # 8. In-process Pillow thumbnail resize (<=320px, JPEG <200KB)
        th = await fetch_thumbnail_fast(f'{base}/thumb.png', tmp_path / 'th.jpg', pool=pool)
        assert th is not None and th.is_file() and th.stat().st_size < 200_000
        from PIL import Image
        with Image.open(th) as im:
            assert max(im.size) <= 320
            assert im.format == 'JPEG'
    finally:
        await pool.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_safe_get_blocks_private_redirect_and_strips_cross_origin_cookie(monkeypatch):
    pool = HttpPool()
    calls = []

    class FakeResp:
        def __init__(self, status, headers=None):
            self.status = status
            self.headers = headers or {}
            self.released = False

        def release(self):
            self.released = True

    class FakeAio:
        closed = False

        async def get(self, url, headers=None, allow_redirects=False, timeout=None):
            calls.append((url, dict(headers or {})))
            if url == 'https://a.example/go-local':
                return FakeResp(302, {'Location': 'http://127.0.0.1/secret'})
            if url == 'https://a.example/cross':
                return FakeResp(302, {'Location': 'https://cdn.other.example/file.mp4'})
            return FakeResp(200)

        async def close(self):
            pass

    pool._aio = FakeAio()

    # SSRF redirect to loopback MUST be blocked
    with pytest.raises(ValueError):
        await pool.safe_get('https://a.example/go-local')

    # Cross-origin redirect MUST strip Cookie & Authorization
    resp = await pool.safe_get(
        'https://a.example/cross',
        headers={'Cookie': 'secret=1', 'Authorization': 'Bearer x', 'Referer': 'https://a.example/'},
    )
    assert resp.status == 200
    assert calls[-1][0] == 'https://cdn.other.example/file.mp4'
    assert 'Cookie' not in calls[-1][1]
    assert 'Authorization' not in calls[-1][1]
    assert calls[-1][1].get('Referer') == 'https://a.example/'


# ---------------------------------------------------------------------------
# 3. Native extractors + CookieHealth breaker
# ---------------------------------------------------------------------------

def test_instagram_helpers():
    assert shortcode_to_media_id('DgfmtkziCwe') == '4044121248065137694'
    assert shortcode_to_media_id('B') == '1'
    assert shortcode_to_media_id('bad!code') == ''
    assert parse_instagram_shortcode('https://www.instagram.com/p/DgfmtkziCwe/?img_index=2&bqrl=xyz') == 'DgfmtkziCwe'
    assert parse_instagram_shortcode('https://instagram.com/vlassovaa_tanya/p/DgfmtkziCwe/') == 'DgfmtkziCwe'
    assert parse_instagram_shortcode('https://www.instagram.com/reels/DgbJ9v7ocVO/') == 'DgbJ9v7ocVO'
    assert parse_instagram_shortcode('https://ddinstagram.com/reel/DgbJ9v7ocVO/') == 'DgbJ9v7ocVO'
    assert parse_instagram_shortcode('https://www.instagram.com/vlassovaa_tanya/') is None

    assert normalize_social_url('https://fxtwitter.com/a/status/123?s=20') == 'https://x.com/a/status/123?s=20'
    assert normalize_social_url('https://ddinstagram.com/p/ABC/') == 'https://www.instagram.com/p/ABC/'
    assert is_short_or_share_url('https://vt.tiktok.com/ZSs7vJaLS/') is True
    assert is_short_or_share_url('https://www.instagram.com/share/reel/BAKc123/') is True
    assert is_short_or_share_url('https://www.youtube.com/watch?v=abc') is False


def test_ig_dash_and_video_tiebreak():
    mpd = '''<MPD xmlns="urn:mpeg:dash:schema:mpd:2011">
      <Period>
        <AdaptationSet>
          <Representation mimeType="video/mp4" codecs="vp09.00.31.08" bandwidth="3000000" width="1080" height="1920">
            <BaseURL>https://cdn.example/vp9.mp4</BaseURL>
          </Representation>
          <Representation mimeType="video/mp4" codecs="avc1.64002a" bandwidth="2000000" width="1080" height="1920">
            <BaseURL>https://cdn.example/h264.mp4</BaseURL>
          </Representation>
          <Representation mimeType="audio/mp4" codecs="mp4a.40.2" bandwidth="128000">
            <BaseURL>https://cdn.example/aac.m4a</BaseURL>
          </Representation>
        </AdaptationSet>
      </Period>
    </MPD>'''
    vu, au, w, h = _parse_ig_dash(mpd)
    assert vu == 'https://cdn.example/h264.mp4'
    assert au == 'https://cdn.example/aac.m4a'
    assert (w, h) == (1080, 1920)

    # Equal-area tie MUST NOT raise TypeError and prefers type 101
    node = {
        'video_versions': [
            {'type': 102, 'width': 720, 'height': 1280, 'url': 'https://cdn.example/v102.mp4'},
            {'type': 101, 'width': 720, 'height': 1280, 'url': 'https://cdn.example/v101.mp4'},
            {'type': 101, 'width': 720, 'height': 1280, 'url': 'https://cdn.example/v101_b.mp4'},
        ],
    }
    vu2, au2, w2, h2 = _pick_best_ig_video(node)
    assert vu2 == 'https://cdn.example/v101.mp4' and au2 == '' and (w2, h2) == (720, 1280)

    # VP9-only DASH must NOT override progressive H.264 (avoids 30s CPU transcode!)
    vp9_only_mpd = '''<MPD xmlns="urn:mpeg:dash:schema:mpd:2011">
      <Period><AdaptationSet>
        <Representation mimeType="video/mp4" codecs="vp09.00.40.08" bandwidth="2500000" width="1080" height="1920">
          <BaseURL>https://cdn.example/vp9_1080.mp4</BaseURL>
        </Representation>
        <Representation mimeType="audio/mp4" codecs="mp4a.40.5" bandwidth="72000">
          <BaseURL>https://cdn.example/aac.m4a</BaseURL>
        </Representation>
      </AdaptationSet></Period>
    </MPD>'''
    node_vp9 = {
        'video_versions': [{'type': 101, 'url': 'https://cdn.example/prog_h264.mp4'}],
        'video_dash_manifest': vp9_only_mpd,
    }
    vu3, au3, _, _ = _pick_best_ig_video(node_vp9)
    assert vu3 == 'https://cdn.example/prog_h264.mp4' and au3 == ''
    # Still uses VP9 DASH if no progressive H.264 exists at all
    vu4, au4, _, _ = _pick_best_ig_video({'video_dash_manifest': vp9_only_mpd})
    assert vu4 == 'https://cdn.example/vp9_1080.mp4' and au4 == 'https://cdn.example/aac.m4a'


def test_embed_context_parser():
    inner = json.dumps({'gql_data': {'shortcode_media': {'is_video': False, 'display_url': 'https://cdn.example/a.jpg'}}})
    # Single-escaped JSON string inside JS object
    escaped = json.dumps(inner)[1:-1]
    html_page = f'<script>var x = {{"contextJSON":"{escaped}"}};</script>'
    ctx = _parse_embed_context(html_page)
    assert ctx['gql_data']['shortcode_media']['display_url'] == 'https://cdn.example/a.jpg'

    # Double-escaped JSON string (actual Instagram embed/captioned format)
    double_escaped = json.dumps(json.dumps({'contextJSON': inner}))[1:-1]
    ctx2 = _parse_embed_context(f'<script>"{double_escaped}"</script>')
    assert ctx2['gql_data']['shortcode_media']['display_url'] == 'https://cdn.example/a.jpg'


@pytest.mark.asyncio
async def test_ig_embed_rejects_video_without_video_url_and_polaris_fallback():
    class FakeCurlResp:
        def __init__(self, status, text='', data=None):
            self.status_code = status
            self.text = text
            self._data = data

        def json(self):
            return self._data

    # Case 1: Embed has GraphVideo WITHOUT video_url -> must return None (never poster!)
    inner_bad = json.dumps({
        'gql_data': {'shortcode_media': {'__typename': 'GraphVideo', 'is_video': True, 'display_url': 'https://cdn.example/poster.jpg'}}
    })
    html_bad = f'{{"contextJSON":{json.dumps(inner_bad)}}}'
    fake_pool_bad = SimpleNamespace(curl=SimpleNamespace(get=lambda *a, **kw: asyncio.sleep(0, FakeCurlResp(200, html_bad))))
    assert await _ig_embed(fake_pool_bad, 'DgbJ9v7ocVO') is None

    # Case 2: Age-18+ club post where Polaris returns empty, Embed returns full video_url!
    inner_ok = json.dumps({
        'gql_data': {
            'shortcode_media': {
                '__typename': 'GraphVideo', 'is_video': True,
                'video_url': 'https://cdn.example/club.mp4',
                'display_url': 'https://cdn.example/club.jpg',
                'dimensions': {'width': 1080, 'height': 1920},
                'owner': {'username': 'vpiska_party', 'full_name': 'VPISKA'},
                'edge_media_to_caption': {'edges': [{'node': {'text': 'Tonight!'}}]},
            }
        }
    })
    html_ok = f'"LSD",[],{{"token":"TOK123"}} {{"contextJSON":{json.dumps(inner_ok)}}}'

    async def fake_get(*a, **kw):
        return FakeCurlResp(200, html_ok)

    async def fake_post(*a, **kw):
        return FakeCurlResp(200, data={'data': {'xig_polaris_media': {'if_not_gated_logged_out': None}}})

    fake_pool_ok = SimpleNamespace(curl=SimpleNamespace(get=fake_get, post=fake_post))
    post = await extract_instagram('https://www.instagram.com/reel/DgKdTbSIdUK/', fake_pool_ok)
    assert post is not None
    assert post.engine == 'ig_embed'
    assert len(post.items) == 1 and post.items[0].url == 'https://cdn.example/club.mp4'
    assert post.metadata['username'] == 'vpiska_party'
    assert post.metadata['description'] == 'Tonight!'


@pytest.mark.asyncio
async def test_extract_twitter_and_tikwm():
    fx_payload = {
        'tweet': {
            'id': '2127549228465435079',
            'text': 'Look at this clip',
            'likes': 42,
            'views': 9001,
            'replies': 3,
            'created_timestamp': 1760000000,
            'author': {'screen_name': 'llmjunky', 'name': 'LLM Junky'},
            'media': {
                'all': [
                    {
                        'type': 'video', 'width': 1280, 'height': 720, 'duration': 15.4,
                        'thumbnail_url': 'https://pbs.twimg.com/thumb.jpg',
                        'variants': [
                            {'content_type': 'video/mp4', 'bitrate': 832000, 'url': 'https://video.twimg.com/low.mp4'},
                            {'content_type': 'video/mp4', 'bitrate': 2176000, 'url': 'https://video.twimg.com/hd.mp4'},
                        ],
                    },
                    {'type': 'photo', 'url': 'https://pbs.twimg.com/media/ABC.jpg', 'width': 1000, 'height': 800},
                ],
                'videos': [{'duration': 15.4}],
            },
        }
    }

    class FakeAioResp:
        status = 200
        async def json(self, content_type=None):
            return fx_payload
        def release(self):
            pass

    tw_pool = SimpleNamespace(safe_get=lambda *a, **kw: asyncio.sleep(0, FakeAioResp()))
    tw = await extract_twitter('https://x.com/llmjunky/status/2127549228465435079', tw_pool)
    assert tw is not None and tw.engine == 'fxtwitter'
    assert tw.items[0].url == 'https://video.twimg.com/hd.mp4'
    assert tw.items[1].url == 'https://pbs.twimg.com/media/ABC.jpg?name=orig'
    assert tw.metadata['duration'] == 15

    # TikWM slideshow test
    tikwm_payload = {
        'code': 0,
        'data': {
            'id': '755512345',
            'title': 'Photo dump',
            'images': ['https://cdn.tt/1.jpg', 'https://cdn.tt/2.jpg'],
            'author': {'unique_id': 'creator1', 'nickname': 'Creator One'},
            'play_count': 12000,
            'digg_count': 500,
        },
    }

    class FakeTikResp:
        status_code = 200
        def json(self):
            return tikwm_payload

    tt_pool = SimpleNamespace(curl=SimpleNamespace(post=lambda *a, **kw: asyncio.sleep(0, FakeTikResp())))
    tt = await extract_tiktok_tikwm('https://www.tiktok.com/@creator1/photo/755512345', tt_pool)
    assert tt is not None and tt.engine == 'tikwm'
    assert [it.url for it in tt.items] == ['https://cdn.tt/1.jpg', 'https://cdn.tt/2.jpg']


def test_cookie_health_circuit_breaker(tmp_path):
    cb = CookieHealth(cooldown=60.0)
    f = tmp_path / 'instagram.txt'
    f.write_text('expired')
    assert cb.is_healthy(f) is True
    cb.mark_bad(f)
    assert cb.is_healthy(f) is False
    # Fresh cookie file upload bumps mtime -> recovers immediately without restart!
    st = f.stat()
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
    assert cb.is_healthy(f) is True


# ---------------------------------------------------------------------------
# 4. url_key canonicalization + concurrent App workers + cache fast-lane
# ---------------------------------------------------------------------------

def test_url_key_canonicalization():
    # IG /p/, /reel/, /reels/, /user/p/, ddinstagram, img_index, bqrl all unify
    k1 = url_key('https://www.instagram.com/p/DgfmtkziCwe/?img_index=2&bqrl=NDFpMXJoejVmY2Fp')
    k2 = url_key('https://instagram.com/vlassovaa_tanya/p/DgfmtkziCwe/')
    k3 = url_key('https://www.instagram.com/reels/DgfmtkziCwe/?igsh=abc')
    k4 = url_key('https://ddinstagram.com/reel/DgfmtkziCwe/')
    assert k1 == k2 == k3 == k4 == 'instagram.com/reel/DgfmtkziCwe'

    # YouTube watch, youtu.be, shorts all unify
    y1 = url_key('https://youtu.be/SE1B3N_a7fE?si=abc')
    y2 = url_key('https://www.youtube.com/watch?v=SE1B3N_a7fE&t=12s&si=xyz')
    y3 = url_key('https://m.youtube.com/shorts/SE1B3N_a7fE?feature=share')
    assert y1 == y2 == y3 == 'youtube.com/watch?v=SE1B3N_a7fE'

    # Non-tracking params starting with s/t/a MUST be preserved (exact tracking match!)
    other = url_key('https://example.org/watch?album=5&start=30&title=demo&utm_source=tg&si=drop')
    assert 'album=5' in other and 'start=30' in other and 'title=demo' in other
    assert 'utm_source' not in other and 'si=' not in other


@pytest.mark.asyncio
async def test_concurrent_workers_and_private_cache_isolation(tmp_path, monkeypatch):
    monkeypatch.setenv('DATA_DIR', str(tmp_path))
    monkeypatch.setenv('OWNER_ID', '1')
    monkeypatch.setenv('BOT_TOKEN', 'test')
    monkeypatch.setenv('MAX_CONCURRENT_JOBS', '3')
    monkeypatch.setattr(
        'instasaver.app.shutil.disk_usage',
        lambda _p: SimpleNamespace(total=100_000_000_000, used=10_000_000_000, free=90_000_000_000),
    )

    app = App()
    sent_calls = []

    async def fake_call(method, **params):
        sent_calls.append((method, params))
        if method == 'sendDocument':
            return {'message_id': len(sent_calls), 'document': {'file_id': f'doc_{len(sent_calls)}'}}
        if method == 'sendPhoto':
            return {'message_id': len(sent_calls), 'photo': [{'file_id': f'ph_{len(sent_calls)}'}]}
        return {'message_id': len(sent_calls)}

    app.tg.call = fake_call
    app.tg.quiet = fake_call
    app.tg.draft = lambda *a, **kw: asyncio.sleep(0)

    # 1. Verify private cache isolation on fast-lane handle()
    key = url_key('https://www.instagram.com/p/PRIVATE1234/')
    payload = {
        'items': [['photo', 'fid_secret', {}]],
        'card': ['<b>@owner</b>'],
        'info': {'creator': '@owner', 'site': 'instagram'},
    }
    app.store.remember(key, 'video', 1, True, payload)

    # Non-owner (user=2) must NOT get owner's private cached post via fast-lane
    await app.handle({
        'update_id': 10,
        'message': {
            'chat': {'id': 2, 'type': 'private'}, 'from': {'id': 2}, 'message_id': 100,
            'text': 'https://www.instagram.com/p/PRIVATE1234/',
        },
    })
    assert not any(m == 'sendPhoto' and p.get('photo') == 'fid_secret' for m, p in sent_calls)

    # Owner (user=1) DOES get instant fast-lane replay!
    await app.handle({
        'update_id': 11,
        'message': {
            'chat': {'id': 1, 'type': 'private'}, 'from': {'id': 1}, 'message_id': 101,
            'text': 'https://www.instagram.com/p/PRIVATE1234/',
        },
    })
    await asyncio.sleep(0.05)
    assert any(m == 'sendPhoto' and p.get('photo') == 'fid_secret' and p.get('chat_id') == 1 for m, p in sent_calls)

    # 2. Verify 3 concurrent jobs run simultaneously with isolated _JobCtx
    overlap_max = 0
    active_now = 0

    async def fake_download(job, folder, cancel_ev):
        nonlocal overlap_max, active_now
        active_now += 1
        overlap_max = max(overlap_max, active_now)
        await asyncio.sleep(0.08)
        active_now -= 1
        f = folder / f'item_{job["id"]}.jpg'
        f.write_bytes(b'\xff\xd8\xff' + b'x' * 64)
        return FetchResult(files=[f], engine='test_fast', resolved_url=job['url'])

    app.download = fake_download
    jobs = []
    for i in range(3):
        m = {'chat': {'id': 1}, 'from': {'id': 1}, 'message_id': 200 + i}
        j = app.store.add(20 + i, m, f'https://example.org/p/{i}.jpg', 'document')
        app.store.execute('UPDATE jobs SET status_message=? WHERE id=?', (300 + i, j['id']))
        jobs.append(app.store.db.execute('SELECT * FROM jobs WHERE id=?', (j['id'],)).fetchone())

    await asyncio.gather(*(app.process(j) for j in jobs))
    assert overlap_max == 3
    for j in jobs:
        row = app.store.db.execute('SELECT state FROM jobs WHERE id=?', (j['id'],)).fetchone()
        assert row['state'] == 'done'

    await app.tg.close()


# ---------------------------------------------------------------------------
# 5. Security & correctness regression tests (from adversarial audit)
# ---------------------------------------------------------------------------

def test_audit_ssrf_and_cookie_header_hygiene():
    from instasaver.media import _ytdlp_cookie_header
    from instasaver.net import validate_url

    # Multicast and NAT64-wrapped loopback MUST be rejected
    for bad in ('http://224.0.0.1/x', 'http://[64:ff9b::127.0.0.1]/x', 'http://[::ffff:127.0.0.1]/x'):
        with pytest.raises(ValueError):
            validate_url(bad)

    # HttpPool.curl MUST fail closed without SSRF proxy
    pool_no_proxy = HttpPool(None)
    with pytest.raises(RuntimeError):
        _ = pool_no_proxy.curl

    # yt-dlp Set-Cookie string must be stripped to name=value pairs scoped per-cookie (even on one line!)
    raw = 'other=secret; Domain=.youtube.com; Path=/; session=abc123; Domain=.googlevideo.com; Path=/; Secure; HttpOnly; SameSite=None; third=nope; Domain=.doubleclick.net'
    assert _ytdlp_cookie_header(raw, 'https://rr1.googlevideo.com/videoplayback') == 'session=abc123'
    assert _ytdlp_cookie_header(raw, 'https://www.youtube.com/watch') == 'other=secret'
    assert _ytdlp_cookie_header(raw, 'https://cdn.unrelated.example/file.mp4') == ''


@pytest.mark.asyncio
async def test_audit_chunked_thumbnail_and_shared_budget(tmp_path, monkeypatch):
    from PIL import Image

    img = Image.new('RGB', (800, 1000))
    # Add noise so JPEG is > 30 KB and definitely spans multiple 4 KB chunks
    img.putdata([(i % 256, (i * 7) % 256, (i * 13) % 256) for i in range(800 * 1000)])
    buf = io.BytesIO()
    img.save(buf, format='JPEG', quality=90)
    jpeg_bytes = buf.getvalue()
    assert len(jpeg_bytes) > 20_000

    seen_thumb_cookie = []

    async def handle_chunked_thumb(req: web.Request):
        seen_thumb_cookie.append(req.headers.get('Cookie'))
        resp = web.StreamResponse(status=200, headers={'Content-Type': 'image/jpeg'})
        await resp.prepare(req)
        for off in range(0, len(jpeg_bytes), 4096):
            await resp.write(jpeg_bytes[off:off + 4096])
            await asyncio.sleep(0.002)
        await resp.write_eof()
        return resp

    blob = os.urandom(60_000)

    async def handle_blob(req: web.Request):
        return web.Response(status=200, body=blob, headers={'Content-Type': 'image/jpeg'})

    app = web.Application()
    app.router.add_get('/thumb.jpg', handle_chunked_thumb)
    app.router.add_get('/b1.jpg', handle_blob)
    app.router.add_get('/b2.jpg', handle_blob)
    app.router.add_get('/b3.jpg', handle_blob)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f'http://127.0.0.1:{port}'

    monkeypatch.setattr('instasaver.fast_dl.validate_url', lambda u: u)
    pool = _LoopbackPool()
    try:
        # Multi-chunk thumbnail downloads completely and strips Cookie header
        th = await fetch_thumbnail_fast(
            f'{base}/thumb.jpg', tmp_path / 'chunked_th.jpg',
            pool=pool, headers={'Cookie': 'owner=secret', 'Referer': 'https://instagram.com/'},
        )
        assert th is not None and th.is_file() and th.stat().st_size < 200_000
        assert seen_thumb_cookie == [None]

        # Shared collective budget across 3x 60 KB slides with 100 KB total cap MUST raise OverflowError
        with pytest.raises(OverflowError):
            await download_many_fast(
                [(f'{base}/b1.jpg', '1.jpg'), (f'{base}/b2.jpg', '2.jpg'), (f'{base}/b3.jpg', '3.jpg')],
                tmp_path / 'budget_test', pool=pool, max_bytes=100_000, concurrency=3,
            )
    finally:
        await pool.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_audit_mp4fast_rejects_mov_and_multitrack(tmp_path):
    # QuickTime .mov must return None (never zero-copied as MP4)
    mov = tmp_path / 'clip.mov'
    code, _ = await run_process([
        'ffmpeg', '-nostdin', '-v', 'error', '-y',
        '-f', 'lavfi', '-i', 'color=c=blue:s=180x320:d=1',
        '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', str(mov),
    ])
    assert code == 0
    assert fast_probe_mp4(mov) is None

    # Multi-video-track MP4 must return None
    multi = tmp_path / 'multi.mp4'
    code2, _ = await run_process([
        'ffmpeg', '-nostdin', '-v', 'error', '-y',
        '-f', 'lavfi', '-i', 'color=c=red:s=64x64:d=1',
        '-f', 'lavfi', '-i', 'color=c=blue:s=360x640:d=1',
        '-map', '0:v', '-map', '1:v',
        '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', str(multi),
    ])
    assert code2 == 0
    assert fast_probe_mp4(multi) is None

