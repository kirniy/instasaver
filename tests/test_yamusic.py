"""Yandex Music native engine tests: parse, sign, signed file-info, download flow."""
import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import re
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web

from instasaver.app import is_yamusic_url
from instasaver.media import DownloadError, fetch_media_turbo
from instasaver.net import HttpPool
from instasaver import yamusic
from instasaver.yamusic import (
    YandexMusicClient,
    YandexMusicError,
    _sign,
    cover_url,
    download_yamusic,
    is_yamusic_host,
    parse_link,
    write_tags,
)

TRACK = {
    'id': '151528463', 'realId': '151528463', 'title': 'The Storm',
    'durationMs': 264500, 'available': True,
    'artists': [{'id': 1560090, 'name': 'The Oceans'}],
    'albums': [{'id': 42147466, 'title': 'The Storm', 'year': 2016, 'trackCount': 2,
                'coverUri': 'avatars.yandex.net/get-music-content/ee424851.a.42147466-1/%%',
                'trackPosition': {'volume': 1, 'index': 1}}],
    'coverUri': 'avatars.yandex.net/get-music-content/ee424851.a.42147466-1/%%',
}
TRACK2 = {
    'id': '151528465', 'realId': '151528465', 'title': 'Your Light',
    'durationMs': 250210, 'available': True,
    'artists': [{'id': 1560090, 'name': 'The Oceans'}],
    'albums': [{'id': 42147466, 'title': 'The Storm', 'year': 2016, 'trackCount': 2,
                'coverUri': 'avatars.yandex.net/get-music-content/ee424851.a.42147466-1/%%',
                'trackPosition': {'volume': 1, 'index': 2}}],
}
def _silent_mp3():
    """Real 192k MPEG-1 Layer III frames (ffmpeg-generated once per session)."""
    import subprocess
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        out = Path(d) / 's.mp3'
        subprocess.run(
            ['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'anullsrc=r=44100:cl=stereo',
             '-t', '0.3', '-b:a', '192k', '-codec:a', 'libmp3lame', '-y', str(out)],
            check=True, capture_output=True)
        return out.read_bytes()


MP3 = _silent_mp3()


def _id3_len(data: bytes) -> int:
    return 10 + ((data[6] << 21) | (data[7] << 14) | (data[8] << 7) | data[9])


def _audio_of(data: bytes) -> bytes:
    return data[_id3_len(data):] if data.startswith(b'ID3') else data


def _strip_id3(data: bytes) -> bytes:
    return _audio_of(data)


# Yandex CDN mp3s arrive headerless; tag writing must create the tag from scratch
MP3_RAW = _strip_id3(MP3)


def _track_payload(t):
    return dict(t, albums=[dict(t['albums'][0])])


def make_server(state):
    app = web.Application()

    async def tracks(request):
        ids = (request.query.get('ids') or '').split(',')
        res = []
        for composite in ids:
            tid = composite.split(':')[0]
            for t in state['tracks']:
                if str(t['realId']) == tid:
                    res.append(t)
        return web.json_response({'result': res})

    async def album_with_tracks(request):
        return web.json_response({'result': {'id': 42147466, 'title': 'The Storm',
                                             'coverUri': 'avatars.yandex.net/get-music-content/ee424851.a.42147466-1/%%',
                                             'artists': [{'name': 'The Oceans'}],
                                             'volumes': [state['tracks']]}})

    async def playlist(request):
        inner = {
            'track_ids': [{'trackId': t['realId'], 'albumId': 42147466} for t in state['tracks']],
            'title': 'Best of Oceans', 'coverUri': 'avatars.yandex.net/x/%%', 'owner': {'name': 'The Oceans'}}
        return web.json_response({'result': dict(inner, playlist=dict(inner, revision='1'))})

    async def search(request):
        return web.json_response({'result': {'tracks': {'total': 2, 'results': state['tracks']}}})

    async def file_info(request):
        q = request.query
        expected = _sign(int(q['ts']), q['trackId'], q['quality'], q['codecs'], q['transports'])
        if state.get('force_bad_sign') or expected != q.get('sign'):
            return web.json_response(
                {'result': {'name': 'track-download-info-error', 'message': 'bad sign'}}, status=403)
        tid = q['trackId'].split(':')[0]
        if tid in state.get('blocked', set()):
            return web.json_response(
                {'result': {'name': 'track-download-info-error', 'message': 'not-allowed'}}, status=403)
        if state.get('require_cookie') and 'Cookie' not in request.headers:
            return web.json_response(
                {'result': {'name': 'track-download-info-error', 'message': 'not-allowed'}}, status=403)
        quality = 'nq' if 'Cookie' in request.headers else 'smart_preview'
        return web.json_response({'downloadInfo': {
            'trackId': q['trackId'], 'quality': quality, 'codec': 'mp3', 'bitrate': 192,
            'transport': 'raw', 'urls': [f'http://127.0.0.1:{state["port"]}/stream/{tid}.mp3'],
        }})

    async def stream(request):
        body = MP3_RAW  # headerless, exactly like the Yandex CDN
        rng = request.headers.get('Range', '')
        m = re.fullmatch(r'bytes=(\d+)-(\d+)', rng)
        if m:
            start = int(m.group(1))
            end = min(int(m.group(2)), len(body) - 1)
            chunk = body[start:end + 1]
            return web.Response(
                status=206, body=chunk, headers={'Content-Range': f'bytes {start}-{end}/{len(body)}'},
                content_type='audio/mpeg')
        return web.Response(body=body, content_type='audio/mpeg')

    async def cover(request):
        return web.Response(body=b'\xff\xd8\xff\xd9', content_type='image/jpeg')

    app.router.add_get('/tracks', tracks)
    app.router.add_get('/albums/{aid}/with-tracks', album_with_tracks)
    app.router.add_get('/playlists/{pid}', playlist)
    app.router.add_get('/search', search)
    app.router.add_get('/get-file-info', file_info)
    app.router.add_get('/stream/{name}', stream)
    app.router.add_get('/cover', cover)
    return app


@pytest.fixture
async def ym_server():
    state = {'tracks': [_track_payload(TRACK), _track_payload(TRACK2)], 'require_cookie': True}
    app = make_server(state)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    state['port'] = port
    yield state, port
    await runner.cleanup()


@pytest.fixture(autouse=True)
def _allow_loopback_ports(monkeypatch):
    import instasaver.fast_dl
    monkeypatch.setattr(instasaver.fast_dl, 'validate_url', lambda u: u)


def _pool():
    class _LoopbackPool(HttpPool):
        """Test-only HttpPool allowing local aiohttp test server connections."""

        @property
        def aio(self) -> aiohttp.ClientSession:
            if self._aio is None or self._aio.closed:
                self._aio = aiohttp.ClientSession()
            return self._aio

        async def safe_get(self, url, *, headers=None, max_redirects: int = 8, timeout=None):
            return await self.aio.get(url, headers=headers, allow_redirects=True, timeout=timeout)

    return _LoopbackPool()


# ---------------------------------------------------------------------------
# parsing + sign
# ---------------------------------------------------------------------------

def test_parse_link_kinds():
    assert parse_link('https://music.yandex.ru/album/42147466/track/151528463') == ('track', '151528463:42147466')
    assert parse_link('https://music.yandex.ru/album/42147466') == ('album', '42147466')
    assert parse_link('https://music.yandex.ru/playlist/12345.abcdef123456?from=search') == ('playlist', 'abcdef123456')
    with pytest.raises(YandexMusicError):
        parse_link('https://music.yandex.ru/artist/1560090')
    with pytest.raises(YandexMusicError):
        parse_link('https://youtube.com/watch?v=1')


def test_host_detection():
    assert is_yamusic_host('https://music.yandex.ru/album/1')
    assert is_yamusic_host('https://music.yandex.com/album/1')
    assert not is_yamusic_host('https://yandex.ru/music')
    assert not is_yamusic_host('https://music.yandex.ru.evil.com/album/1')
    assert is_yamusic_url('https://music.yandex.ru/album/1/track/2')
    assert not is_yamusic_url('https://api.music.yandex.ru/get-file-info')


def test_sign_recipe_matches_web_client():
    # web client: base64(HMAC-SHA256(secret, ts+trackId+quality+codecs_joined+transport)) minus last char
    ts, track, quality, codecs, transport = 1796995940, '151528463', 'preview', yamusic.CODECS, 'raw'
    expected = base64.b64encode(hmac.new(
        yamusic.SECRET_KEY.encode(),
        f'{ts}{track}{quality}{codecs.replace(",", "")}{transport}'.encode(),
        hashlib.sha256).digest()).decode()[:-1]
    assert _sign(ts, track, quality, codecs, transport) == expected


def test_cookie_header_parses_netscape_file():
    raw = '# Netscape HTTP Cookie File\n# comment\n\n.yandex.ru\tTRUE\t/\tTRUE\t1799999999\tL\tsupersecret\nmusic.yandex.ru\tFALSE\t/\tFALSE\t0\tcsrf_token\tabc123\n'
    assert yamusic.cookie_header(raw) == 'L=supersecret; csrf_token=abc123'
    assert yamusic.cookie_header('L=x; y=1') == 'L=x; y=1'


def test_cover_url_upscale():
    u = cover_url('avatars.yandex.net/get-music-content/x/%%', 800)
    assert u == 'https://avatars.yandex.net/get-music-content/x/800x800'
    assert 'music-avatars.music.yandex.net' not in cover_url('music-avatars.music.yandex.net/x/%%')


# ---------------------------------------------------------------------------
# download flow against a mock signed API
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_download_track_signed_flow_with_cookie(tmp_path, ym_server):
    ym_server[0]['require_cookie'] = True
    pool = _pool()
    try:
        res = await download_yamusic(
            'https://music.yandex.ru/album/42147466/track/151528463', tmp_path,
            pool=pool, cookies='L=abc; Session_id=x', host=f'127.0.0.1:{ym_server[1]}', scheme='http')
        assert res.engine == 'yamusic'
        assert res.private is True
        assert len(res.files) == 1
        f = res.files[0]
        assert f.name == 'The Oceans - The Storm.mp3'
        body = f.read_bytes()
        assert body.startswith(b'ID3') and _audio_of(body) == _audio_of(MP3)  # retagged, audio intact
        assert res.resolved_url == 'https://music.yandex.ru/album/42147466/track/151528463'
        meta = json.loads((tmp_path / 'yamusic.meta.json').read_text())
        assert meta['track'] == 'The Storm' and meta['artist'] == 'The Oceans'
        assert meta['site'] == 'yandexmusic'
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_download_anonymous_without_cookie_is_preview_only(tmp_path, ym_server):
    # server refuses file-info without cookie -> 403 -> no files -> DownloadError
    from instasaver.media import DownloadError as DE
    ym_server[0]['require_cookie'] = True
    pool = _pool()
    try:
        with pytest.raises((DE, YandexMusicError)):
            await download_yamusic(
                'https://music.yandex.ru/album/42147466/track/151528463', tmp_path,
                pool=pool, cookies=None, host=f'127.0.0.1:{ym_server[1]}', scheme='http')
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_download_album_multiple_tracks_skips_blocked(tmp_path, ym_server):
    ym_server[0]['require_cookie'] = False
    ym_server[0]['blocked'] = {'151528465'}
    pool = _pool()
    try:
        res = await download_yamusic(
            'https://music.yandex.ru/album/42147466', tmp_path,
            pool=pool, cookies='L=abc', host=f'127.0.0.1:{ym_server[1]}', scheme='http')
        assert len(res.files) == 1  # second track 403 -> skipped
        meta = json.loads((tmp_path / 'yamusic.meta.json').read_text())
        assert meta['n_tracks'] == 1 and meta['skipped_tracks'] == 1
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_download_no_session_cookie_surfaces_error(tmp_path, ym_server):
    ym_server[0]['require_cookie'] = True
    pool = _pool()
    try:
        with pytest.raises(DownloadError):
            await download_yamusic(
                'https://music.yandex.ru/album/42147466/track/151528463', tmp_path,
                pool=pool, cookies=None, host=f'127.0.0.1:{ym_server[1]}', scheme='http')
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_download_server_rejects_sign_surfaces_error(tmp_path, ym_server):
    ym_server[0]['require_cookie'] = False
    ym_server[0]['force_bad_sign'] = True
    pool = _pool()
    try:
        with pytest.raises(DownloadError):
            await download_yamusic(
                'https://music.yandex.ru/album/42147466/track/151528463', tmp_path,
                pool=pool, cookies='L=abc', host=f'127.0.0.1:{ym_server[1]}', scheme='http')
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_download_playlist_uses_track_ids(tmp_path, ym_server):
    ym_server[0]['require_cookie'] = False
    pool = _pool()
    try:
        res = await download_yamusic(
            'https://music.yandex.ru/playlist/12345.abcdef', tmp_path,
            pool=pool, cookies='L=abc', host=f'127.0.0.1:{ym_server[1]}', scheme='http')
        assert len(res.files) == 2
        assert res.engine == 'yamusic'
    finally:
        await pool.close()


@pytest.fixture
async def dummy_proxy():
    """Tiny forwarding proxy: CONNECT tunnels for https targets, plain GET for http ones."""
    import urllib.request as _urllib

    async def handle(reader, writer):
        target_w = None
        try:
            line = (await reader.readline()).decode('latin-1').split()
            headers = {}
            while True:
                hdr = await reader.readline()
                if hdr in (b'\r\n', b'\n', b''):
                    break
                k, _, v = hdr.decode('latin-1').partition(':')
                headers[k.strip()] = v.strip()
            if len(line) < 2:
                writer.close()
                return
            method, target = line[0].upper(), line[1]
            if method == 'CONNECT':
                host, _, port = target.rpartition(':')
                target_r, target_w = await asyncio.open_connection(host, int(port or 443))
                writer.write(b'HTTP/1.1 200 Connection Established\r\n\r\n')
                await writer.drain()
                await asyncio.gather(_pump(reader, target_w), _pump(target_r, writer), return_exceptions=True)
            elif method in ('GET', 'HEAD'):
                req = _urllib.Request(target, headers={k: v for k, v in headers.items() if k.lower() not in ('host', 'proxy-connection')})
                resp = await asyncio.to_thread(_urllib.urlopen, req, timeout=20)
                body = resp.read() if method == 'GET' else b''
                ctype = resp.headers.get('Content-Type', 'application/octet-stream')
                head = f'HTTP/1.1 {resp.status} OK\r\nContent-Type: {ctype}\r\nContent-Length: {len(body)}\r\n\r\n'
                writer.write(head.encode('latin-1') + body)
                await writer.drain()
            else:
                writer.write(b'HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n')
                await writer.drain()
        except Exception:
            with contextlib.suppress(Exception):
                writer.write(b'HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n')
                await writer.drain()
        finally:
            for w in (target_w, writer):
                if w is not None:
                    with contextlib.suppress(Exception):
                        w.close()

    async def _pump(reader, writer):
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()

    srv = await asyncio.start_server(handle, '127.0.0.1', 0)
    port = srv.sockets[0].getsockname()[1]
    yield f'http://127.0.0.1:{port}'
    srv.close()
    await srv.wait_closed()


@pytest.mark.asyncio
async def test_fetch_media_turbo_routes_yamusic(tmp_path, ym_server, dummy_proxy, monkeypatch):
    monkeypatch.setenv('YANDEX_MUSIC_PROXY', dummy_proxy)
    monkeypatch.setenv('YANDEX_MUSIC_API_HOST', f'127.0.0.1:{ym_server[1]}')
    monkeypatch.setenv('YANDEX_MUSIC_API_SCHEME', 'http')
    ym_server[0]['require_cookie'] = False
    pool = _pool()
    try:
        res = await fetch_media_turbo(
            'https://music.yandex.ru/album/42147466/track/151528463', tmp_path, dummy_proxy,
            lambda s: asyncio.sleep(0), pool=pool, cookies=None,
        )
        assert res.engine == 'yamusic'
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_fetch_media_turbo_requires_proxy_env(tmp_path, monkeypatch):
    monkeypatch.delenv('YANDEX_MUSIC_PROXY', raising=False)
    pool = _pool()
    try:
        with pytest.raises(DownloadError, match='не настроена'):
            await fetch_media_turbo(
                'https://music.yandex.ru/album/1/track/2', tmp_path, 'http://127.0.0.1:1',
                lambda s: asyncio.sleep(0), pool=pool, cookies=None,
            )
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_tracks_meta_resolves_via_albums_in_order(tmp_path, ym_server):
    """Live GET /tracks 400s anonymously; metadata must come from albums/with-tracks."""
    pool = _pool()
    try:
        client = YandexMusicClient(pool.aio, cookies='L=abc',
                                   host=f'127.0.0.1:{ym_server[1]}', scheme='http')
        meta = await client.tracks_meta([
            '151528465:42147466', '151528463:42147466', '151528465:42147466'])
        assert [t['realId'] for t in meta] == ['151528465', '151528463']  # order kept, dupes dropped
        assert meta[1]['title'] == 'The Storm' and meta[1]['albums'][0]['id'] == 42147466
    finally:
        await pool.close()


def test_write_tags_id3_on_headerless_file(tmp_path):
    f = tmp_path / 'track.mp3'
    f.write_bytes(MP3_RAW)
    assert not f.read_bytes().startswith(b'ID3')
    write_tags(f, _track_payload(TRACK), b'\xff\xd8\xff\xd9')
    from mutagen.id3 import ID3
    body = f.read_bytes()
    assert body.startswith(b'ID3')
    assert _audio_of(body) == MP3_RAW  # audio frames intact after tagging
    tags = ID3(f)
    assert tags['TIT2'].text[0] == 'The Storm'
    assert tags['TPE1'].text[0] == 'The Oceans'
    assert tags['TALB'].text[0] == 'The Storm'
    assert tags['TRCK'].text[0] == '1/2'
    assert any(k.startswith('APIC') for k in tags)
