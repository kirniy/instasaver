"""Native Yandex Music engine: search, links, HMAC-signed file-info, mp3/flac download.

Anonymous RU requests get only a ~30 s smart preview; a logged-in session cookie
(no Plus needed) yields full 192 kbps mp3. The signed file-info endpoint is
geo-restricted to RU/BY/KZ/MD/UA/TR, so API calls go through an upstream RU
CONNECT proxy (``YANDEX_MUSIC_PROXY``), while the signed CDN stream URLs work
from any region.

Sign recipe (web client, music.yandex.ru v4.1808 webpack module 3371):
``base64(HMAC-SHA256(secret, f'{ts}{trackId}{quality}{codecs_joined}{transport}'))[:-1]``
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import re
import time
import uuid
from pathlib import Path
from typing import Optional
from urllib.parse import urlencode, urlsplit

import aiohttp

log = logging.getLogger('instasaver')

API_HOST = 'api.music.yandex.ru'
SECRET_KEY = '7tvSmFbyf5hJnIHhCimDDD'  # player.secretKey.web
CODECS = 'flac,aac,he-aac,mp3,flac-mp4,aac-mp4,he-aac-mp4'
TRANSPORT = 'raw'
UA = (
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
    'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36'
)

_YM_HOSTS = ('music.yandex.ru', 'music.yandex.com', 'music.yandex.by', 'music.yandex.kz', 'music.yandex.uz', 'music.yandex.tm', 'music.yandex.az', 'music.yandex.ge', 'music.yandex.am', 'music.yandex.md')
_MAX_TRACKS = 10


class YandexMusicError(Exception):
    pass


def is_yamusic_host(url: str) -> bool:
    host = (urlsplit(url).hostname or '').lower().removeprefix('www.')
    return host in _YM_HOSTS


def parse_link(url: str) -> tuple[str, str]:
    """(kind, ids) for track/album/playlist links; ids is comma-joined for tracks."""
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.')
    if not any(host == d or host.endswith('.' + d) for d in _YM_HOSTS):
        raise YandexMusicError('Это не ссылка Яндекс Музыки.')
    parts = [p for p in u.path.split('/') if p]
    if len(parts) >= 4 and parts[0] == 'album' and parts[2] == 'track':
        return 'track', f'{parts[3]}:{parts[1]}'
    if len(parts) >= 2 and parts[0] == 'album':
        return 'album', parts[1]
    if len(parts) >= 2 and parts[0] == 'playlist':
        return 'playlist', re.sub(r'^\d+\.', '', parts[1])
    if len(parts) >= 2 and parts[0] in ('artist', 'search', 'label'):
        raise YandexMusicError(
            'Пришлите ссылку на трек, альбом или плейлист, либо найдите музыку командой /music <запрос>.'
        )
    raise YandexMusicError('Пришлите ссылку на трек, альбом или плейлист Яндекс Музыки.')


def cover_url(uri: str, size: int = 800) -> str:
    if not uri:
        return ''
    uri = uri.replace('%%', f'{size}x{size}')
    if not uri.startswith('http'):
        uri = 'https://' + uri
    return uri.replace('music-avatars.music.yandex.net', 'avatars.yandex.net')


def cookie_header(text: str) -> str:
    """Netscape cookie file (or a raw Cookie header) -> single header value."""
    text = (text or '').strip()
    if '\n' not in text and '\t' not in text:
        return text
    parts = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        fields = line.split('\t')
        if len(fields) >= 7:
            parts.append(f'{fields[5]}={fields[6]}')
    return '; '.join(parts)


def _sign(ts: int, track_id: str, quality: str, codecs: str, transport: str) -> str:
    msg = f'{ts}{track_id}{quality}{codecs.replace(",", "")}{transport}'
    return base64.b64encode(hmac.new(SECRET_KEY.encode(), msg.encode(), hashlib.sha256).digest()).decode()[:-1]


class YandexMusicClient:
    """Signed API client. API calls must exit through an RU proxy for non-RU servers."""

    def __init__(self, session: aiohttp.ClientSession, *, proxy: Optional[str] = None, cookies: Optional[str] = None,
                 host: str = API_HOST, scheme: str = 'https') -> None:
        self.session = session
        self.proxy = proxy
        self.cookies = cookie_header(cookies) if cookies else None
        self.host = host
        self.scheme = scheme

    def _headers(self, referer: str = 'https://music.yandex.ru/') -> dict:
        h = {
            'User-Agent': UA,
            'Accept': 'application/json',
            'Referer': referer,
            'Origin': 'https://music.yandex.ru',
            'X-Requested-With': 'XMLHttpRequest',
            'x-yandex-music-client': 'YandexMusicWebNext/1.0.0',
            'x-request-id': str(uuid.uuid4()),
        }
        if self.cookies:
            h['Cookie'] = self.cookies
        return h

    async def _api(self, path: str, params: Optional[dict] = None, referer: str = 'https://music.yandex.ru/') -> dict:
        url = f'{self.scheme}://{self.host}/{path}'
        if params:
            url += '?' + urlencode(params)
        async with self.session.get(url, headers=self._headers(referer), proxy=self.proxy, timeout=aiohttp.ClientTimeout(total=30)) as r:
            if r.status != 200:
                body = (await r.text(errors='replace'))[:300]
                name = ''
                try:
                    err = json.loads(body)
                    name = (err.get('result') or {}).get('name') or (err.get('error') or {}).get('name') or ''
                except ValueError:
                    pass
                raise aiohttp.ClientResponseError(
                    r.request_info, r.history, status=r.status, message=name or body[:80])
            return await r.json(loads=json.loads)

    async def search(self, text: str, *, page: int = 0) -> list[dict]:
        res = await self._api('search', {'text': text, 'type': 'track', 'page': page},
                              referer='https://music.yandex.ru/search')
        tracks = (res.get('result') or {}).get('tracks') or {}
        return list(tracks.get('results') or [])

    async def album(self, album_id: str) -> dict:
        res = await self._api(f'albums/{album_id}/with-tracks', referer=f'https://music.yandex.ru/album/{album_id}')
        r = res.get('result') or {}
        tracks: list[dict] = []
        for volume in r.get('volumes') or []:
            if isinstance(volume, list):
                tracks.extend(volume)
        return {'album': r, 'tracks': tracks}

    async def playlist(self, playlist_id: str) -> dict:
        res = await self._api(f'playlists/{playlist_id}', referer=f'https://music.yandex.ru/playlist/{playlist_id}')
        r = res.get('result') or {}
        inner = r.get('playlist') or r
        ids = []
        for slot in inner.get('track_ids') or r.get('track_ids') or []:
            tid = str(slot.get('trackId') if isinstance(slot, dict) else slot)
            aid = str((slot.get('albumId') if isinstance(slot, dict) else '') or '')
            ids.append(f'{tid}:{aid}' if aid else tid)
        return {'playlist': {**r, **inner}, 'ids': ids}

    async def tracks_meta(self, ids: list[str]) -> list[dict]:
        """Resolve composite track ids to full track dicts.

        The anonymous GET /tracks endpoint rejects every param shape (400 validate),
        so metadata comes from albums/{aid}/with-tracks, whose volumes[] embed tracks.
        """
        want: dict[str, str] = {}
        for composite in ids:
            tid, _, aid = composite.partition(':')
            if tid and aid:
                want.setdefault(tid, aid)
        by_composite: dict[str, dict] = {}
        for aid in dict.fromkeys(want.values()):
            info = await self.album(aid)
            by_id = {str(t.get('realId') or t.get('id') or ''): t for t in info['tracks']}
            for tid, mapped_aid in want.items():
                if mapped_aid != aid:
                    continue
                t = by_id.get(tid)
                if t is None:
                    t = {'id': tid, 'realId': tid, 'title': '', 'artists': [],
                         'albums': [dict(info['album'], trackPosition={'volume': 1, 'index': 0})]}
                by_composite[f'{tid}:{aid}'] = t
        out: list[dict] = []
        seen: set[str] = set()
        for composite in ids:
            tid, _, aid = composite.partition(':')
            key = f'{tid}:{aid}'
            if key in by_composite and key not in seen:
                seen.add(key)
                out.append(by_composite[key])
        return out

    async def file_info(self, track_id: str, quality: str = 'lossless') -> dict:
        ts = int(time.time())
        params = {
            'ts': ts, 'trackId': track_id, 'quality': quality,
            'codecs': CODECS, 'transports': TRANSPORT,
            'sign': _sign(ts, track_id, quality, CODECS, TRANSPORT),
        }
        res = await self._api('get-file-info', params, referer=f'https://music.yandex.ru/album/0/track/{track_id}')
        di = res.get('downloadInfo') or (res.get('result') or {}).get('downloadInfo') or {}
        if not di.get('urls'):
            raise YandexMusicError('Яндекс Музыка не отдала ссылку на файл.')
        return di


def _safe_name(text: str, limit: int = 120) -> str:
    text = re.sub(r'[\\/:*?"<>|\x00-\x1f]', ' ', text or '').strip()
    text = re.sub(r'\s{2,}', ' ', text)
    return text[:limit].strip()


def _track_title(t: dict) -> str:
    return t.get('title') or t.get('normalization') or ''


def _track_artists(t: dict) -> str:
    return ', '.join(a.get('name') or '' for a in t.get('artists') or [] if a.get('name'))


def _track_album(t: dict) -> dict:
    albums = t.get('albums') or []
    return albums[0] if albums else {}


def write_tags(path: Path, track: dict, cover: Optional[bytes]) -> None:
    """ID3v2.3 tags (title/artist/album/year/track number/cover). Never raises."""
    try:
        from mutagen.id3 import ID3, ID3NoHeaderError, APIC, TDRC, TIT2, TPE1, TALB, TRCK, TYER
        try:
            tags = ID3(path)
        except ID3NoHeaderError:
            tags = ID3()  # Yandex streams carry no ID3 header; build one from scratch
        tags['TIT2'] = TIT2(encoding=3, text=_track_title(track)[:200])
        if _track_artists(track):
            tags['TPE1'] = TPE1(encoding=3, text=_track_artists(track)[:200])
        album = _track_album(track)
        if album.get('title'):
            tags['TALB'] = TALB(encoding=3, text=str(album['title'])[:200])
        year = str(album.get('year') or '')
        if re.fullmatch(r'\d{4}', year):
            tags['TYER'] = TYER(encoding=3, text=year)
            tags['TDRC'] = TDRC(encoding=3, text=year)
        pos = (album.get('trackPosition') or {})
        if pos.get('index'):
            total = album.get('trackCount')
            tags['TRCK'] = TRCK(encoding=3, text=f"{pos['index']}/{total}" if total else str(pos['index']))
        if cover:
            tags['APIC'] = APIC(encoding=3, mime='image/jpeg', type=3, data=cover)
        tags.save(path, v2_version=3)
    except Exception as exc:  # mutagen is best-effort; delivery must not depend on tags
        log.debug('yamusic tag write failed: %s', type(exc).__name__)


async def _fetch_track(
    client: YandexMusicClient,
    pool,
    folder: Path,
    track: dict,
    index: int,
    *,
    quality: str = 'lossless',
) -> Optional[Path]:
    """One track -> local mp3/flac file with tags. None when the track is unavailable."""
    from .fast_dl import download_url_fast

    tid = str(track.get('realId') or track.get('id') or '')
    album = _track_album(track)
    aid = str(album.get('id') or '')
    composite = f'{tid}:{aid}' if aid else tid
    try:
        di = await client.file_info(composite, quality=quality)
    except aiohttp.ClientResponseError as e:
        if e.status == 403:
            return None
        raise
    url = di['urls'][0]
    codec = (di.get('codec') or 'mp3').replace('he-aac', 'aac').replace('flac-mp4', 'flac')
    ext = '.flac' if codec == 'flac' else '.m4a' if codec in ('aac', 'opus') else '.mp3'
    name = _safe_name(f"{_track_artists(track)} - {_track_title(track)}") or f'track-{tid}'
    target = folder / (name + ext)
    await download_url_fast(url, target, pool=pool, headers={'Referer': 'https://music.yandex.ru/'})
    cover = None
    cu = cover_url(album.get('coverUri') or track.get('coverUri') or '')
    if cu:
        try:
            resp = await pool.safe_get(cu, timeout=aiohttp.ClientTimeout(total=15, connect=5))
            if resp.status == 200:
                cover = await resp.read()
            resp.release()
        except Exception:
            cover = None
    if ext == '.mp3':
        write_tags(target, track, cover)
    return target


async def download_yamusic(
    url: str,
    folder: Path,
    *,
    pool,
    cookies: Optional[str] = None,
    proxy: Optional[str] = None,
    progress=None,
    cancel_event: Optional[asyncio.Event] = None,
    host: str = API_HOST,
    scheme: str = 'https',
):
    """Fetch a Yandex Music track/album/playlist into folder; returns FetchResult."""
    from .media import FetchResult, DownloadError

    kind, ids = parse_link(url)
    t0 = time.monotonic()
    folder.mkdir(parents=True, exist_ok=True)
    tracks: list[dict] = []
    thumb_uri = ''
    title = ''
    artist = ''
    client = YandexMusicClient(pool.aio, proxy=proxy, cookies=cookies, host=host, scheme=scheme)
    try:
        if kind == 'track':
            meta = await client.tracks_meta([ids])
            if not meta:
                raise YandexMusicError('Трек не найден или больше недоступен.')
            tracks = meta[:1]
        elif kind == 'album':
            info = await client.album(ids)
            tracks = info['tracks']
            title = (info['album'] or {}).get('title') or ''
            artist = ', '.join(a.get('name') or '' for a in (info['album'] or {}).get('artists') or [] if a.get('name'))
            thumb_uri = (info['album'] or {}).get('coverUri') or ''
            if not tracks:
                raise YandexMusicError('В этом альбоме нет доступных треков.')
        else:
            info = await client.playlist(ids)
            pl = info['playlist'] or {}
            meta = await client.tracks_meta(info['ids'][:_MAX_TRACKS]) if info['ids'] else []
            tracks = meta
            title = pl.get('title') or ''
            artist = ', '.join(
                a.get('name') or '' for a in (pl.get('cover') or {}).get('artists', [])
                if isinstance(a, dict) and a.get('name')) or ((pl.get('owner') or {}).get('name')) or ''
            thumb_uri = pl.get('coverUri') or ''
            if not tracks:
                raise YandexMusicError('Плейлист пуст или недоступен.')
    except aiohttp.ClientResponseError as e:
        raise YandexMusicError(_api_error_text(e.status)) from e
    except aiohttp.ClientError as e:
        raise YandexMusicError(f'Яндекс Музыка не отвечает: {type(e).__name__}') from e

    if len(tracks) > _MAX_TRACKS:
        tracks = tracks[:_MAX_TRACKS]

    extract_s = time.monotonic() - t0
    if progress:
        await progress(f'Скачиваю Яндекс Музыку: {len(tracks)} трек(ов)…')
    files: list[Path] = []
    thumb_path: Optional[Path] = None
    t_dl = time.monotonic()
    failed = 0
    for i, track in enumerate(tracks):
        if cancel_event is not None and cancel_event.is_set():
            raise asyncio.CancelledError()
        try:
            f = await _fetch_track(client, pool, folder, track, i)
        except aiohttp.ClientResponseError as e:
            if e.status in (403, 404):
                failed += 1
                continue
            raise YandexMusicError(_api_error_text(e.status)) from e
        except aiohttp.ClientError as e:
            raise YandexMusicError(f'Обрыв загрузки с CDN Яндекса: {type(e).__name__}') from e
        if f:
            files.append(f)
        else:
            failed += 1
    if not files:
        raise DownloadError(
            'Яндекс Музыка отдала только 30-секундный фрагмент или отказала в выдаче файла. '
            'Нужна свежая сессия Яндекс Паса в куки бота.' if not cookies else
            'Яндекс Музыка не отдала файл (трек недоступен для этого аккаунта или региона).')
    if thumb_uri:
        try:
            resp = await pool.safe_get(cover_url(thumb_uri, 400), timeout=aiohttp.ClientTimeout(total=15, connect=5))
            if resp.status == 200:
                thumb_path = folder / 'cover.jpg'
                thumb_path.write_bytes(await resp.read())
            resp.release()
        except Exception:
            thumb_path = None
    resolved = url
    if kind == 'track':
        album = _track_album(tracks[0])
        if album.get('id'):
            resolved = f'https://music.yandex.ru/album/{album["id"]}/track/{tracks[0].get("realId") or tracks[0].get("id")}'
    meta_payload = _meta_json(kind, ids, tracks, files, title, artist, failed)
    (folder / 'yamusic.meta.json').write_text(json.dumps(meta_payload, ensure_ascii=False))
    return FetchResult(
        files=files, engine='yamusic', private=bool(cookies), resolved_url=resolved,
        extract_s=extract_s, download_s=time.monotonic() - t_dl, thumb_path=thumb_path,
    )


def _meta_json(kind: str, ids: str, tracks: list[dict], files: list[Path], title: str, artist: str, failed: int) -> dict:
    first = tracks[0] if tracks else {}
    album = _track_album(first)
    duration = sum(int(t.get('durationMs') or 0) for t in tracks) // 1000
    return {
        '_type': 'single' if kind == 'track' else 'playlist',
        'id': ids,
        'site': 'yandexmusic',
        'title': title or _track_title(first),
        'track': _track_title(first),
        'artist': artist or _track_artists(first),
        'album': album.get('title') or '',
        'uploader': artist or _track_artists(first),
        'uploader_url': 'https://music.yandex.ru/',
        'duration': duration or None,
        'upload_date': (str(album.get('year')) if album.get('year') else ''),
        'description': '',
        'thumbnails': [{'url': cover_url(album.get('coverUri') or first.get('coverUri') or '')}] if (album.get('coverUri') or first.get('coverUri')) else [],
        'requested_downloads': [{'filepath': str(f)} for f in files],
        'n_tracks': len(files),
        'skipped_tracks': failed,
    }


def _api_error_text(status: int) -> str:
    if status == 401:
        return 'Сессия Яндекса не принята. Обновите куки yandex.ru.'
    if status == 403:
        return 'Яндекс Музыка отказала в выдаче файла (регион, лицензия или просроченная сессия).'
    if status == 451:
        return 'Яндекс Музыка блокирует запросы с этого адреса (нужен российский выход прокси).'
    return f'Яндекс Музыка ответила ошибкой {status}.'
