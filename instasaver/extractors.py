"""Multi-engine native zero-subprocess social media extractors + CookieHealth breaker.

Priority order per platform:
  - Instagram (/p/, /reel/, /reels/, /tv/, /<user>/..., /share/...):
      Parallel race/merge of Polaris Logged-Out GraphQL (doc_id=27130156389949648)
      and /p/<code>/embed/captioned/ over warm curl_cffi HTTP/2 (zero cookies, ~250-450 ms,
      handles single reels, videos, photos, and full 20-slide mixed carousels, including
      18+ gated public posts via embed!).
  - X / Twitter (x.com, twitter.com, fx/vxtwitter, fixupx):
      api.fxtwitter.com -> api.vxtwitter.com over warm aiohttp (~200 ms, handles videos,
      GIFs, multi-photo tweets, and quoted-tweet media).
  - TikTok (tiktok.com, vt/vm.tiktok.com):
      Photo slideshows -> TikWM API + gallery-dl; Videos -> in-process yt-dlp + parallel
      Range downloader -> TikWM HD fallback.
  - Threads (threads.net / threads.com):
      Native embedded JSON extractor over warm curl_cffi HTTP/2 -> yt-dlp / gallery-dl.
  - YouTube / Reddit / Pinterest / VK / 1800+ sites:
      In-process warm yt-dlp (2026.12.6, 0 ms cold start, smart android_vr / owner cookies,
      parallel Range CDN download for direct/DASH streams, auto chrome impersonate on 403)
      -> gallery-dl (1.32.22) for image galleries -> parallel direct-file downloader.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import html as html_mod
import json
import logging
import os
import re
import shutil
import tempfile
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit

import aiohttp

from .net import HttpPool, validate_url

log = logging.getLogger('instasaver.extractors')

_IG_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
_IG_APP_ID = '936619743392459'
_IG_POLARIS_DOC_ID = '27130156389949648'
_IG_LSD_TTL = 1800.0
_IG_LSD_STATE: dict[str, object] = {'token': '', 'expires': 0.0}
_IG_DIRECT_COOLDOWN_UNTIL: float = 0.0
_IG_MIRROR_HEADERS: dict[str, str] = {
    'User-Agent': 'TelegramBot (like TwitterBot)',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
}
_IG_RATE_LIMIT_TEXT_MARKERS = (
    'too many requests', 'rate limit', 'please wait a few minutes',
)
_IG_ALLOWED_MEDIA_HOSTS = frozenset({
    'fbcdn.net', 'cdninstagram.com',
    'fxinstagram.com', 'www.fxinstagram.com',
    'uuinstagram.com', 'www.uuinstagram.com',
    'kkinstagram.com', 'www.kkinstagram.com',
})


def ig_direct_in_cooldown() -> bool:
    return time.monotonic() < _IG_DIRECT_COOLDOWN_UNTIL


def trip_ig_direct_cooldown(seconds: float = 180.0, reason: str = '') -> None:
    global _IG_DIRECT_COOLDOWN_UNTIL
    until = time.monotonic() + max(10.0, float(seconds))
    if until > _IG_DIRECT_COOLDOWN_UNTIL:
        _IG_DIRECT_COOLDOWN_UNTIL = until
        log.warning('Instagram direct IP cooldown activated for %.0fs (%s)', seconds, reason or '429')


def clear_ig_direct_cooldown(only_if_before: Optional[float] = None) -> None:
    global _IG_DIRECT_COOLDOWN_UNTIL
    if only_if_before is not None and _IG_DIRECT_COOLDOWN_UNTIL > only_if_before:
        return
    _IG_DIRECT_COOLDOWN_UNTIL = 0.0


def _looks_like_ig_rate_limit(status_code: int, body: str = '', parsed_json: Optional[dict] = None) -> bool:
    if status_code == 429:
        return True
    if isinstance(parsed_json, dict):
        for err in (parsed_json.get('errors') or []):
            if isinstance(err, dict):
                if err.get('code') == 1675004:
                    return True
                msg = str(err.get('message') or '').lower()
                if any(m in msg for m in _IG_RATE_LIMIT_TEXT_MARKERS):
                    return True
        if parsed_json.get('status') == 'fail':
            msg = str(parsed_json.get('message') or '').lower()
            if any(m in msg for m in _IG_RATE_LIMIT_TEXT_MARKERS):
                return True
        return False
    if status_code == 200:
        return False
    low = (body or '')[:800].lower()
    return any(m in low for m in _IG_RATE_LIMIT_TEXT_MARKERS)

_IG_CODE_RE = re.compile(
    r'^/(?:[A-Za-z0-9_.]+/)?(?:p|reel|reels|tv)/([A-Za-z0-9_-]{5,45})(?:/|$)'
)
_IG_SHARE_RE = re.compile(r'^/share/(?:reel/|p/|tv/|clip/)?([A-Za-z0-9_-]+)', re.I)
_TW_STATUS_RE = re.compile(r'^/(?:([^/]+)/status|i/web/status|statuses)/(\d+)')
_SHORT_HOSTS = {
    'vt.tiktok.com', 'vm.tiktok.com', 'instagr.am', 'pin.it', 't.co', 'redd.it',
    'fb.watch', 'vm.vk.com', 'vk.cc', 'dai.ly',
}


@dataclass
class MediaItem:
    url: str
    kind: str                                    # 'video' | 'image' | 'audio'
    ext: str                                     # '.mp4' | '.jpg' | '.mp3' ...
    audio_url: str = ''
    headers: dict[str, str] = field(default_factory=dict)
    width: int = 0
    height: int = 0


@dataclass
class ExtractedPost:
    engine: str
    site: str
    items: list[MediaItem]
    metadata: dict
    thumbnail_url: str = ''
    headers: dict[str, str] = field(default_factory=dict)


class TwitterAccessError(Exception):
    """Definitive per-tweet X/Twitter access error (protected, suspended, deleted)."""


class CookieHealth:
    """Per-(path, mtime) circuit breaker so expired cookies never stall public requests,
    while fresh cookie uploads take effect immediately without a restart."""

    def __init__(self, cooldown: float = 900.0) -> None:
        self.cooldown = cooldown
        self._bad: dict[tuple[str, int], float] = {}

    @staticmethod
    def _sig(path: Path) -> Optional[tuple[str, int]]:
        try:
            st = path.stat()
            return (str(path), st.st_mtime_ns)
        except OSError:
            return None

    def is_healthy(self, path: Optional[Path]) -> bool:
        if path is None:
            return False
        sig = self._sig(path)
        if sig is None:
            return False
        until = self._bad.get(sig, 0.0)
        if until > time.monotonic():
            return False
        if sig in self._bad:
            self._bad.pop(sig, None)
        return True

    def mark_bad(self, path: Optional[Path]) -> None:
        if path is None:
            return
        sig = self._sig(path)
        if sig is not None:
            self._bad[sig] = time.monotonic() + self.cooldown
            log.warning('Cookie circuit breaker tripped for %s (15 min cooldown)', path.name)

    def mark_good(self, path: Optional[Path]) -> None:
        if path is None:
            return
        sig = self._sig(path)
        if sig is not None:
            self._bad.pop(sig, None)


COOKIE_HEALTH = CookieHealth()


def shortcode_to_media_id(shortcode: str) -> str:
    """Decode Instagram base64 shortcode (first 11 chars) to numeric media_id."""
    code = shortcode[:11]
    n = 0
    for ch in code:
        idx = _IG_ALPHABET.find(ch)
        if idx < 0:
            return ''
        n = (n << 6) + idx
    return str(n)


def parse_instagram_shortcode(url: str) -> Optional[str]:
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.')
    if host not in (
        'instagram.com', 'instagr.am', 'ddinstagram.com',
        'kkinstagram.com', 'fxinstagram.com', 'uuinstagram.com',
    ):
        return None
    if _IG_SHARE_RE.match(u.path):
        return None
    m = _IG_CODE_RE.match(u.path)
    return m.group(1) if m else None


def is_short_or_share_url(url: str) -> bool:
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.')
    if host in _SHORT_HOSTS:
        return True
    if host == 'instagram.com' and _IG_SHARE_RE.match(u.path):
        return True
    if host == 'tiktok.com' and u.path.startswith('/t/'):
        return True
    return False


def normalize_social_url(url: str) -> str:
    """Normalize wrapper domains (fxtwitter/ddinstagram/etc.) to canonical platform URLs."""
    u = urlsplit(url)
    host = (u.hostname or '').lower()
    bare = host.removeprefix('www.').removeprefix('m.').removeprefix('mobile.')
    remap = {
        'fxtwitter.com': 'x.com',
        'vxtwitter.com': 'x.com',
        'fixupx.com': 'x.com',
        'fixvx.com': 'x.com',
        'twittpr.com': 'x.com',
        'ddinstagram.com': 'www.instagram.com',
        'kkinstagram.com': 'www.instagram.com',
        'fxinstagram.com': 'www.instagram.com',
        'uuinstagram.com': 'www.instagram.com',
        'eeinstagram.com': 'www.instagram.com',
        'vxtiktok.com': 'www.tiktok.com',
        'tnktok.com': 'www.tiktok.com',
        'rxddit.com': 'www.reddit.com',
        'vxreddit.com': 'www.reddit.com',
    }
    if bare in remap:
        new_host = remap[bare]
        return f'https://{new_host}{u.path}' + (f'?{u.query}' if u.query else '')
    return url


def _ts_to_yyyymmdd(ts) -> str:
    try:
        v = float(ts)
        if v > 1e12:
            v /= 1000.0
        if v > 1_000_000_000:
            return dt.datetime.fromtimestamp(v, tz=dt.timezone.utc).strftime('%Y%m%d')
    except (TypeError, ValueError, OSError):
        pass
    return ''


def _safe_int(val, default: int = 0) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _parse_ig_dash(manifest_xml: str, *, allow_transcode: bool = True) -> tuple[str, str, int, int]:
    """Parse Instagram DASH XML manifest and return `(best_video_url, best_audio_url, w, h)`.
    Prefers H.264 (`avc1`), then HEVC (`hvc1`/`hev1`), plus AAC (`mp4a`) audio for zero-transcode
    Telegram playback. Only returns VP9/AV1 when `allow_transcode=True`."""
    if not manifest_xml or '<MPD' not in manifest_xml:
        return '', '', 0, 0
    try:
        root = ET.fromstring(manifest_xml)
    except ET.ParseError:
        return '', '', 0, 0

    best_avc = (0, 0, 0, 0, '')   # (pixels, bw, w, h, url)
    best_hevc = (0, 0, 0, 0, '')
    best_any = (0, 0, 0, 0, '')
    best_aud = (0, '')            # (bw, url)

    for rep in root.iter():
        tag = rep.tag.rsplit('}', 1)[-1]
        if tag != 'Representation':
            continue
        base_el = None
        for child in rep:
            if child.tag.rsplit('}', 1)[-1] == 'BaseURL' and child.text:
                base_el = child.text.strip()
                break
        if not base_el:
            continue
        mime = (rep.attrib.get('mimeType') or '').lower()
        codecs = (rep.attrib.get('codecs') or '').lower()
        bw = _safe_int(rep.attrib.get('bandwidth'))
        w = _safe_int(rep.attrib.get('width'))
        h = _safe_int(rep.attrib.get('height'))
        is_audio = mime.startswith('audio/') or (w == 0 and h == 0 and ('mp4a' in codecs or 'opus' in codecs))
        if is_audio:
            if 'mp4a' in codecs or not best_aud[1]:
                score = bw + (10_000_000 if 'mp4a' in codecs else 0)
                if score > best_aud[0]:
                    best_aud = (score, base_el)
        elif w > 0 and h > 0:
            cand = (w * h, bw, w, h, base_el)
            if codecs.startswith('avc') and cand > best_avc:
                best_avc = cand
            elif codecs.startswith(('hvc', 'hev')) and cand > best_hevc:
                best_hevc = cand
            if cand > best_any:
                best_any = cand

    chosen_v = best_avc if best_avc[4] else (best_hevc if best_hevc[4] else (best_any if allow_transcode else (0, 0, 0, 0, '')))
    if chosen_v[4] and best_aud[1]:
        return chosen_v[4], best_aud[1], chosen_v[2], chosen_v[3]
    return '', '', 0, 0


def _pick_best_ig_image(node: dict) -> tuple[str, int, int]:
    cands = (node.get('image_versions2') or {}).get('candidates') or []
    best = (0, '', 0, 0)
    for c in cands:
        u = c.get('url')
        if not u:
            continue
        w = int(c.get('width') or 0)
        h = int(c.get('height') or 0)
        area = w * h
        if area > best[0] or not best[1]:
            best = (area, u, w, h)
    if best[1]:
        return best[1], best[2], best[3]
    disp = node.get('display_url') or node.get('display_uri') or ''
    dims = node.get('dimensions') or {}
    return disp, int(dims.get('width') or node.get('original_width') or 0), int(dims.get('height') or node.get('original_height') or 0)


def _pick_best_ig_video(node: dict) -> tuple[str, str, int, int]:
    """Return `(video_url, audio_url, width, height)` for an Instagram media node."""
    # Progressive candidates
    prog_url, prog_w, prog_h = '', 0, 0
    vids = node.get('video_versions') or []
    best_p = (0, 0, 0, '', 0, 0)
    for idx, v in enumerate(vids):
        u = v.get('url')
        if not u:
            continue
        w = int(v.get('width') or 0)
        h = int(v.get('height') or 0)
        # type 101 is Instagram's highest-quality progressive MP4 when dims are omitted
        vtype = int(v.get('type') or 0)
        prio = 2 if vtype == 101 else (1 if vtype in (102, 103) else 0)
        cand = (w * h, prio, -idx, u, w, h)
        if not best_p[3] or cand[:3] > best_p[:3]:
            best_p = cand
    if best_p[3]:
        prog_url, prog_w, prog_h = best_p[3], best_p[4], best_p[5]
    elif node.get('video_url'):
        prog_url = node['video_url']
        dims = node.get('dimensions') or {}
        prog_w = int(dims.get('width') or node.get('original_width') or 0)
        prog_h = int(dims.get('height') or node.get('original_height') or 0)

    # Check DASH manifest: upgrade over progressive H.264 ONLY when DASH offers zero-transcode
    # H.264/HEVC at higher resolution; never trade zero-copy H.264 for a 30s VP9 CPU transcode!
    dash_v, dash_a, dash_w, dash_h = _parse_ig_dash(
        node.get('video_dash_manifest') or '', allow_transcode=(not prog_url),
    )
    if dash_v and dash_a:
        if not prog_url:
            return dash_v, dash_a, dash_w, dash_h
        if dash_w * dash_h > max(prog_w * prog_h, 0) and (prog_w > 0 or dash_w >= 720):
            if prog_w == 0 and prog_h == 0:
                return dash_v, dash_a, dash_w, dash_h
            if dash_w * dash_h >= prog_w * prog_h * 1.25:
                return dash_v, dash_a, dash_w, dash_h
    return prog_url, '', prog_w, prog_h


def _parse_embed_context(html_text: str) -> Optional[dict]:
    dec = json.JSONDecoder()
    # 1. Single-escaped JSON string: "contextJSON": "{...}"
    for m in re.finditer(r'"contextJSON"\s*:\s*(?=")', html_text):
        try:
            val, _ = dec.raw_decode(html_text, m.end())
            if isinstance(val, str):
                obj = json.loads(val)
                if isinstance(obj, dict):
                    return obj
        except Exception:
            continue
    # 2. Double-escaped JSON string inside ServerJS: \"contextJSON\": \"{\\\"gql_data\\\":...}\"
    for m in re.finditer(r'\\"contextJSON\\"\s*:\s*\\"', html_text):
        pos = m.end()
        end = -1
        while True:
            q = html_text.find('"', pos)
            if q < 0:
                break
            bs = 0
            k = q - 1
            while k >= m.end() and html_text[k] == '\\':
                bs += 1
                k -= 1
            if bs == 1:
                end = q - 1
                break
            pos = q + 1
        if end <= m.end():
            continue
        try:
            val: object = json.loads('"' + html_text[m.end():end] + '"')
            for _ in range(3):
                if isinstance(val, dict):
                    return val
                if not isinstance(val, str):
                    break
                try:
                    val = json.loads(val)
                except Exception:
                    val = json.loads('"' + val + '"')
            if isinstance(val, dict):
                return val
        except Exception:
            continue
    return None


async def _get_ig_lsd(pool: HttpPool, shortcode: str, *, track_cooldown: bool = True) -> str:
    now = time.monotonic()
    if _IG_LSD_STATE['token'] and float(_IG_LSD_STATE['expires']) > now:
        return str(_IG_LSD_STATE['token'])
    lock = getattr(pool, '_ig_lsd_lock', None)
    if lock is None:
        lock = asyncio.Lock()
        setattr(pool, '_ig_lsd_lock', lock)
    async with lock:
        now = time.monotonic()
        if _IG_LSD_STATE['token'] and float(_IG_LSD_STATE['expires']) > now:
            return str(_IG_LSD_STATE['token'])
        try:
            r = await pool.curl.get(
                f'https://www.instagram.com/p/{shortcode}/embed/captioned/',
                discard_cookies=True,
                timeout=10,
            )
            if _looks_like_ig_rate_limit(r.status_code, r.text if r.status_code != 200 else ''):
                if track_cooldown:
                    trip_ig_direct_cooldown(180.0, reason=f'lsd HTTP {r.status_code}')
                return 'AVqbxe3J_YA'
            m = (
                re.search(r'"LSD",\[\],\{"token":"([^"]+)"\}', r.text)
                or re.search(r'\\"LSD\\",\[\],\{\\"token\\":\\"([^"\\]+)\\"\}', r.text)
                or re.search(r'"lsd":"([^"]+)"', r.text)
            )
            if m:
                _IG_LSD_STATE['token'] = m.group(1)
                _IG_LSD_STATE['expires'] = time.monotonic() + _IG_LSD_TTL
                return m.group(1)
        except Exception:
            pass
    return 'AVqbxe3J_YA'


async def _ig_polaris(pool: HttpPool, shortcode: str, *, track_cooldown: bool = True) -> Optional[ExtractedPost]:
    media_id = shortcode_to_media_id(shortcode)
    if not media_id:
        return None
    lsd = await _get_ig_lsd(pool, shortcode, track_cooldown=track_cooldown)
    if track_cooldown and ig_direct_in_cooldown():
        return None
    try:
        r = await pool.curl.post(
            'https://www.instagram.com/api/graphql',
            headers={
                'X-IG-App-ID': _IG_APP_ID,
                'X-FB-Friendly-Name': 'PolarisLoggedOutDesktopWWWPostRootContentQuery',
                'X-FB-LSD': lsd,
                'X-Requested-With': 'XMLHttpRequest',
                'Origin': 'https://www.instagram.com',
                'Referer': f'https://www.instagram.com/p/{shortcode}/',
            },
            data={
                'lsd': lsd,
                'fb_api_caller_class': 'RelayModern',
                'fb_api_req_friendly_name': 'PolarisLoggedOutDesktopWWWPostRootContentQuery',
                'server_timestamps': 'true',
                'variables': json.dumps({'media_id': media_id}, separators=(',', ':')),
                'doc_id': _IG_POLARIS_DOC_ID,
            },
            discard_cookies=True,
            timeout=10,
        )
        if r.status_code != 200:
            if _looks_like_ig_rate_limit(r.status_code, r.text) and track_cooldown:
                trip_ig_direct_cooldown(180.0, reason=f'polaris HTTP {r.status_code}')
            if r.status_code in (401, 403):
                _IG_LSD_STATE['expires'] = 0.0
            return None
        j = r.json()
        if _looks_like_ig_rate_limit(r.status_code, '', parsed_json=j):
            if track_cooldown:
                trip_ig_direct_cooldown(180.0, reason='polaris graphql rate-limit')
            return None
    except Exception:
        return None

    pm = ((j.get('data') or {}).get('xig_polaris_media') or {}).get('if_not_gated_logged_out')
    if not isinstance(pm, dict) or not pm:
        return None

    ig_headers = {'Referer': 'https://www.instagram.com/'}
    items: list[MediaItem] = []
    carousel = pm.get('carousel_media') or []
    if carousel:
        for slide in carousel[:25]:
            is_vid_slide = bool(
                slide.get('media_type') == 2
                or slide.get('video_versions')
                or slide.get('video_dash_manifest')
                or slide.get('video_url')
            )
            if is_vid_slide:
                vu, au, vw, vh = _pick_best_ig_video(slide)
                if not vu:
                    # Do NOT deliver poster JPG for a video slide when video URL is missing
                    return None
                items.append(MediaItem(url=vu, audio_url=au, kind='video', ext='.mp4',
                                       headers=ig_headers, width=vw, height=vh))
                continue
            iu, iw, ih = _pick_best_ig_image(slide)
            if iu:
                items.append(MediaItem(url=iu, kind='image', ext='.jpg',
                                       headers=ig_headers, width=iw, height=ih))
    elif pm.get('video_versions') or pm.get('video_dash_manifest') or pm.get('video_url') or pm.get('media_type') == 2:
        vu, au, vw, vh = _pick_best_ig_video(pm)
        if vu:
            items.append(MediaItem(url=vu, audio_url=au, kind='video', ext='.mp4',
                                   headers=ig_headers, width=vw, height=vh))
    else:
        iu, iw, ih = _pick_best_ig_image(pm)
        if iu:
            items.append(MediaItem(url=iu, kind='image', ext='.jpg',
                                   headers=ig_headers, width=iw, height=ih))

    if not items:
        return None

    user = pm.get('user') or {}
    handle = user.get('username') or ''
    full_name = user.get('full_name') or ''
    cap_obj = pm.get('caption')
    caption = (cap_obj.get('text') if isinstance(cap_obj, dict) else (cap_obj if isinstance(cap_obj, str) else '')) or ''
    thumb_url, _, _ = _pick_best_ig_image(pm)
    dur = pm.get('video_duration')
    meta = {
        'id': shortcode,
        'channel': handle,
        'username': handle,
        'uploader': full_name or handle,
        'fullname': full_name,
        'title': f'Post by {handle}' if handle else shortcode,
        'description': caption.strip(),
        'like_count': pm.get('like_count'),
        'comment_count': pm.get('comment_count'),
        'view_count': pm.get('play_count') or pm.get('view_count'),
        'duration': int(round(float(dur))) if dur else None,
        'upload_date': _ts_to_yyyymmdd(pm.get('taken_at')),
        'thumbnail': thumb_url,
    }
    return ExtractedPost(
        engine='ig_polaris', site='instagram', items=items, metadata=meta,
        thumbnail_url=thumb_url, headers=ig_headers,
    )


async def _ig_embed(pool: HttpPool, shortcode: str, *, track_cooldown: bool = True) -> Optional[ExtractedPost]:
    try:
        r = await pool.curl.get(
            f'https://www.instagram.com/p/{shortcode}/embed/captioned/',
            headers={'Referer': 'https://www.instagram.com/'},
            discard_cookies=True,
            timeout=10,
        )
        if _looks_like_ig_rate_limit(r.status_code, r.text if r.status_code != 200 else ''):
            if track_cooldown:
                trip_ig_direct_cooldown(180.0, reason=f'embed HTTP {r.status_code}')
            return None
        if r.status_code != 200:
            return None
        # Also opportunistically refresh LSD token from this response
        m_lsd = (
            re.search(r'"LSD",\[\],\{"token":"([^"]+)"\}', r.text)
            or re.search(r'\\"LSD\\",\[\],\{\\"token\\":\\"([^"\\]+)\\"\}', r.text)
        )
        if m_lsd:
            _IG_LSD_STATE['token'] = m_lsd.group(1)
            _IG_LSD_STATE['expires'] = time.monotonic() + _IG_LSD_TTL
        ctx = _parse_embed_context(r.text)
    except Exception:
        return None
    if not ctx:
        return None
    sm = (ctx.get('gql_data') or {}).get('shortcode_media')
    if not isinstance(sm, dict) or not sm:
        return None

    ig_headers = {'Referer': 'https://www.instagram.com/'}
    items: list[MediaItem] = []
    edges = ((sm.get('edge_sidecar_to_children') or {}).get('edges')) or []
    if edges:
        for edge in edges[:25]:
            node = edge.get('node') or {}
            is_vid = bool(node.get('is_video') or node.get('__typename') == 'GraphVideo')
            if is_vid:
                if node.get('video_url'):
                    dims = node.get('dimensions') or {}
                    items.append(MediaItem(
                        url=node['video_url'], kind='video', ext='.mp4', headers=ig_headers,
                        width=int(dims.get('width') or 0), height=int(dims.get('height') or 0),
                    ))
                else:
                    # Video slide without video_url in embed -> incomplete; let Polaris / yt-dlp handle
                    return None
            else:
                iu, iw, ih = _pick_best_ig_image(node)
                if iu:
                    items.append(MediaItem(url=iu, kind='image', ext='.jpg',
                                           headers=ig_headers, width=iw, height=ih))
    else:
        is_vid = bool(sm.get('is_video') or sm.get('__typename') == 'GraphVideo')
        if is_vid:
            if not sm.get('video_url'):
                # Do NOT deliver poster image for a video post when video_url is omitted!
                return None
            dims = sm.get('dimensions') or {}
            items.append(MediaItem(
                url=sm['video_url'], kind='video', ext='.mp4', headers=ig_headers,
                width=int(dims.get('width') or 0), height=int(dims.get('height') or 0),
            ))
        else:
            iu, iw, ih = _pick_best_ig_image(sm)
            if iu:
                items.append(MediaItem(url=iu, kind='image', ext='.jpg',
                                       headers=ig_headers, width=iw, height=ih))

    if not items:
        return None

    owner = sm.get('owner') or {}
    handle = owner.get('username') or ''
    full_name = owner.get('full_name') or ''
    cap_edges = ((sm.get('edge_media_to_caption') or {}).get('edges')) or []
    caption = ''
    if cap_edges and isinstance(cap_edges[0], dict):
        caption = ((cap_edges[0].get('node') or {}).get('text')) or ''
    likes = (sm.get('edge_media_preview_like') or sm.get('edge_liked_by') or {}).get('count')
    comments = (sm.get('edge_media_to_comment') or sm.get('edge_media_preview_comment') or {}).get('count')
    views = sm.get('video_view_count') or sm.get('video_play_count')
    thumb_url = sm.get('display_url') or ''
    dur = sm.get('video_duration')
    meta = {
        'id': shortcode,
        'channel': handle,
        'username': handle,
        'uploader': full_name or handle,
        'fullname': full_name,
        'title': f'Post by {handle}' if handle else shortcode,
        'description': caption.strip(),
        'like_count': likes,
        'comment_count': comments,
        'view_count': views,
        'duration': int(round(float(dur))) if dur else None,
        'upload_date': _ts_to_yyyymmdd(sm.get('taken_at_timestamp')),
        'thumbnail': thumb_url,
    }
    return ExtractedPost(
        engine='ig_embed', site='instagram', items=items, metadata=meta,
        thumbnail_url=thumb_url, headers=ig_headers,
    )


async def extract_instagram(
    url: str,
    pool: HttpPool,
    *,
    ignore_cooldown: bool = False,
) -> Optional[ExtractedPost]:
    """Sequential direct Instagram extraction (Polaris GraphQL -> Embed/Captioned) with 429 cooldown.

    Runs sequentially instead of firing both endpoints on every link to cut direct Instagram IP
    request volume by ~50-66% and avoid triggering datacenter 429 blocks.
    """
    shortcode = parse_instagram_shortcode(url)
    if not shortcode:
        return None
    track = not ignore_cooldown
    if track and ig_direct_in_cooldown():
        return None

    started_at = time.monotonic()
    pol = await _ig_polaris(pool, shortcode, track_cooldown=track)
    if pol is not None:
        if track:
            clear_ig_direct_cooldown(only_if_before=started_at)
        return pol
    if track and ig_direct_in_cooldown():
        return None

    emb = await _ig_embed(pool, shortcode, track_cooldown=track)
    if emb is not None:
        if track:
            clear_ig_direct_cooldown(only_if_before=started_at)
        return emb
    return None


def _ig_path_kind(url: str) -> str:
    p = (urlsplit(url).path or '').lower()
    if '/reel/' in p or '/reels/' in p:
        return 'reel'
    return 'p'


def _parse_og_metas(html_text: str) -> dict[str, str]:
    """Parse `<meta property/name=... content=...>` tags in either attribute order."""
    out: dict[str, str] = {}
    if not html_text:
        return out
    for tag_m in re.finditer(r'<meta\b[^>]{1,2000}>', html_text, re.I):
        tag = tag_m.group(0)
        km = re.search(r'(?:property|name)\s*=\s*(?:"([^"]+)"|\'([^\']+)\')', tag, re.I)
        vm = re.search(r'content\s*=\s*(?:"([^"]*)"|\'([^\']*)\')', tag, re.I)
        if not km or not vm:
            continue
        k = (km.group(1) or km.group(2) or '').strip().lower()
        v = html_mod.unescape((vm.group(1) if vm.group(1) is not None else vm.group(2)) or '').strip()
        if k and k not in out and v:
            out[k] = v
    return out


def _parse_mirror_author(title: str) -> tuple[str, str]:
    s = (title or '').strip()
    if not s:
        return '', ''
    m = re.search(r'\(@([A-Za-z0-9._]{1,60})\)', s)
    if m:
        handle = m.group(1)
        full = re.sub(r'\s*\(@[A-Za-z0-9._]{1,60}\)\s*', '', s).strip()
        return handle, full or handle
    m2 = re.match(r'^@([A-Za-z0-9._]{1,60})$', s)
    if m2:
        return m2.group(1), m2.group(1)
    return '', s


def _iso_to_yyyymmdd(raw: str) -> str:
    m = re.match(r'^(\d{4})-(\d{2})-(\d{2})', (raw or '').strip())
    return f'{m.group(1)}{m.group(2)}{m.group(3)}' if m else ''


def _is_ig_media_cdn_url(url: str, *, allow_mirrors: bool = False) -> bool:
    if not url or not url.startswith(('http://', 'https://')):
        return False
    u = urlsplit(url)
    host = (u.hostname or '').lower()
    if not host or host in ('instagram.com', 'www.instagram.com', 'm.instagram.com'):
        return False
    if host.endswith(('.fbcdn.net', '.cdninstagram.com')) or host in ('fbcdn.net', 'cdninstagram.com'):
        return True
    if allow_mirrors and host in _IG_ALLOWED_MEDIA_HOSTS:
        return True
    return False


def _guess_ig_cdn_kind(url: str, *, default_kind: str = 'video') -> tuple[str, str]:
    p = (urlsplit(url).path or '').lower()
    if p.endswith('.mp4') or '/o1/v/' in p or '/v/t2/' in p or '/v/t50.' in p or '/video/' in p or '/videos/' in p:
        return 'video', '.mp4'
    if p.endswith(('.jpg', '.jpeg', '.png', '.webp')) or '/v/t51.' in p or '/images/' in p:
        return 'image', '.jpg'
    return ('video', '.mp4') if default_kind == 'video' else ('image', '.jpg')


def _build_mirror_post(
    engine: str,
    shortcode: str,
    metas: dict[str, str],
    base_url: str,
    *,
    expect_video: bool = False,
    items_override: Optional[list[MediaItem]] = None,
    extra_headers: Optional[dict[str, str]] = None,
) -> Optional[ExtractedPost]:
    hdrs = dict(extra_headers or _IG_MIRROR_HEADERS)
    items: list[MediaItem] = list(items_override or [])

    og_vid = metas.get('og:video:secure_url') or metas.get('og:video') or metas.get('twitter:player:stream') or ''
    og_img = metas.get('og:image:secure_url') or metas.get('og:image') or metas.get('twitter:image') or ''
    if og_img in ('0', 'null', 'none'):
        og_img = ''
    if og_vid in ('0', 'null', 'none'):
        og_vid = ''

    vid_url = urljoin(base_url, og_vid) if og_vid else ''
    img_url = urljoin(base_url, og_img) if og_img else ''
    w = _safe_int(metas.get('og:video:width') or metas.get('twitter:player:width') or metas.get('og:image:width'))
    h = _safe_int(metas.get('og:video:height') or metas.get('twitter:player:height') or metas.get('og:image:height'))

    if not items:
        is_video_card = (
            expect_video
            or metas.get('og:type', '').lower().startswith('video')
            or metas.get('twitter:card', '').lower() == 'player'
            or bool(vid_url)
        )
        if vid_url:
            try:
                vid_url = validate_url(vid_url)
            except ValueError:
                return None
            if not _is_ig_media_cdn_url(vid_url, allow_mirrors=True):
                return None
            items.append(MediaItem(url=vid_url, kind='video', ext='.mp4', headers=hdrs, width=w, height=h))
        elif is_video_card:
            # Never deliver a static poster JPG for a Reel/video post when video URL is missing
            return None
        elif img_url and '/grid/' not in img_url:
            try:
                img_url = validate_url(img_url)
            except ValueError:
                return None
            if not _is_ig_media_cdn_url(img_url, allow_mirrors=True):
                return None
            items.append(MediaItem(url=img_url, kind='image', ext='.jpg', headers=hdrs, width=w, height=h))

    if not items:
        return None

    thumb_url = ''
    if img_url and '/grid/' not in img_url:
        try:
            cand = validate_url(img_url)
            if _is_ig_media_cdn_url(cand, allow_mirrors=True):
                thumb_url = cand
        except ValueError:
            thumb_url = ''

    handle, full_name = _parse_mirror_author(metas.get('og:title') or metas.get('twitter:title') or '')
    desc = (metas.get('og:description') or metas.get('twitter:description') or '').strip()
    meta = {
        'id': shortcode,
        'channel': handle,
        'username': handle,
        'uploader': full_name or handle,
        'fullname': full_name,
        'title': f'Post by {handle}' if handle else shortcode,
        'description': desc,
        'upload_date': _iso_to_yyyymmdd(metas.get('og:pubdate') or ''),
        'thumbnail': thumb_url,
    }
    return ExtractedPost(
        engine=engine, site='instagram', items=items, metadata=meta,
        thumbnail_url=thumb_url, headers=hdrs,
    )


async def _resolve_mirror_redirect(pool: HttpPool, media_url: str) -> str:
    """Resolve a single 302 from a mirror endpoint (e.g. uuinstagram `/videos/<sc>/1`) to direct CDN."""
    try:
        cur = validate_url(media_url)
        async with pool.aio.get(
            cur,
            headers=_IG_MIRROR_HEADERS,
            allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=8, connect=4),
        ) as resp:
            if resp.status in (301, 302, 303, 307, 308) and resp.headers.get('Location'):
                loc = validate_url(urljoin(cur, resp.headers['Location']))
                if _is_ig_media_cdn_url(loc):
                    return loc
    except Exception:
        pass
    return media_url


async def _ig_mirror_fxinstagram(url: str, pool: HttpPool) -> Optional[ExtractedPost]:
    """Distributed public mirror #1: FXinstagram (full author, caption, pubdate, 100% original MP4/JPG)."""
    sc = parse_instagram_shortcode(url)
    if not sc:
        return None
    pk = _ig_path_kind(url)
    mirror_url = f'https://www.fxinstagram.com/{pk}/{sc}/'
    try:
        async with pool.aio.get(
            validate_url(mirror_url),
            headers=_IG_MIRROR_HEADERS,
            allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=10, connect=5),
        ) as resp:
            if resp.status != 200:
                return None
            body = await resp.text(errors='replace')
    except Exception:
        return None
    metas = _parse_og_metas(body)
    return _build_mirror_post('ig_fxinstagram', sc, metas, mirror_url, expect_video=(pk == 'reel'))


async def _ig_mirror_uuinstagram(url: str, pool: HttpPool) -> Optional[ExtractedPost]:
    """Distributed public mirror #2: UUInstagram / InstaFix (video, photo, & up to 20-slide carousel support)."""
    sc = parse_instagram_shortcode(url)
    if not sc:
        return None
    pk = _ig_path_kind(url)
    mirror_url = f'https://www.uuinstagram.com/{pk}/{sc}/'
    try:
        async with pool.aio.get(
            validate_url(mirror_url),
            headers=_IG_MIRROR_HEADERS,
            allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=10, connect=5),
        ) as resp:
            if resp.status != 200:
                return None
            body = await resp.text(errors='replace')
    except Exception:
        return None

    metas = _parse_og_metas(body)
    items_override: list[MediaItem] = []

    # Multi-slide carousel on InstaFix advertises `/grid/<sc>` as og:image -> expand individual slides!
    og_img = metas.get('og:image') or ''
    is_carousel_grid = f'/grid/{sc}' in og_img
    if is_carousel_grid:
        for idx in range(1, 21):
            found_slide = False
            for sub in ('videos', 'images'):
                slide_url = f'https://www.uuinstagram.com/{sub}/{sc}/{idx}'
                try:
                    async with pool.aio.get(
                        validate_url(slide_url),
                        headers=_IG_MIRROR_HEADERS,
                        allow_redirects=False,
                        timeout=aiohttp.ClientTimeout(total=6, connect=4),
                    ) as sr:
                        if sr.status in (301, 302, 303, 307, 308) and sr.headers.get('Location'):
                            loc = validate_url(urljoin(slide_url, sr.headers['Location']))
                            if _is_ig_media_cdn_url(loc):
                                k, ext = _guess_ig_cdn_kind(loc, default_kind='video' if sub == 'videos' else 'image')
                                items_override.append(MediaItem(
                                    url=loc, kind=k, ext=ext,
                                    headers={'Referer': 'https://www.instagram.com/'},
                                ))
                                found_slide = True
                                break
                        elif sr.status == 200:
                            ct = (sr.headers.get('Content-Type') or '').split(';')[0].strip().lower()
                            if ct.startswith('video/'):
                                items_override.append(MediaItem(url=slide_url, kind='video', ext='.mp4', headers=_IG_MIRROR_HEADERS))
                                found_slide = True
                                break
                            if ct.startswith('image/'):
                                items_override.append(MediaItem(url=slide_url, kind='image', ext='.jpg', headers=_IG_MIRROR_HEADERS))
                                found_slide = True
                                break
                except Exception:
                    continue
            if not found_slide:
                break
        if not items_override:
            # Never fall back to InstaFix's low-res `/grid/` collage thumbnail for a carousel
            return None

    post = _build_mirror_post(
        'ig_uuinstagram', sc, metas, mirror_url,
        expect_video=(pk == 'reel'),
        items_override=items_override or None,
    )
    if post is None:
        return None
    # Unwrap `/videos/<sc>/1` or `/images/<sc>/1` redirects straight to Meta CDN for full 6x parallel speed
    for it in post.items:
        if 'uuinstagram.com/' in it.url:
            resolved = await _resolve_mirror_redirect(pool, it.url)
            if resolved != it.url:
                k, ext = _guess_ig_cdn_kind(resolved, default_kind=it.kind)
                if pk == 'reel' and k != 'video':
                    return None
                it.url = resolved
                it.kind = k
                it.ext = ext
                it.headers = {'Referer': 'https://www.instagram.com/'}
    return post


async def _ig_mirror_kkinstagram(url: str, pool: HttpPool) -> Optional[ExtractedPost]:
    """Distributed public mirror #3: KKInstagram (instant 302 redirect straight to fbcdn/cdninstagram)."""
    sc = parse_instagram_shortcode(url)
    if not sc:
        return None
    pk = _ig_path_kind(url)
    mirror_url = f'https://www.kkinstagram.com/{pk}/{sc}/'
    try:
        async with pool.aio.get(
            validate_url(mirror_url),
            headers=_IG_MIRROR_HEADERS,
            allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=10, connect=5),
        ) as resp:
            if resp.status in (301, 302, 303, 307, 308) and resp.headers.get('Location'):
                loc = validate_url(urljoin(mirror_url, resp.headers['Location']))
                if not _is_ig_media_cdn_url(loc):
                    return None
                kind, ext = _guess_ig_cdn_kind(loc, default_kind='video' if pk == 'reel' else 'image')
                if pk == 'reel' and kind != 'video':
                    return None
                ig_headers = {'Referer': 'https://www.instagram.com/'}
                return ExtractedPost(
                    engine='ig_kkinstagram',
                    site='instagram',
                    items=[MediaItem(url=loc, kind=kind, ext=ext, headers=ig_headers)],
                    metadata={'id': sc, 'title': sc},
                    headers=ig_headers,
                )
            if resp.status == 200:
                body = await resp.text(errors='replace')
                metas = _parse_og_metas(body)
                return _build_mirror_post('ig_kkinstagram', sc, metas, mirror_url, expect_video=(pk == 'reel'))
    except Exception:
        return None
    return None


IG_MIRROR_EXTRACTORS = (
    ('ig_fxinstagram', _ig_mirror_fxinstagram),
    ('ig_uuinstagram', _ig_mirror_uuinstagram),
    ('ig_kkinstagram', _ig_mirror_kkinstagram),
)


async def resolve_instagram_share_via_mirrors(url: str, pool: HttpPool) -> str:
    """Resolve `instagram.com/share/...` via distributed mirrors when direct Instagram returns 429."""
    u = urlsplit(url)
    path = u.path or ''
    if not _IG_SHARE_RE.match(path):
        return url
    for host in ('www.fxinstagram.com', 'www.uuinstagram.com', 'www.kkinstagram.com'):
        try:
            probe = validate_url(f'https://{host}{path}')
            async with pool.aio.get(
                probe,
                headers=_IG_MIRROR_HEADERS,
                allow_redirects=False,
                timeout=aiohttp.ClientTimeout(total=8, connect=4),
            ) as resp:
                if resp.status in (301, 302, 303, 307, 308) and resp.headers.get('Location'):
                    loc = validate_url(urljoin(probe, resp.headers['Location']))
                    if parse_instagram_shortcode(loc):
                        return normalize_social_url(loc)
                if resp.status == 200:
                    metas = _parse_og_metas(await resp.text(errors='replace'))
                    og_url = metas.get('og:url') or ''
                    if og_url and parse_instagram_shortcode(og_url):
                        return normalize_social_url(validate_url(og_url))
        except Exception:
            continue
    return url


async def extract_twitter(url: str, pool: HttpPool) -> Optional[ExtractedPost]:
    """Fast native X/Twitter extractor via FxTwitter / VxTwitter public JSON APIs (~200 ms).
    Handles single/multi videos, GIFs, single/multi photos (4x :orig), and quoted media."""
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.').removeprefix('mobile.')
    if host not in ('x.com', 'twitter.com'):
        return None
    m = _TW_STATUS_RE.match(u.path)
    if not m:
        return None
    user_hint = m.group(1) or 'i'
    tid = m.group(2)

    # Try api.fxtwitter.com first, fallback api.vxtwitter.com
    tweet = None
    engine_used = 'fxtwitter'
    for eng, api_url in (
        ('fxtwitter', f'https://api.fxtwitter.com/{user_hint}/status/{tid}'),
        ('vxtwitter', f'https://api.vxtwitter.com/{user_hint}/status/{tid}'),
    ):
        try:
            resp = await pool.safe_get(api_url)
            try:
                if resp.status != 200:
                    continue
                data = await resp.json(content_type=None)
            finally:
                resp.release()
            if eng == 'fxtwitter' and isinstance(data, dict) and isinstance(data.get('tweet'), dict):
                tweet = data['tweet']
                engine_used = 'fxtwitter'
                break
            if eng == 'vxtwitter' and isinstance(data, dict) and data.get('media_extended'):
                tweet = data
                engine_used = 'vxtwitter'
                break
        except Exception:
            continue
    if not tweet:
        return None

    items: list[MediaItem] = []
    thumb_url = ''

    if engine_used == 'fxtwitter':
        media_src = tweet.get('media') or {}
        if not (media_src.get('all') or media_src.get('videos') or media_src.get('photos')):
            # Check quoted tweet media if outer tweet is text-only quoting media
            quote = tweet.get('quote') or {}
            media_src = quote.get('media') or {}
        all_media = media_src.get('all') or (
            (media_src.get('videos') or []) + (media_src.get('photos') or [])
        )
        for m_item in all_media[:20]:
            mtype = (m_item.get('type') or '').lower()
            if mtype in ('video', 'gif'):
                best_url = m_item.get('url') or ''
                best_br = -1
                for var in (m_item.get('variants') or []):
                    if (var.get('content_type') or '') == 'video/mp4' and var.get('url'):
                        br = int(var.get('bitrate') or 0)
                        if br >= best_br:
                            best_br = br
                            best_url = var['url']
                if best_url:
                    items.append(MediaItem(
                        url=best_url, kind='video', ext='.mp4',
                        width=int(m_item.get('width') or 0), height=int(m_item.get('height') or 0),
                    ))
                    if not thumb_url and m_item.get('thumbnail_url'):
                        thumb_url = m_item['thumbnail_url']
            elif mtype == 'photo' and m_item.get('url'):
                purl = m_item['url']
                if 'pbs.twimg.com/media/' in purl and 'name=' not in purl:
                    sep = '&' if '?' in purl else '?'
                    purl = f'{purl}{sep}name=orig'
                items.append(MediaItem(
                    url=purl, kind='image', ext='.jpg',
                    width=int(m_item.get('width') or 0), height=int(m_item.get('height') or 0),
                ))
        if not items:
            return None
        author = tweet.get('author') or {}
        handle = author.get('screen_name') or ''
        name = author.get('name') or ''
        dur = None
        for v in (media_src.get('videos') or []):
            if v.get('duration'):
                dur = int(round(float(v['duration'])))
                break
        meta = {
            'id': str(tweet.get('id') or tid),
            'uploader_id': handle,
            'uploader': name or handle,
            'title': (tweet.get('text') or '')[:120],
            'description': (tweet.get('text') or '').strip(),
            'like_count': tweet.get('likes'),
            'view_count': tweet.get('views'),
            'comment_count': tweet.get('replies'),
            'duration': dur,
            'upload_date': _ts_to_yyyymmdd(tweet.get('created_timestamp')),
            'thumbnail': thumb_url,
        }
        return ExtractedPost(engine='fxtwitter', site='twitter', items=items, metadata=meta, thumbnail_url=thumb_url)

    # VxTwitter format
    for m_item in (tweet.get('media_extended') or [])[:20]:
        mtype = (m_item.get('type') or '').lower()
        murl = m_item.get('url') or ''
        if not murl:
            continue
        if mtype in ('video', 'gif'):
            items.append(MediaItem(url=murl, kind='video', ext='.mp4'))
            if not thumb_url and m_item.get('thumbnail_url'):
                thumb_url = m_item['thumbnail_url']
        elif mtype == 'image':
            items.append(MediaItem(url=murl, kind='image', ext='.jpg'))
    if not items:
        return None
    meta = {
        'id': str(tweet.get('tweetID') or tid),
        'uploader_id': tweet.get('user_screen_name') or '',
        'uploader': tweet.get('user_name') or '',
        'title': (tweet.get('text') or '')[:120],
        'description': (tweet.get('text') or '').strip(),
        'like_count': tweet.get('likes'),
        'comment_count': tweet.get('replies'),
        'upload_date': _ts_to_yyyymmdd(tweet.get('date_epoch')),
        'thumbnail': thumb_url,
    }
    return ExtractedPost(engine='vxtwitter', site='twitter', items=items, metadata=meta, thumbnail_url=thumb_url)


def _unwrap_tweet_result(node: object) -> dict:
    if not isinstance(node, dict):
        return {}
    if node.get('__typename') == 'TweetWithVisibilityResults' and isinstance(node.get('tweet'), dict):
        return node['tweet']
    return node


def _tweet_user_info(tweet: dict) -> tuple[str, str, Optional[bool]]:
    """Return `(screen_name, display_name, is_protected)` from a GraphQL Tweet node.

    Fails closed: returns `is_protected=None` when X omits explicit boolean `protected`
    fields so non-owner requests never treat an unknown schema as public.
    """
    user_res = ((tweet.get('core') or {}).get('user_results') or {}).get('result') or {}
    if not isinstance(user_res, dict) or not user_res:
        return '', '', None
    legacy = user_res.get('legacy') or {}
    core = user_res.get('core') or {}
    privacy = user_res.get('privacy') or {}
    handle = str(legacy.get('screen_name') or core.get('screen_name') or '').strip()
    name = str(legacy.get('name') or core.get('name') or handle).strip()
    prot_vals = [
        v for v in (legacy.get('protected'), privacy.get('protected'))
        if isinstance(v, bool)
    ]
    if not prot_vals:
        return handle, name, None
    return handle, name, any(prot_vals)


def _parse_graphql_media(tweet: dict) -> tuple[list[MediaItem], str, Optional[int]]:
    legacy = tweet.get('legacy') or {}
    media_list = (
        (legacy.get('extended_entities') or {}).get('media')
        or (legacy.get('entities') or {}).get('media')
        or []
    )
    items: list[MediaItem] = []
    thumb_url = ''
    duration: Optional[int] = None

    for m_item in media_list[:20]:
        if not isinstance(m_item, dict):
            continue
        mtype = str(m_item.get('type') or '').lower()
        orig_info = m_item.get('original_info') or {}
        w = int(orig_info.get('width') or 0)
        h = int(orig_info.get('height') or 0)
        if mtype in ('video', 'animated_gif'):
            vinfo = m_item.get('video_info') or {}
            best_url = ''
            best_br = -1
            for var in (vinfo.get('variants') or []):
                if not isinstance(var, dict):
                    continue
                if (var.get('content_type') or '') == 'video/mp4' and var.get('url'):
                    br = int(var.get('bitrate') or 0)
                    if br >= best_br:
                        best_br = br
                        best_url = str(var['url'])
            if best_url:
                items.append(MediaItem(url=best_url, kind='video', ext='.mp4', width=w, height=h))
                if not thumb_url and m_item.get('media_url_https'):
                    thumb_url = str(m_item['media_url_https'])
                if duration is None and vinfo.get('duration_millis'):
                    try:
                        duration = max(1, int(round(float(vinfo['duration_millis']) / 1000.0)))
                    except (TypeError, ValueError):
                        pass
        elif mtype == 'photo' and m_item.get('media_url_https'):
            purl = str(m_item['media_url_https'])
            if 'pbs.twimg.com/media/' in purl and 'name=' not in purl:
                sep = '&' if '?' in purl else '?'
                purl = f'{purl}{sep}name=orig'
            items.append(MediaItem(url=purl, kind='image', ext='.jpg', width=w, height=h))
            if not thumb_url:
                thumb_url = purl

    return items, thumb_url, duration


def _extract_embedded_status_id(tweet: dict) -> Optional[str]:
    """Extract a linked `x.com/<user>/status/<id>` target from tweet URL entities (e.g. reused `/video/1`)."""
    urls = ((tweet.get('legacy') or {}).get('entities') or {}).get('urls') or []
    for ent in urls:
        if not isinstance(ent, dict):
            continue
        expanded = str(ent.get('expanded_url') or ent.get('url') or '').strip()
        if not expanded:
            continue
        eu = urlsplit(expanded)
        ehost = (eu.hostname or '').lower().removeprefix('www.').removeprefix('m.').removeprefix('mobile.')
        if ehost not in ('x.com', 'twitter.com'):
            continue
        m = _TW_STATUS_RE.match(eu.path)
        if m:
            return m.group(2)
    return None


def _twitter_created_to_yyyymmdd(created_at: object) -> str:
    if not isinstance(created_at, str) or not created_at.strip():
        return ''
    try:
        parsed = dt.datetime.strptime(created_at.strip(), '%a %b %d %H:%M:%S %z %Y')
        return parsed.strftime('%Y%m%d')
    except ValueError:
        return ''


def _unavailable_reason_error(reason: str, *, is_origin: bool = False) -> TwitterAccessError:
    r = (reason or '').strip().lower()
    if r == 'suspended':
        return TwitterAccessError(
            'Автор оригинального видео в X заблокирован, ролик удалён с серверов X.'
            if is_origin else 'Аккаунт автора в X заблокирован, публикация недоступна.'
        )
    if r in ('bouncedeleted', 'deleted'):
        return TwitterAccessError(
            'Оригинальное видео удалено в X.' if is_origin else 'Публикация удалена в X.'
        )
    if r == 'protected':
        return TwitterAccessError(
            'Оригинальный аккаунт в X закрытый. Бот скачивает только публичные публикации.'
            if is_origin else 'Аккаунт в X закрытый. Бот скачивает только публичные публикации.'
        )
    return TwitterAccessError(
        'Оригинальное видео недоступно или удалено в X.'
        if is_origin else 'Публикация удалена или недоступна в X.'
    )


def _extract_twitter_graphql_sync(
    tid: str,
    cookies: Path,
    *,
    proxy: str = '',
    allow_protected: bool = False,
) -> tuple[Optional[ExtractedPost], bool, bool]:
    """Run authenticated X GraphQL lookup using yt-dlp's up-to-date TwitterIE.

    Returns `(post_or_None, is_protected, verified_public)`.
    Raises `TwitterAccessError` for definitively inaccessible/protected/suspended tweets.
    """
    import yt_dlp
    from yt_dlp.extractor.twitter import TwitterIE

    with tempfile.TemporaryDirectory(prefix='instasaver_xck_') as tmpdir:
        jar = Path(tmpdir) / 'twitter.cookies'
        shutil.copyfile(cookies, jar)
        jar.chmod(0o600)
        opts = {
            'cookiefile': str(jar),
            'quiet': True,
            'no_warnings': True,
            'ignoreconfig': True,
            'socket_timeout': 15,
            'proxy': proxy or '',
        }
        with yt_dlp.YoutubeDL(opts) as ydl:
            ie = TwitterIE(ydl)
            if not ie.is_logged_in:
                COOKIE_HEALTH.mark_bad(cookies)
                return None, False, False

            def _fetch_raw(tweet_id: str) -> dict:
                try:
                    raw = ie._call_graphql_api(ie._GRAPHQL_ENDPOINT, tweet_id)
                except Exception as exc:
                    msg = str(exc).lower()
                    if 'not authorized' in msg or 'protected' in msg:
                        raise TwitterAccessError(
                            'Аккаунт в X закрытый. Бот скачивает только публичные публикации.'
                        ) from None
                    if 'could not authenticate you' in msg or 'bad authentication data' in msg:
                        COOKIE_HEALTH.mark_bad(cookies)
                        return {'__auth_dead__': True}
                    raise
                return raw if isinstance(raw, dict) else {}

            raw = _fetch_raw(tid)
            if raw.get('__auth_dead__'):
                return None, False, False

            res = (raw.get('tweetResult') or {}).get('result')
            if not isinstance(res, dict) or not res:
                raise TwitterAccessError('Публикация удалена или недоступна в X.')

            typename = str(res.get('__typename') or '')
            if typename in ('TweetUnavailable', 'TweetTombstone'):
                reason = str(res.get('reason') or '')
                if reason.lower() == 'nsfwloggedout':
                    return None, False, False
                raise _unavailable_reason_error(reason, is_origin=False)

            tweet = _unwrap_tweet_result(res)
            handle, name, prot_flag = _tweet_user_info(tweet)
            if prot_flag is not False and not allow_protected:
                raise TwitterAccessError('Аккаунт в X закрытый. Бот скачивает только публичные публикации.')

            COOKIE_HEALTH.mark_good(cookies)
            items, thumb_url, duration = _parse_graphql_media(tweet)
            any_protected = bool(prot_flag)
            all_verified_public = prot_flag is False

            # 0) Retweeted status media fallback (fail-closed on original author)
            if not items:
                rt_res = ((tweet.get('legacy') or {}).get('retweeted_status_result') or {}).get('result')
                if isinstance(rt_res, dict) and rt_res.get('__typename') not in ('TweetUnavailable', 'TweetTombstone'):
                    rt_tweet = _unwrap_tweet_result(rt_res)
                    _, _, rt_prot = _tweet_user_info(rt_tweet)
                    if rt_prot is not False and not allow_protected:
                        raise TwitterAccessError('Аккаунт в X закрытый. Бот скачивает только публичные публикации.')
                    rt_items, rt_thumb, rt_dur = _parse_graphql_media(rt_tweet)
                    if rt_items:
                        items, thumb_url, duration = rt_items, rt_thumb, rt_dur
                        any_protected = any_protected or bool(rt_prot)
                        all_verified_public = all_verified_public and (rt_prot is False)

            # 1) Quoted tweet media fallback
            if not items:
                q_res = (tweet.get('quoted_status_result') or {}).get('result')
                if isinstance(q_res, dict) and q_res.get('__typename') not in ('TweetUnavailable', 'TweetTombstone'):
                    q_tweet = _unwrap_tweet_result(q_res)
                    _, _, q_prot = _tweet_user_info(q_tweet)
                    if q_prot is not False and not allow_protected:
                        raise TwitterAccessError('Аккаунт в X закрытый. Бот скачивает только публичные публикации.')
                    q_items, q_thumb, q_dur = _parse_graphql_media(q_tweet)
                    if q_items:
                        items, thumb_url, duration = q_items, q_thumb, q_dur
                        any_protected = any_protected or bool(q_prot)
                        all_verified_public = all_verified_public and (q_prot is False)

            # 2) Single-hop embedded /video/1 status URL fallback (common on repost/aggregator accounts)
            if not items:
                inner_tid = _extract_embedded_status_id(tweet)
                if inner_tid and inner_tid != tid:
                    inner_raw = _fetch_raw(inner_tid)
                    if inner_raw.get('__auth_dead__'):
                        return None, any_protected, False
                    inner_res = (inner_raw.get('tweetResult') or {}).get('result')
                    if not isinstance(inner_res, dict) or not inner_res:
                        raise TwitterAccessError('Оригинальное видео удалено или недоступно в X.')
                    inner_type = str(inner_res.get('__typename') or '')
                    if inner_type in ('TweetUnavailable', 'TweetTombstone'):
                        reason = str(inner_res.get('reason') or '')
                        if reason.lower() == 'nsfwloggedout':
                            return None, any_protected, False
                        raise _unavailable_reason_error(reason, is_origin=True)
                    inner_tweet = _unwrap_tweet_result(inner_res)
                    _, _, inner_prot = _tweet_user_info(inner_tweet)
                    if inner_prot is not False and not allow_protected:
                        raise TwitterAccessError(
                            'Оригинальный аккаунт в X закрытый. Бот скачивает только публичные публикации.'
                        )
                    inner_items, inner_thumb, inner_dur = _parse_graphql_media(inner_tweet)
                    if inner_items:
                        items, thumb_url, duration = inner_items, inner_thumb, inner_dur
                        any_protected = any_protected or bool(inner_prot)
                        all_verified_public = all_verified_public and (inner_prot is False)
                    else:
                        all_verified_public = all_verified_public and (inner_prot is False)

            if not items:
                # Only permit downstream yt-dlp/gallery-dl cookie fallback if outer tweet has no unverified nested targets
                has_unverified_nested = bool(
                    (tweet.get('quoted_status_result') or {}).get('result')
                    or ((tweet.get('legacy') or {}).get('retweeted_status_result') or {}).get('result')
                ) and not all_verified_public
                return None, any_protected, (all_verified_public and not has_unverified_nested)

            legacy = tweet.get('legacy') or {}
            full_text = str(legacy.get('full_text') or '').strip()
            views_raw = (tweet.get('views') or {}).get('count')
            try:
                view_count = int(views_raw) if views_raw is not None else None
            except (TypeError, ValueError):
                view_count = None
            meta = {
                'id': str(tweet.get('rest_id') or tid),
                'uploader_id': handle,
                'uploader': name or handle,
                'title': full_text[:120],
                'description': full_text,
                'like_count': legacy.get('favorite_count'),
                'view_count': view_count,
                'comment_count': legacy.get('reply_count'),
                'duration': duration,
                'upload_date': _twitter_created_to_yyyymmdd(legacy.get('created_at')),
                'thumbnail': thumb_url,
            }
            post = ExtractedPost(
                engine='x_graphql_auth',
                site='twitter',
                items=items,
                metadata=meta,
                thumbnail_url=thumb_url,
            )
            return post, any_protected, all_verified_public


async def extract_twitter_graphql(
    url: str,
    cookies: Path,
    *,
    proxy: str = '',
    allow_protected: bool = False,
) -> tuple[Optional[ExtractedPost], bool, bool]:
    """Authenticated X/Twitter GraphQL extractor for age-restricted 18+ videos & photos.

    Strictly verifies author `protected` status before returning media when `allow_protected=False`.
    Returns `(ExtractedPost | None, is_protected, verified_public)`.
    """
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.').removeprefix('mobile.')
    if host not in ('x.com', 'twitter.com'):
        return None, False, False
    m = _TW_STATUS_RE.match(u.path)
    if not m:
        return None, False, False
    tid = m.group(2)
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(
                _extract_twitter_graphql_sync,
                tid,
                cookies,
                proxy=proxy,
                allow_protected=allow_protected,
            ),
            timeout=25.0,
        )
    except TwitterAccessError:
        raise
    except AttributeError as exc:
        log.warning('yt-dlp TwitterIE internal API changed during X GraphQL extract (%s): %s', tid, exc)
        return None, False, False
    except Exception as exc:
        log.info('Authenticated X GraphQL extract failed for %s: %s', tid, exc)
        return None, False, False


async def extract_tiktok_tikwm(url: str, pool: HttpPool) -> Optional[ExtractedPost]:
    """TikWM public API extractor — handles TikTok photo slideshows (/photo/) natively AND
    serves as a rock-solid HD watermark-free video fallback."""
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.')
    if not (host == 'tiktok.com' or host.endswith('.tiktok.com')):
        return None
    try:
        r = await pool.curl.post(
            'https://www.tikwm.com/api/',
            data={'url': url, 'hd': '1'},
            discard_cookies=True,
            timeout=12,
        )
        if r.status_code != 200:
            return None
        payload = r.json()
    except Exception:
        return None
    if not isinstance(payload, dict) or payload.get('code') != 0:
        return None
    d = payload.get('data') or {}
    if not isinstance(d, dict):
        return None

    items: list[MediaItem] = []
    images = d.get('images') or []
    if images:
        for img_url in images[:25]:
            if isinstance(img_url, str) and img_url.startswith('http'):
                items.append(MediaItem(url=img_url, kind='image', ext='.jpg'))
    else:
        vid_url = d.get('hdplay') or d.get('play') or ''
        if vid_url and vid_url.startswith('http'):
            items.append(MediaItem(url=vid_url, kind='video', ext='.mp4'))
    if not items:
        return None

    author = d.get('author') or {}
    handle = author.get('unique_id') or ''
    nick = author.get('nickname') or ''
    music = d.get('music_info') or {}
    thumb_url = d.get('origin_cover') or d.get('cover') or ''
    meta = {
        'id': str(d.get('id') or ''),
        'uploader': handle,
        'uploader_id': handle,
        'channel': nick or handle,
        'title': (d.get('title') or '')[:200],
        'description': (d.get('title') or '').strip(),
        'view_count': d.get('play_count'),
        'like_count': d.get('digg_count'),
        'comment_count': d.get('comment_count'),
        'duration': d.get('duration'),
        'upload_date': _ts_to_yyyymmdd(d.get('create_time')),
        'artist': music.get('author') or nick or handle,
        'track': music.get('title') or '',
        'thumbnail': thumb_url,
    }
    return ExtractedPost(engine='tikwm', site='tiktok', items=items, metadata=meta, thumbnail_url=thumb_url)


async def extract_threads(url: str, pool: HttpPool) -> Optional[ExtractedPost]:
    """Native Threads (threads.net / threads.com) HTML/JSON extractor for photos, carousels, and videos."""
    validate_url(url)
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.')
    if host not in ('threads.net', 'threads.com'):
        return None
    try:
        r = await pool.curl.get(url, headers={'Sec-Fetch-Mode': 'navigate'}, discard_cookies=True, timeout=12)
        if r.status_code != 200:
            return None
        body = r.text
    except Exception:
        return None

    # Find post JSON blocks inside ScheduledServerJS script tags
    post = None
    code_m = re.search(r'/post/([A-Za-z0-9_-]+)', u.path)
    target_code = code_m.group(1) if code_m else ''

    def _walk(obj):
        nonlocal post
        if post is not None:
            return
        if isinstance(obj, dict):
            if obj.get('code') == target_code and ('video_versions' in obj or 'image_versions2' in obj or 'carousel_media' in obj):
                post = obj
                return
            for v in obj.values():
                if isinstance(v, (dict, list)):
                    _walk(v)
        elif isinstance(obj, list):
            for v in obj:
                if isinstance(v, (dict, list)):
                    _walk(v)

    for m in re.finditer(r'<script[^>]+type="application/json"[^>]*>(.*?)</script>', body, re.S):
        raw = m.group(1)
        if target_code and target_code not in raw:
            continue
        if 'image_versions2' not in raw and 'video_versions' not in raw:
            continue
        try:
            _walk(json.loads(raw))
        except Exception:
            continue
        if post is not None:
            break

    if not isinstance(post, dict):
        return None

    th_headers = {'Referer': f'https://{host}/'}
    items: list[MediaItem] = []
    carousel = post.get('carousel_media') or []
    if carousel:
        for slide in carousel[:25]:
            if slide.get('video_versions'):
                vu, au, vw, vh = _pick_best_ig_video(slide)
                if vu:
                    items.append(MediaItem(url=vu, audio_url=au, kind='video', ext='.mp4', headers=th_headers, width=vw, height=vh))
                    continue
            iu, iw, ih = _pick_best_ig_image(slide)
            if iu:
                items.append(MediaItem(url=iu, kind='image', ext='.jpg', headers=th_headers, width=iw, height=ih))
    elif post.get('video_versions'):
        vu, au, vw, vh = _pick_best_ig_video(post)
        if vu:
            items.append(MediaItem(url=vu, audio_url=au, kind='video', ext='.mp4', headers=th_headers, width=vw, height=vh))
    else:
        iu, iw, ih = _pick_best_ig_image(post)
        if iu:
            items.append(MediaItem(url=iu, kind='image', ext='.jpg', headers=th_headers, width=iw, height=ih))
    if not items:
        return None

    user = post.get('user') or {}
    handle = user.get('username') or ''
    cap_obj = post.get('caption')
    caption = (cap_obj.get('text') if isinstance(cap_obj, dict) else '') or ''
    thumb_url, _, _ = _pick_best_ig_image(post)
    meta = {
        'id': target_code or str(post.get('pk') or ''),
        'uploader': handle,
        'channel': handle,
        'uploader_url': f'https://www.threads.com/@{handle}' if handle else None,
        'title': caption[:120] or f'Threads post by {handle}',
        'description': html_mod.unescape(caption).strip(),
        'like_count': post.get('like_count'),
        'upload_date': _ts_to_yyyymmdd(post.get('taken_at')),
        'thumbnail': thumb_url,
    }
    return ExtractedPost(engine='threads_native', site='threads', items=items, metadata=meta,
                         thumbnail_url=thumb_url, headers=th_headers)
