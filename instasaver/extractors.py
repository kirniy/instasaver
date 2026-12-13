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
from urllib.parse import parse_qsl, urlencode, urlsplit

from .net import HttpPool, validate_url

log = logging.getLogger('instasaver.extractors')

_IG_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
_IG_APP_ID = '936619743392459'
_IG_POLARIS_DOC_ID = '27130156389949648'
_IG_LSD_TTL = 1800.0
_IG_LSD_STATE: dict[str, object] = {'token': '', 'expires': 0.0}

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
    if host not in ('instagram.com', 'instagr.am', 'ddinstagram.com', 'kkinstagram.com'):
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


async def _get_ig_lsd(pool: HttpPool, shortcode: str) -> str:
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


async def _ig_polaris(pool: HttpPool, shortcode: str) -> Optional[ExtractedPost]:
    media_id = shortcode_to_media_id(shortcode)
    if not media_id:
        return None
    lsd = await _get_ig_lsd(pool, shortcode)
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
            if r.status_code in (401, 403):
                _IG_LSD_STATE['expires'] = 0.0
            return None
        j = r.json()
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


async def _ig_embed(pool: HttpPool, shortcode: str) -> Optional[ExtractedPost]:
    try:
        r = await pool.curl.get(
            f'https://www.instagram.com/p/{shortcode}/embed/captioned/',
            headers={'Referer': 'https://www.instagram.com/'},
            discard_cookies=True,
            timeout=10,
        )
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


async def extract_instagram(url: str, pool: HttpPool) -> Optional[ExtractedPost]:
    """Race Polaris Logged-Out GraphQL and Embed/Captioned in parallel (~250-450 ms, zero cookies)."""
    shortcode = parse_instagram_shortcode(url)
    if not shortcode:
        return None
    pol_res, emb_res = await asyncio.gather(
        _ig_polaris(pool, shortcode),
        _ig_embed(pool, shortcode),
        return_exceptions=True,
    )
    pol = pol_res if isinstance(pol_res, ExtractedPost) else None
    emb = emb_res if isinstance(emb_res, ExtractedPost) else None
    if pol is not None:
        # Enrich any missing fields from embed
        if emb is not None:
            for k in ('description', 'like_count', 'comment_count', 'view_count', 'duration', 'upload_date', 'thumbnail'):
                if not pol.metadata.get(k) and emb.metadata.get(k):
                    pol.metadata[k] = emb.metadata[k]
            if not pol.thumbnail_url and emb.thumbnail_url:
                pol.thumbnail_url = emb.thumbnail_url
        return pol
    return emb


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
