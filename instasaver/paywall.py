"""Paywall/article text resolver (Dec 2026): ladder -> FlareSolverr -> freedium -> r.jina.ai.

When the media engines cannot deliver anything from a link (news articles behind
paywalls or JS challenges), this resolver fetches the readable article text through
self-hosted helpers and the bot sends it as a text card.

- LADDER_URL      self-hosted ladder (12ft.io-style rules proxy), e.g. http://127.0.0.1:18092
- FLARESOLVERR_URL FlareSolverr browser API for Cloudflare pages, e.g. http://127.0.0.1:18093/v1
"""
from __future__ import annotations

import asyncio
import html as htmllib
import json
import logging
import os
import re
import time
import uuid
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urljoin, urlsplit

import aiohttp

log = logging.getLogger('instasaver')

UA = (
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
    'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36'
)
_CHALLENGE_MARKERS = (
    'just a moment', 'cf-chl', 'challenge-platform', 'attention required',
    'enable javascript and cookies', 'enable javascript to', 'are you a robot',
    'px-captcha', 'captcha-delivery', 'datadome', 'performing security verification',
    'client challenge', 'security verification',
)
_BOILERPLATE_MARKERS = (
    'page not found', '404', 'not found', 'domain for sale', 'домен продается',
    'sign in to continue', 'subscribe now', 'access denied',
)
_MIN_TEXT = 300


class PaywallError(Exception):
    pass


def paywall_services_configured() -> bool:
    return bool(_ladder_base() or _flaresolverr_base())


def looks_like_article(url: str) -> bool:
    """A link worth text-resolving when media engines failed: news/article-shaped path."""
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.')
    if not host or '.' not in host:
        return False
    if host.endswith(('youtube.com', 'youtu.be', 'tiktok.com', 'instagram.com', 'instagr.am',
                      'x.com', 'twitter.com', 'threads.com', 'threads.net', 't.me', 'telegram.me',
                      'pinterest.com', 'reddit.com', 'vk.com', 'vk.ru', 'bsky.app', 'discord.com')):
        return False
    if host in ('music.yandex.ru',) or host.endswith('.music.yandex.ru'):
        return False
    path = u.path or '/'
    if re.search(r'\.(jpg|jpeg|png|gif|webp|mp4|mov|mkv|avi|mp3|flac|m4a|zip|pdf|svg|ico)$', path, re.I):
        return False
    parts = [p for p in path.split('/') if p]
    if len(parts) >= 2:
        return True
    if len(parts) == 1 and len(parts[0]) >= 12 and '-' in parts[0]:
        return True  # slug-style single segment (slate.com/<slug>.html)
    return False


def _ladder_base() -> str:
    return os.getenv('LADDER_URL', '').strip().rstrip('/')


def _flaresolverr_base() -> str:
    return os.getenv('FLARESOLVERR_URL', '').strip().rstrip('/')


def _looks_blocked(text: str) -> bool:
    low = (text or '')[:6000].lower()
    return any(m in low for m in _CHALLENGE_MARKERS)


def _looks_dead(text: str) -> bool:
    low = (text or '')[:2000].lower()
    title = re.search(r'<title[^>]*>([^<]{3,120})', low)
    head = (title.group(1) if title else low[:400])
    return any(m in head for m in _BOILERPLATE_MARKERS)


# -----------------------------------------------------------------------------
# readable text extraction
# -----------------------------------------------------------------------------

_DROP_TAGS = ('script', 'style', 'noscript', 'nav', 'header', 'footer', 'aside', 'form',
              'button', 'svg', 'iframe', 'figure', 'picture', 'video', 'audio', 'source')
_BLOCK_TAGS = ('p', 'h1', 'h2', 'h3', 'blockquote', 'li', 'pre')


def _strip_tags(html: str) -> str:
    s = html
    for tag in _DROP_TAGS:
        s = re.sub(rf'<{tag}\b[^>]*>.*?</{tag}>', ' ', s, flags=re.S | re.I)
        s = re.sub(rf'<{tag}\b[^>]*/?>', ' ', s, flags=re.I)
    return s


def _html_to_text(fragment: str) -> list[str]:
    out: list[str] = []
    for m in re.finditer(rf'<({"|".join(_BLOCK_TAGS)})\b[^>]*>(.*?)</\1>', fragment, re.S | re.I):
        t = htmllib.unescape(re.sub(r'<[^>]+>', ' ', m.group(2)))
        t = re.sub(r'\s+', ' ', t).strip()
        if len(t) >= 60:
            out.append(t)
    return out


def _meta(html: str, *names: str) -> str:
    for name in names:
        m = re.search(
            rf'<meta[^>]+(?:property|name)=["\']{re.escape(name)}["\'][^>]+content=["\']([^"\']{{3,300}})',
            html, re.I)
        if not m:
            m = re.search(
                rf'<meta[^>]+content=["\']([^"\']{{3,300}})["\'][^>]+(?:property|name)=["\']{re.escape(name)}["\']',
                html, re.I)
        if m:
            return htmllib.unescape(m.group(1)).strip()
    return ''


def _score_container(fragment: str) -> int:
    paras = _html_to_text(fragment)
    text = ' '.join(paras)
    if not paras:
        return 0
    return len(text) + 40 * len(paras)


def extract_article(html: str) -> tuple[str, list[str]]:
    """(title, paragraphs) from raw article HTML. Best-effort readability."""
    title = _meta(html, 'og:title', 'twitter:title') or ''
    if not title:
        m = re.search(r'<h1\b[^>]*>(.*?)</h1>', html, re.S | re.I)
        title = htmllib.unescape(re.sub(r'<[^>]+>', ' ', m.group(1))).strip() if m else ''
        title = re.sub(r'\s+', ' ', title)
    if not title:
        m = re.search(r'<title[^>]*>([^<]{3,160})', html, re.I)
        title = htmllib.unescape(m.group(1)).strip() if m else ''

    body = _strip_tags(html)

    # prefer semantic containers; score by paragraph text volume
    candidates: list[str] = []
    for pattern in (r'<article\b[^>]*>.*?</article>', r'<main\b[^>]*>.*?</main>',
                    r'<div\b[^>]*(?:id=["\'](?:main-content|article-body|article-body-container)|class=["\'][^"\']*(?:article|post|story|entry)[^"\']*)["\'][^>]*>.*?</div>'):
        candidates.extend(m.group(0) for m in re.finditer(pattern, body, re.S | re.I))
    best_paras: list[str] = []
    best_score = 0
    for frag in candidates or [body]:
        paras = _html_to_text(frag)
        score = _score_container(frag)
        if score > best_score:
            best_score, best_paras = score, paras
    full = _html_to_text(body)
    if len(' '.join(full)) > len(' '.join(best_paras)) * 1.6:
        best_paras = full  # semantic container looked too small; whole body wins
    return title.strip(), best_paras


def _markdown_from_jina(md: str) -> tuple[str, list[str]]:
    title = ''
    m = re.search(r'(?m)^Title:\s*(.+)$', md)
    if m:
        title = m.group(1).strip()
    body = md
    m = re.search(r'Markdown Content:\s*', body)
    if m:
        body = body[m.end():]
    paras: list[str] = []
    for block in re.split(r'\n\s*\n', body):
        t = block.strip()
        if not t or t.startswith(('URL Source:', 'Markdown Content:', 'Warning:')):
            continue
        t = re.sub(r'!\[[^\]]*\]\([^)]*\)', '', t)          # images
        t = re.sub(r'\[([^\]]*)\]\((?:[^)]*)\)', r'\1', t)  # links -> label
        t = re.sub(r'^#{1,6}\s*', '', t).strip()
        t = re.sub(r'(?m)^\s*[-*+]\s+', '', t).strip()
        t = re.sub(r'\n+', '\n', t).strip()
        if len(t) >= 60:
            paras.append(t)
    return title, paras


# -----------------------------------------------------------------------------
# sources
# -----------------------------------------------------------------------------

async def _get(session: aiohttp.ClientSession, url: str, *, headers: Optional[dict] = None,
               timeout: int = 25, max_bytes: int = 4_000_000) -> tuple[int, str]:
    async with session.get(url, headers=headers or {'User-Agent': UA},
                           timeout=aiohttp.ClientTimeout(total=timeout),
                           max_redirects=6, ssl=False) as r:
        body = await r.text(errors='replace')
        return r.status, body[:max_bytes]


async def _via_ladder(session: aiohttp.ClientSession, url: str) -> Optional[str]:
    base = _ladder_base()
    if not base:
        return None
    try:
        status, body = await _get(
            session, f'{base}/{quote(url, safe="")}',
            headers={'User-Agent': UA, 'Accept': 'text/html'}, timeout=25)
        if status == 200 and len(body) > 800 and not _looks_blocked(body):
            return body
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as e:
        log.info('paywall ladder failed (%s)', type(e).__name__)
    return None


async def _via_flaresolverr(session: aiohttp.ClientSession, url: str) -> Optional[str]:
    base = _flaresolverr_base()
    if not base:
        return None
    payload = {
        'sessionId': str(uuid.uuid4())[:16], 'cmd': 'request.get',
        'maxTimeWaitingForResponse': 75, 'url': url, 'userAgent': UA,
    }
    try:
        async with session.post(base, json=payload, timeout=aiohttp.ClientTimeout(total=95), ssl=False) as r:
            if r.status != 200:
                return None
            data = await r.json(loads=json.loads)
        sol = data.get('solution') or {}
        page = sol.get('response') or ''
        if sol.get('status') == 200 and len(page) > 1000 and not _looks_blocked(page):
            return page
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError) as e:
        log.info('paywall flaresolverr failed (%s)', type(e).__name__)
    return None


async def _via_freedium(session: aiohttp.ClientSession, url: str) -> Optional[str]:
    try:
        status, body = await _get(
            session, 'https://freedium.cfd/' + url,
            headers={'User-Agent': UA, 'Accept': 'text/html'}, timeout=25)
        if status == 200 and len(body) > 4000 and not _looks_blocked(body) and not _looks_dead(body):
            return body
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
        pass
    return None


async def _via_jina(session: aiohttp.ClientSession, url: str) -> Optional[str]:
    try:
        status, body = await _get(
            session, 'https://r.jina.ai/' + url,
            headers={'User-Agent': UA, 'Accept': 'text/markdown'}, timeout=40)
        if status == 200 and len(body) > 1500 and not _looks_blocked(body):
            return body
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
        pass
    return None


# -----------------------------------------------------------------------------
# entry point
# -----------------------------------------------------------------------------

def _safe_name(text: str, limit: int = 120) -> str:
    text = re.sub(r'[\\/:*?"<>|\x00-\x1f]', ' ', text or '').strip()
    text = re.sub(r'\s{2,}', ' ', text)
    return text[:limit].strip()


async def resolve_article(
    url: str,
    folder: Path,
    *,
    progress=None,
    cancel_event: Optional[asyncio.Event] = None,
):
    """Fetch readable article text; returns FetchResult(engine='paywall') with one .md file."""
    from .media import DownloadError, FetchResult

    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    ladder, fs = _ladder_base(), _flaresolverr_base()
    if not ladder and not fs:
        raise DownloadError('Тексты со статейных сайтов ещё не настроены на сервере.')

    t0 = time.monotonic()
    sources: list[tuple[str, object]] = []
    if ladder:
        sources.append(('ladder', _via_ladder))
    if fs:
        sources.append(('flaresolverr', _via_flaresolverr))
    sources.append(('freedium', _via_freedium))
    sources.append(('jina', _via_jina))

    async with aiohttp.ClientSession(auto_decompress=True) as session:
        page: Optional[str] = None
        source = ''
        extract_markdown = False
        for name, fn in sources:
            if cancel_event is not None and cancel_event.is_set():
                raise asyncio.CancelledError()
            if progress:
                await progress(f'Ищу текст статьи ({name})…')
            page = await fn(session, url)  # type: ignore[misc]
            source = name
            if name == 'jina':
                extract_markdown = True
            if page:
                break
            if cancel_event is not None and cancel_event.is_set():
                raise asyncio.CancelledError()

        if not page:
            raise DownloadError(
                'Сайт закрыт антиботом (не Cloudflare), и зеркала не ответили. '
                'Попробуйте ссылку на зеркало, например archive.ph/<ссылка>, позже.')

        if extract_markdown:
            title, paras = _markdown_from_jina(page)
        else:
            title, paras = extract_article(page)
        if not title:
            title = urlsplit(url).hostname or ''
        text = '\n\n'.join(paras)
        if len(text) < _MIN_TEXT:
            raise DownloadError('Страница открылась, но читаемого текста в ней нет — вероятно, антибот или пустая заглушка.')

        author = _meta(page, 'article:author', 'author', 'og:site_name') if not extract_markdown else ''
        date = _meta(page, 'article:published_time', 'og:published_time', 'datePublished') if not extract_markdown else ''
        desc = _meta(page, 'og:description', 'description') if not extract_markdown else ''

        extract_s = time.monotonic() - t0
        stem = _safe_name(title) or 'article'
        target = folder / (stem + '.md')
        target.write_text(f'# {title}\n\n' + text, encoding='utf-8')
        meta = {
            '_type': 'single',
            'id': urlsplit(url).path.strip('/').split('/')[-1][:80] or 'article',
            'title': title[:200],
            'uploader': author[:120],
            'uploader_url': url,
            'description': desc[:2000],
            'upload_date': (date[:10].replace('-', '') if re.match(r'\d{4}-\d\d-\d\d', date) else ''),
            'requested_downloads': [{'filepath': str(target)}],
            'paywall_source': source,
            'text_chars': len(text),
        }
        (folder / 'paywall.meta.json').write_text(json.dumps(meta, ensure_ascii=False), encoding='utf-8')
        return FetchResult(
            files=[target], engine='paywall', private=False, resolved_url=url,
            extract_s=extract_s, download_s=0.0,
        )
