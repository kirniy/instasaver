"""Paywall resolver tests: heuristics, extraction, chunking, mock ladder/FlareSolverr cascade."""
import asyncio
import json
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web

from instasaver import paywall
from instasaver.app import split_text
from instasaver.media import DownloadError, fetch_media_turbo
from instasaver.net import HttpPool
from instasaver.paywall import extract_article, looks_like_article, resolve_article

ARTICLE_HTML = """<html><head>
<meta property="og:title" content="Paid to walk: I tried the walkmaxxing side hustle">
<meta property="og:site_name" content="Slate">
<meta property="og:description" content="Walkmaxxing was supposed to be the latest Gen Z trend.">
<meta property="article:published_time" content="2026-12-11T09:00:00+03:00">
<title>Paid to walk | Slate</title></head><body>
<nav><a href="/">Sign in</a><a href="/sub">Subscribe to continue reading</a></nav>
<header><span>The Big Money Question</span></header>
<article>
<h1>Paid to walk: I tried the walkmaxxing side hustle</h1>
<p>Walkmaxxing was supposed to be the latest Gen Z trend. There is just one problem: nobody knows what it means, and an app wants to pay you for it.</p>
<p>I downloaded the app on a Tuesday morning, laced up my shoes, and stepped out into a grey December to find out whether walking could really become a gig economy side hustle.</p>
<p>The premise, as far as I could tell, was simple: walk, earn points, redeem points for money. The fine print, as usual, was doing a lot of heavy lifting somewhere else in the walkmaxxing terms of service.</p>
</article>
<footer>© Slate 2026 · Privacy · Terms · 300 subscription offers</footer>
</body></html>"""

BLOCKED_HTML = """<html><head><title>Just a moment...</title></head><body>
<div class="cf-chl-widget">Performing security verification</div></body></html>"""

FS_HTML = """<html><head><title>Paid to walk (via browser)</title></head><body>
<article><h1>Paid to walk: I tried the walkmaxxing side hustle</h1>
<p>FlareSolverr rendered this paragraph after solving the browser verification on the origin site
and returning the fully hydrated DOM to the caller for text extraction of the article body.</p>
<p>Second paragraph with enough length to be counted as readable article text by the extractor
heuristic that scores paragraph volume inside semantic containers on the resolved page.</p>
<p>A third paragraph exists because paywalled sites frequently hide the payoff behind several
screens of setup, and a two-paragraph extraction would look suspiciously like a teaser rather
than a full article delivered to the subscriber who clicked the link expecting the whole story.</p>
<p>The fourth paragraph is here for the same reason editors keep adding paragraphs: the reader
wants the ending, and a resolver that stops early leaves them exactly where the paywall started.</p>
</article></body></html>"""

JINA_MD = """Title: Paid to walk: I tried the walkmaxxing side hustle

URL Source: https://slate.com/life/2026/12/app-walk

Markdown Content:
![Image 1](https://slate.com/x.jpg)

Walkmaxxing was supposed to be the latest Gen Z trend. There is just one problem nobody can explain.

I downloaded the app on a Tuesday morning and stepped out into a grey December to test the whole scheme.

## More
Some short note

[Back to top](https://slate.com/)
"""


def make_server(state):
    async def ladder(request):
        target = request.query_string or request.path
        if state.get('ladder') == 'blocked':
            return web.Response(text=BLOCKED_HTML, content_type='text/html')
        if state.get('ladder') == 'fail':
            return web.Response(status=500, text='upstream error')
        return web.Response(text=ARTICLE_HTML, content_type='text/html')

    async def fs(request):
        if state.get('fs') == 'fail':
            return web.json_response({'status': 'error', 'message': 'timeout'}, status=500)
        return web.json_response({'status': 'ok', 'solution': {'status': 200, 'response': FS_HTML}})

    async def freedium(request):
        if state.get('freedium') == 'fail':
            return web.Response(status=403, text='nope')
        return web.Response(text='<html><title>freedium.cfd</title><body>dead</body></html>', content_type='text/html')

    async def jina(request):
        if state.get('jina') == 'fail':
            return web.Response(status=401, text='blocked')
        return web.Response(text=JINA_MD, content_type='text/markdown')

    app = web.Application()
    app.router.add_get('/ladder/{tail:.*}', ladder)
    app.router.add_post('/flaresolverr/v1', fs)
    app.router.add_get('/freedium/{tail:.*}', freedium)
    app.router.add_get('/jina/{tail:.*}', jina)
    return app


@pytest.fixture
async def pw_server():
    state = {}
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
def _mock_sources(pw_server, monkeypatch):
    state, port = pw_server
    monkeypatch.setenv('LADDER_URL', f'http://127.0.0.1:{port}/ladder')
    monkeypatch.setenv('FLARESOLVERR_URL', f'http://127.0.0.1:{port}/flaresolverr/v1')

    async def freedium_mock(session, url):
        if state.get('freedium') == 'fail':
            return None
        async with session.get(f'http://127.0.0.1:{port}/freedium/{url}', ssl=False,
                               timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                body = await r.text()
                if len(body) > 4000:
                    return body
        return None

    async def jina_mock(session, url):
        if state.get('jina') == 'fail':
            return None
        async with session.get(f'http://127.0.0.1:{port}/jina/{url}', ssl=False,
                               timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status == 200:
                return await r.text()
        return None

    monkeypatch.setattr(paywall, '_via_freedium', freedium_mock)
    monkeypatch.setattr(paywall, '_via_jina', jina_mock)


# ---------------------------------------------------------------------------
# heuristics + extraction
# ---------------------------------------------------------------------------

def test_looks_like_article():
    assert looks_like_article('https://slate.com/life/2026/12/app-walk-paid-walking.html')
    assert looks_like_article('https://www.economist.com/science-and-technology/2025-03-21/how-harmful')
    assert looks_like_article('https://medium.com/@x/some-long-article-slug-abcdef123456')
    assert not looks_like_article('https://www.youtube.com/watch?v=abc')
    assert not looks_like_article('https://instagram.com/p/abc123/')
    assert not looks_like_article('https://example.com/photo.jpg')
    assert not looks_like_article('https://music.yandex.ru/album/1/track/2')
    assert not looks_like_article('https://example.com/')


def test_extract_article_prefers_article_container():
    title, paras = extract_article(ARTICLE_HTML)
    assert title.startswith('Paid to walk')
    text = ' '.join(paras)
    assert 'walkmaxxing' in text and 'fine print' in text
    assert 'Subscribe to continue' not in text and 'Privacy · Terms' not in text


def test_markdown_from_jina_strips_boilerplate():
    title, paras = paywall._markdown_from_jina(JINA_MD)
    assert title.startswith('Paid to walk')
    joined = ' '.join(paras)
    assert 'Walkmaxxing was supposed' in joined and 'downloaded the app' in joined
    assert 'Image 1' not in joined and 'Back to top' not in joined


def test_blocked_and_dead_page_detection():
    assert paywall._looks_blocked(BLOCKED_HTML)
    assert not paywall._looks_blocked(ARTICLE_HTML)
    assert paywall._looks_dead('<html><head><title>404 Page Not Found</title></head></html>')


def test_split_text_chunks():
    paras = [f'Paragraph {i} ' + ('word ' * 120) for i in range(30)]
    chunks = split_text('\n\n'.join(paras), 1000)
    assert all(len(c) <= 1000 for c in chunks)
    assert sum(len(c) for c in chunks) > 20 * 700
    assert split_text('', 1000) == []
    long_line = 'x' * 5000
    chunks = split_text(long_line, 1000)
    assert all(len(c) <= 1000 for c in chunks)
    assert sum(len(c) for c in chunks) == 5000


# ---------------------------------------------------------------------------
# cascade against mock services
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_resolve_article_via_ladder(tmp_path, pw_server):
    state = pw_server[0]
    res = await resolve_article('https://slate.com/life/2026/12/app-walk-paid-walking.html', tmp_path)
    assert res.engine == 'paywall'
    md = res.files[0].read_text()
    assert md.startswith('# Paid to walk')
    assert 'fine print' in md and 'Subscribe to continue' not in md
    meta = json.loads((tmp_path / 'paywall.meta.json').read_text())
    assert meta['paywall_source'] == 'ladder'
    assert meta['upload_date'] == '20261211'
    assert meta['text_chars'] > 300


@pytest.mark.asyncio
async def test_resolve_article_falls_back_to_flaresolverr(tmp_path, pw_server):
    pw_server[0]['ladder'] = 'blocked'
    state = pw_server[0]
    res = await resolve_article('https://medium.com/@x/article-slug-abcdef', tmp_path)
    meta = json.loads((tmp_path / 'paywall.meta.json').read_text())
    assert meta['paywall_source'] == 'flaresolverr'
    assert 'FlareSolverr rendered' in res.files[0].read_text()


@pytest.mark.asyncio
async def test_resolve_article_all_sources_fail(tmp_path, pw_server):
    pw_server[0].update(ladder='fail', fs='fail', freedium='fail', jina='fail')
    with pytest.raises(DownloadError, match='антиботом'):
        await resolve_article('https://example.com/some/article-page', tmp_path)


@pytest.mark.asyncio
async def test_resolve_article_requires_services(tmp_path, pw_server, monkeypatch):
    monkeypatch.delenv('LADDER_URL', raising=False)
    monkeypatch.delenv('FLARESOLVERR_URL', raising=False)
    with pytest.raises(DownloadError, match='не настроены'):
        await resolve_article('https://example.com/some/article-page', tmp_path)


@pytest.mark.asyncio
async def test_resolve_article_thin_page_is_error(tmp_path, pw_server, monkeypatch):
    state = pw_server[0]
    monkeypatch.setattr(paywall, '_MIN_TEXT', 100000)
    with pytest.raises(DownloadError, match='читаемого текста'):
        await resolve_article('https://example.com/some/article-page', tmp_path)


class _LoopbackPool(HttpPool):
    """Test-only HttpPool allowing local aiohttp test server connections."""

    @property
    def aio(self) -> aiohttp.ClientSession:
        if self._aio is None or self._aio.closed:
            self._aio = aiohttp.ClientSession()
        return self._aio

    async def safe_get(self, url, *, headers=None, max_redirects: int = 8, timeout=None):
        return await self.aio.get(url, headers=headers, allow_redirects=True, timeout=timeout)


@pytest.mark.asyncio
async def test_fetch_media_turbo_paywall_fallback(tmp_path, pw_server):
    """Unplayable article URL -> media engines fail -> paywall resolver delivers text."""
    state = pw_server[0]
    pool = _LoopbackPool()
    try:
        res = await fetch_media_turbo(
            'https://fakepaywall.example/life/2026/12/app-walk-paid-walking.html', tmp_path,
            'http://127.0.0.1:18091', lambda s: asyncio.sleep(0), pool=pool, cookies=None)
        assert res.engine == 'paywall'
        assert res.files[0].suffix == '.md'
    finally:
        await pool.close()
