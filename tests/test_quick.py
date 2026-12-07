import asyncio
import json
import sys
from pathlib import Path

import aiohttp
import pytest

from instasaver.app import App, url_key
from instasaver.quick import QuickServer


@pytest.mark.asyncio
async def test_quick_share_end_to_end(tmp_path, monkeypatch):
    monkeypatch.setenv('DATA_DIR', str(tmp_path))
    monkeypatch.setenv('OWNER_ID', '1')
    monkeypatch.setenv('BOT_TOKEN', 'test')
    monkeypatch.setenv('QUICK_BASE_URL', 'https://instasaver.example')

    app = App()
    tg_calls = []

    async def fake_call(method, **params):
        tg_calls.append((method, params))
        return {'message_id': len(tg_calls)}

    app.tg.call = fake_call
    app.tg.quiet = fake_call

    # 1. /quick command creates personal token and sends 1-click setup button
    await app.handle({
        'update_id': 1,
        'message': {
            'chat': {'id': 1, 'type': 'private'},
            'from': {'id': 1},
            'message_id': 10,
            'text': '/quick',
        },
    })
    tok = app.store.get_or_create_token(1, 1)
    assert len(tok) >= 24
    assert any(
        m in ('sendRichMessage', 'sendMessage')
        and f'https://instasaver.example/s/{tok}' in json.dumps(p, ensure_ascii=False)
        for m, p in tg_calls
    )

    # 2. Spin up embedded QuickServer on ephemeral localhost port
    srv = QuickServer(app, host='127.0.0.1', port=0, base_url='https://instasaver.example', bot_username='instasaver_kirniy_bot')
    await srv.start()
    port = srv._site._server.sockets[0].getsockname()[1]
    base = f'http://127.0.0.1:{port}'

    async with aiohttp.ClientSession() as cli:
        try:
            # Health + SW + Emblem Icons + Signed Shortcut
            async with cli.get(f'{base}/health') as r:
                assert r.status == 200 and (await r.json())['ok'] is True

            async with cli.get(f'{base}/sw.js') as r:
                assert r.status == 200 and r.headers.get('Service-Worker-Allowed') == '/'

            async with cli.get(f'{base}/assets/icon-192.png') as r:
                assert r.status == 200 and (await r.read()).startswith(b'\x89PNG')

            async with cli.get(f'{base}/assets/icon-maskable-512.png') as r:
                assert r.status == 200 and (await r.read()).startswith(b'\x89PNG')

            # Disallowed asset / path traversal must 404
            async with cli.get(f'{base}/assets/avatar-prompt.txt') as r:
                assert r.status == 404

            async with cli.get(f'{base}/download/Instasaver.shortcut') as r:
                assert r.status == 200
                assert r.headers.get('Content-Type', '').startswith('application/x-apple-shortcut')
                assert len(await r.read()) > 1000

            # Personal setup page security headers & content
            async with cli.get(f'{base}/s/{tok}') as r:
                assert r.status == 200
                assert r.headers.get('Referrer-Policy') == 'no-referrer'
                assert r.headers.get('Cache-Control') == 'no-store'
                assert r.headers.get('X-Frame-Options') == 'DENY'
                html_text = await r.text()
                assert 'shortcuts://run-shortcut?name=Instasaver' in html_text
                assert 'https://www.icloud.com/shortcuts/' in html_text
                assert f'/manifest/{tok}.webmanifest' in html_text
                assert '—' not in html_text  # zero em-dashes

            async with cli.get(f'{base}/s/invalid-token') as r:
                assert r.status == 404

            # Android PWA manifest with Share Target + maskable emblem
            async with cli.get(f'{base}/manifest/{tok}.webmanifest') as r:
                assert r.status == 200
                mf = await r.json(content_type=None)
                assert mf['share_target']['action'] == f'/share/{tok}'
                assert any(ic.get('purpose') == 'maskable' for ic in mf['icons'])

            # Share target landing page + XSS </script> breakout defense
            async with cli.get(f'{base}/share/{tok}?url=https://www.instagram.com/reel/DgbJ9v7ocVO/') as r:
                assert r.status == 200
                assert 'DgbJ9v7ocVO' in await r.text()

            async with cli.get(f'{base}/share/{tok}', params={'url': 'https://x.com/</script><script>alert(1)</script>'}) as r:
                assert r.status == 200
                body_xss = await r.text()
                assert '</script><script>alert(1)</script>' not in body_xss
                assert '\\u003c/script\\u003e' in body_xss

            # Ping auth
            async with cli.get(f'{base}/api/ping', headers={'Authorization': f'Bearer {tok}'}) as r:
                assert r.status == 200 and (await r.json())['ok'] is True

            async with cli.get(f'{base}/api/ping', headers={'Authorization': 'Bearer nope'}) as r:
                assert r.status == 401

            # Ingest: reject SSRF, reject missing URL, accept wrapped share text!
            async with cli.post(
                f'{base}/api/ingest',
                headers={'Authorization': f'Bearer {tok}'},
                json={'url': 'http://127.0.0.1/secret'},
            ) as r:
                assert r.status == 400 and (await r.json())['ok'] is False

            async with cli.post(
                f'{base}/api/ingest',
                headers={'Authorization': f'Bearer {tok}'},
                json={'text': 'no link here at all'},
            ) as r:
                assert r.status == 400

            async with cli.post(
                f'{base}/api/ingest',
                headers={'Authorization': f'Bearer {tok}'},
                json={'text': 'Смотри какой рилс! https://www.instagram.com/reel/DgbJ9v7ocVO/?igsh=abc', 'source': 'apple_shortcut'},
            ) as r:
                assert r.status == 202
                data = await r.json()
                assert data['ok'] is True and data['cached'] is False
                row = app.store.db.execute('SELECT * FROM jobs WHERE id=?', (data['job_id'],)).fetchone()
                assert row['state'] == 'queued'
                assert row['url'] == 'https://www.instagram.com/reel/DgbJ9v7ocVO/?igsh=abc'

            # Cache fast-lane via /api/ingest
            cached_url = 'https://www.instagram.com/p/CACHED12345/'
            app.store.remember(
                url_key(cached_url), 'video', 1, False,
                {'items': [['photo', 'fid_ok', {}]], 'card': ['<b>@ok</b>'], 'info': {'creator': '@ok', 'site': 'instagram'}},
            )
            async with cli.post(
                f'{base}/api/ingest',
                headers={'Authorization': f'Bearer {tok}'},
                json={'url': cached_url},
            ) as r:
                assert r.status == 202
                data2 = await r.json()
                assert data2['ok'] is True and data2['cached'] is True
            await asyncio.sleep(0.05)
            assert any(m == 'sendPhoto' and p.get('photo') == 'fid_ok' for m, p in tg_calls)

            # Token reset callback revokes old token immediately!
            await app.handle({
                'update_id': 2,
                'callback_query': {'id': 'cb1', 'from': {'id': 1}, 'data': 'quick:reset'},
            })
            new_tok = app.store.get_or_create_token(1, 1)
            assert new_tok != tok
            async with cli.post(
                f'{base}/api/ingest',
                headers={'Authorization': f'Bearer {tok}'},
                json={'url': 'https://www.instagram.com/reel/DgbJ9v7ocVO/'},
            ) as r:
                assert r.status == 401
        finally:
            await srv.close()
            await app.tg.close()


def test_build_shortcut_structure():
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'scripts'))
    from build_shortcut import build_shortcut_dict

    wf = build_shortcut_dict('https://instasaver.example')
    assert 'ActionExtension' in wf['WFWorkflowTypes']
    actions = wf['WFWorkflowActions']
    ids = [a['WFWorkflowActionIdentifier'] for a in actions]
    assert 'is.workflow.actions.documentpicker.save' in ids
    assert 'is.workflow.actions.documentpicker.open' in ids
    assert 'is.workflow.actions.downloadurl' in ids
    dl_action = next(a for a in actions if a['WFWorkflowActionIdentifier'] == 'is.workflow.actions.downloadurl')
    assert dl_action['WFWorkflowActionParameters']['WFURL'] == 'https://instasaver.example/api/ingest'
    assert dl_action['WFWorkflowActionParameters']['WFHTTPMethod'] == 'POST'
