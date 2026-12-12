"""Unit tests for Instasaver All-in-One flagship video delivery & caching on /start and /help."""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from instasaver.app import WELCOME, App
from instasaver.store import Store
from instasaver.telegram import TelegramError


def _make_app(tmp_path: Path, video_path: Path, *, api_url: str = 'http://127.0.0.1:8091/botTOKEN/'):
    app = App.__new__(App)
    app.root = tmp_path / 'data'
    app.root.mkdir(parents=True, exist_ok=True)
    app.store = Store(app.root / 'state.sqlite3')
    app.allowed = set()
    app.feed = SimpleNamespace(new_user=lambda *a, **k: None, returned=lambda *a, **k: None)
    app.tg = SimpleNamespace(
        url=api_url,
        call=AsyncMock(return_value={'message_id': 1, 'video': {'file_id': 'fid_v1'}}),
        message=AsyncMock(return_value={'message_id': 2}),
        send_video_multipart=AsyncMock(return_value={'message_id': 3, 'video': {'file_id': 'fid_cloud'}}),
    )
    app._welcome_video_path = lambda: video_path
    return app


def _msg_update(text: str, uid: int = 42, chat: int = 100) -> dict:
    return {
        'update_id': 1,
        'message': {
            'message_id': 10,
            'chat': {'id': chat, 'type': 'private'},
            'from': {'id': uid, 'is_bot': False, 'username': 'tester', 'first_name': 'Test', 'language_code': 'ru'},
            'text': text,
        },
    }


def test_start_and_help_stage_upload_cache_and_invalidate(tmp_path):
    mp4 = tmp_path / 'promo_instasaver_flagship_916.mp4'
    mp4.write_bytes(b'instasaver-flagship-v1')
    app = _make_app(tmp_path, mp4)

    async def run():
        # 1) First /start stages inside DATA_DIR (mounted in instasaver-api) and caches file_id
        await app.handle(_msg_update('/start'))
        assert app.tg.call.await_count == 1
        assert app.tg.message.await_count == 0
        args1, kw1 = app.tg.call.call_args
        assert args1[0] == 'sendVideo'
        assert kw1['chat_id'] == 100
        assert kw1['video'].startswith('file://')
        assert str(app.root / 'welcome_video') in kw1['video']
        assert kw1['caption'] == WELCOME
        assert kw1['width'] == 1080
        assert kw1['height'] == 1920
        assert kw1['supports_streaming'] is True

        # 2) /help immediately reuses cached Telegram file_id
        await app.handle(_msg_update('/help'))
        assert app.tg.call.await_count == 2
        assert app.tg.call.call_args[1]['video'] == 'fid_v1'

        # 3) Updating the MP4 file invalidates cache key, re-stages and re-uploads
        mp4.write_bytes(b'instasaver-flagship-v2-updated')
        app.tg.call.return_value = {'message_id': 4, 'video': {'file_id': 'fid_v2'}}
        await app.handle(_msg_update('/start'))
        assert app.tg.call.await_count == 3
        assert app.tg.call.call_args[1]['video'].startswith('file://')
        staged_files = list((app.root / 'welcome_video').glob('instasaver_all_in_one_*.mp4'))
        assert len(staged_files) == 1

    asyncio.run(run())


def test_stale_file_id_reuploads_and_missing_file_falls_back_to_text(tmp_path):
    mp4 = tmp_path / 'promo_instasaver_flagship_916.mp4'
    mp4.write_bytes(b'flagship-bytes')
    app = _make_app(tmp_path, mp4)
    key, _ = app._welcome_video_cache_key(mp4)
    app.store.kv_set(key, 'stale_fid')
    app.tg.call.side_effect = [
        TelegramError(400, 'Bad Request: wrong file identifier'),
        {'message_id': 9, 'video': {'file_id': 'fresh_fid'}},
    ]

    async def run():
        await app.handle(_msg_update('/start'))
        assert app.tg.call.await_count == 2
        assert app.tg.call.call_args_list[0][1]['video'] == 'stale_fid'
        assert app.tg.call.call_args_list[1][1]['video'].startswith('file://')
        assert app.store.kv_get(key) == 'fresh_fid'

        # Remove file -> graceful fallback to text WELCOME on both /start and /help
        mp4.unlink()
        await app.handle(_msg_update('/start'))
        await app.handle(_msg_update('/help'))
        assert app.tg.message.await_count == 2
        assert app.tg.message.call_args[0][1] == WELCOME

    asyncio.run(run())


def test_default_welcome_video_path_exists():
    app = App.__new__(App)
    p = app._welcome_video_path()
    assert p.name == 'promo_instasaver_flagship_916.mp4'
    assert p.is_file()
    # Telegram HTML parse_mode rejects unknown <tags> like <запрос>
    import re
    tags = re.findall(r'</?([a-zA-Zа-яА-ЯёЁ0-9_-]+)[^>]*>', WELCOME)
    assert set(tags) <= {'b', 'i', 'u', 's', 'code', 'pre', 'a', 'tg-spoiler', 'blockquote'}
