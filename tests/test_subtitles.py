"""Tests for Instasaver dynamic Russian subtitles (pipeline, ASS styles, store, bot UX)."""
from __future__ import annotations

import re
import time
from unittest.mock import AsyncMock

import pytest

from instasaver import subtitles
from instasaver.app import App, card_buttons, subs_menu_markup, url_key
from instasaver.cleanup import cleanup_jobs
from instasaver.store import Store


def _make_app(tmp_path, monkeypatch, owner=433491):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("OWNER_ID", str(owner))
    monkeypatch.setenv("BOT_TOKEN", "123:test")
    monkeypatch.delenv("ALLOWED_USER_IDS", raising=False)
    monkeypatch.delenv("BOTSTAT_API_KEY", raising=False)
    app = App()
    app.tg.call = AsyncMock(return_value={"message_id": 777})
    app.tg.message = AsyncMock(return_value={"message_id": 778})
    app.tg.quiet = AsyncMock(return_value=None)
    return app


def test_group_words_dangling_preposition_and_smoothing():
    words = [
        subtitles.WordTiming("Это", 0.0, 0.3),
        subtitles.WordTiming("видео", 0.3, 0.6),
        subtitles.WordTiming("про", 0.6, 0.75),
        subtitles.WordTiming("космос", 0.85, 1.3),
        subtitles.WordTiming("и", 1.35, 1.45),
        subtitles.WordTiming("звёзды.", 1.5, 2.0),
    ]
    phrases = subtitles.group_words(words, vertical=True)
    # "про" should not dangle at the end of the 3-word chunk ["Это", "видео", "про"]
    assert phrases[0].text == "Это видео"
    assert phrases[1].text.startswith("про космос")
    # Small 0.10s gap between phrase 0 and 1 should be smoothed seamlessly
    assert phrases[0].end == pytest.approx(phrases[1].start)


def test_distribute_word_timings_proportional():
    ws = subtitles.distribute_word_timings("Привет, огромный мир!", 1.0, 4.0)
    assert [w.text for w in ws] == ["Привет,", "огромный", "мир!"]
    assert ws[0].start == pytest.approx(1.0)
    assert ws[-1].end == pytest.approx(4.0)
    # Every word strictly advances in time
    for a, b in zip(ws, ws[1:]):
        assert a.end == pytest.approx(b.start)
        assert a.end > a.start


def test_looks_russian_heuristic():
    ru = [subtitles.WordTiming(w, i * 0.3, (i + 1) * 0.3) for i, w in enumerate(["Привет", "как", "дела", "сегодня"])]
    en = [subtitles.WordTiming(w, i * 0.3, (i + 1) * 0.3) for i, w in enumerate(["Hello", "how", "are", "you"])]
    uk = [subtitles.WordTiming(w, i * 0.3, (i + 1) * 0.3) for i, w in enumerate(["Привіт", "як", "справи", "сьогодні"])]
    assert subtitles._looks_russian(ru) is True
    assert subtitles._looks_russian(en) is False
    assert subtitles._looks_russian(uk) is False


@pytest.mark.parametrize("style", ["dynamic", "pill", "cinema"])
def test_build_ass_all_styles_valid_and_straight(style):
    words = [
        subtitles.WordTiming("Красивые", 0.0, 0.4),
        subtitles.WordTiming("русские", 0.4, 0.8),
        subtitles.WordTiming("субтитры", 0.8, 1.3),
    ]
    phrases = subtitles.group_words(words, vertical=True)
    ass = subtitles.build_ass(phrases, width=1080, height=1920, style=style)

    assert "PlayResX: 1080" in ass
    assert "PlayResY: 1920" in ass
    # Straight 0 degrees: no ASS rotation tags anywhere
    assert r"\frz" not in ass
    assert "—" not in ass
    dialogues = [ln for ln in ass.splitlines() if ln.startswith("Dialogue:")]
    assert len(dialogues) == 3  # one active-word slice per spoken word
    if style == "dynamic":
        assert "КРАСИВЫЕ" in dialogues[0]
        assert r"\c&H0047FFE8&" in dialogues[0]
        assert r"\N" in dialogues[0]  # long 3-word vertical phrase wraps cleanly
        assert "Style: Main,Montserrat," in ass
    elif style == "pill":
        assert "Style: Main,Montserrat," in ass
        assert r"\c&H00FFF042&" in dialogues[0]
    else:
        assert "Style: Main,Montserrat SemiBold," in ass
        assert r"\fad(90,0)" in dialogues[0]


@pytest.mark.asyncio
async def test_translate_phrases_to_ru_strips_emdash_and_falls_back(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "test-oa")
    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEY", "test-gm")
    monkeypatch.setattr(subtitles, "_translate_openai", AsyncMock(return_value=None))
    monkeypatch.setattr(
        subtitles,
        "_translate_gemini",
        AsyncMock(return_value=["Это реально — очень круто!"]),
    )
    src = [subtitles.Phrase([subtitles.WordTiming("This", 0.0, 0.5), subtitles.WordTiming("rocks", 0.5, 1.2)])]
    out = await subtitles.translate_phrases_to_ru(src, vertical=True)
    joined = " ".join(p.text for p in out)
    assert "—" not in joined
    assert "круто!" in joined
    assert out[0].start == pytest.approx(0.0)
    assert out[-1].end == pytest.approx(1.2)


def test_store_subs_defaults_and_updates(tmp_path):
    s = Store(tmp_path / "state.sqlite3")
    assert s.subs_config(101) == (False, "dynamic")
    s.set_subs_enabled(101, True)
    assert s.subs_config(101) == (True, "dynamic")
    s.set_subs_style(101, "pill")
    assert s.subs_config(101) == (True, "pill")
    s.set_subs_enabled(101, False)
    assert s.subs_config(101) == (False, "pill")


def test_url_key_preserves_case_for_tgfile():
    raw = "tgfile://BAACAgIAAxkBA_MixedCase-123"
    assert url_key(raw) == raw


def test_card_buttons_and_subs_menu_markup_no_bullets():
    kb = card_buttons({"id": 42, "url": "https://instagram.com/reel/abc/", "mode": "video"}, {})
    flat = [btn["callback_data"] for row in kb["inline_keyboard"] for btn in row if "callback_data" in btn]
    assert "audio:42" in flat
    assert "subs:42" in flat

    kb_subs = card_buttons({"id": 43, "url": "https://instagram.com/reel/abc/", "mode": "subs:dynamic"}, {})
    flat_subs = [btn["callback_data"] for row in kb_subs["inline_keyboard"] for btn in row if "callback_data" in btn]
    assert "subs:43" not in flat_subs

    kb_article = card_buttons({"id": 44, "url": "https://habr.com/ru/p/1/", "mode": "video"}, {}, show_audio=False)
    flat_art = [btn.get("callback_data") for row in kb_article["inline_keyboard"] for btn in row]
    assert "subs:44" not in flat_art

    menu = subs_menu_markup(False, "dynamic")
    texts = [btn["text"] for row in menu["inline_keyboard"] for btn in row]
    assert all("•" not in t and "·" not in t for t in texts)
    assert any(t.startswith("✓ ") for t in texts)


@pytest.mark.asyncio
async def test_app_subs_commands_callbacks_and_direct_video(tmp_path, monkeypatch):
    app = _make_app(tmp_path, monkeypatch)
    uid = 2002
    chat = {"id": uid, "type": "private"}

    # 1. Default OFF: sending a direct video parks pending_subs + sends 1-tap button
    await app.handle({
        "update_id": 10,
        "message": {
            "message_id": 100,
            "chat": chat,
            "from": {"id": uid, "first_name": "Alex"},
            "video": {"file_id": "BAACAg_Direct_1", "file_size": 1_500_000, "file_name": "clip.mp4"},
        },
    })
    job = app.store.db.execute("SELECT * FROM jobs WHERE user=?", (uid,)).fetchone()
    assert job is not None
    assert job["state"] == "pending_subs"
    assert job["url"] == "tgfile://BAACAg_Direct_1"
    # Verify 1-tap prompt button sent
    send_calls = [c for c in app.tg.call.call_args_list if c.args and c.args[0] == "sendMessage"]
    assert send_calls
    kb = send_calls[-1].kwargs["reply_markup"]["inline_keyboard"]
    assert kb[0][0]["callback_data"] == f"tgsubs:{job['id']}"

    # 2. Tapping tgsubs:<id> promotes pending_subs -> queued; second tap is a no-op!
    app.tg.message.reset_mock()
    await app.handle({
        "update_id": 11,
        "callback_query": {
            "id": "cb1",
            "from": {"id": uid},
            "data": f"tgsubs:{job['id']}",
            "message": {"chat": chat, "message_id": 101},
        },
    })
    job_after = app.store.db.execute("SELECT * FROM jobs WHERE id=?", (job["id"],)).fetchone()
    assert job_after["state"] == "queued"
    assert job_after["status_message"] == 778
    assert app.tg.message.await_count == 1

    # Duplicate tap must NOT create a second status message
    await app.handle({
        "update_id": 12,
        "callback_query": {
            "id": "cb2",
            "from": {"id": uid},
            "data": f"tgsubs:{job['id']}",
            "message": {"chat": chat, "message_id": 101},
        },
    })
    assert app.tg.message.await_count == 1

    # 3. /subs on + /subs pill updates config; next link auto-queues subs:pill
    await app.handle({
        "update_id": 13,
        "message": {"message_id": 102, "chat": chat, "from": {"id": uid}, "text": "/subs on"},
    })
    await app.handle({
        "update_id": 14,
        "message": {"message_id": 103, "chat": chat, "from": {"id": uid}, "text": "/subs pill"},
    })
    assert app.store.subs_config(uid) == (True, "pill")

    # Callback toggle & style switch
    await app.handle({
        "update_id": 141,
        "callback_query": {
            "id": "cb_style",
            "from": {"id": uid},
            "data": "subs:style:cinema",
            "message": {"chat": chat, "message_id": 103},
        },
    })
    assert app.store.subs_config(uid) == (True, "cinema")

    # Send a link with /subs ON -> queued with mode='subs:cinema'
    await app.handle({
        "update_id": 15,
        "message": {
            "message_id": 104,
            "chat": chat,
            "from": {"id": uid},
            "text": "https://www.instagram.com/reel/Cxyz12345/",
        },
    })
    link_job = app.store.db.execute(
        "SELECT * FROM jobs WHERE user=? AND url LIKE '%instagram.com%'", (uid,)
    ).fetchone()
    assert link_job["mode"] == "subs:cinema"

    # Send a direct video with /subs ON -> immediately queued (NOT pending_subs)
    await app.handle({
        "update_id": 16,
        "message": {
            "message_id": 105,
            "chat": chat,
            "from": {"id": uid},
            "video": {"file_id": "BAACAg_Direct_2", "file_size": 900_000},
        },
    })
    auto_job = app.store.db.execute(
        "SELECT * FROM jobs WHERE user=? AND url='tgfile://BAACAg_Direct_2'", (uid,)
    ).fetchone()
    assert auto_job["state"] == "queued"
    assert auto_job["mode"] == "subs:cinema"

    # Yandex Music link stays audio even when /subs is ON
    await app.handle({
        "update_id": 17,
        "message": {
            "message_id": 106,
            "chat": chat,
            "from": {"id": uid},
            "text": "https://music.yandex.ru/album/12345/track/67890",
        },
    })
    ym_job = app.store.db.execute(
        "SELECT * FROM jobs WHERE user=? AND url LIKE '%music.yandex.ru%'", (uid,)
    ).fetchone()
    assert ym_job["mode"] == "audio"

    # Card button subs:<id> on Instagram video creates a subs job; on Yandex Music rejects cleanly
    await app.handle({
        "update_id": 18,
        "callback_query": {
            "id": "cb_subs_ig",
            "from": {"id": uid},
            "data": f"subs:{link_job['id']}",
            "message": {"chat": chat, "message_id": 107},
        },
    })
    subs_from_card = app.store.db.execute(
        "SELECT * FROM jobs WHERE update_id=18 AND user=?", (uid,)
    ).fetchone()
    assert subs_from_card is not None
    assert subs_from_card["mode"] == "subs:cinema"

    await app.handle({
        "update_id": 19,
        "callback_query": {
            "id": "cb_subs_ym",
            "from": {"id": uid},
            "data": f"subs:{ym_job['id']}",
            "message": {"chat": chat, "message_id": 108},
        },
    })
    assert app.store.db.execute("SELECT * FROM jobs WHERE update_id=19").fetchone() is None


def test_cleanup_purges_stale_pending_subs(tmp_path):
    store = Store(tmp_path / "state.sqlite3")
    old_ts = time.time() - 90000
    store.execute(
        "INSERT INTO jobs(update_id,chat,user,message,url,mode,state,created) VALUES(?,?,?,?,?,?,?,?)",
        (1, 1, 1, 1, "tgfile://stale", "subs:dynamic", "pending_subs", old_ts),
    )
    store.execute(
        "INSERT INTO jobs(update_id,chat,user,message,url,mode,state,created) VALUES(?,?,?,?,?,?,?,?)",
        (2, 1, 1, 2, "tgfile://fresh", "subs:dynamic", "pending_subs", time.time()),
    )
    cleanup_jobs(store, tmp_path)
    urls = [r[0] for r in store.db.execute("SELECT url FROM jobs").fetchall()]
    assert urls == ["tgfile://fresh"]


def test_target_dimensions_even_and_4k_cap():
    assert subtitles._target_dimensions(721, 1281) == (720, 1280)
    assert subtitles._target_dimensions(3840, 2160) == (1920, 1080)
    assert subtitles._target_dimensions(2160, 3840) == (1080, 1920)


def test_parse_gemini_interaction_words_and_punctuation():
    payload = {
        "steps": [{
            "content": [{
                "text": "Hello, world!",
                "language_code": "en-US",
                "annotations": [
                    {"type": "word_info", "text": "Hello", "start_offset": "0.100s", "end_offset": "0.450s"},
                    {"type": "word_info", "text": ",", "start_offset": "0.450s", "end_offset": "0.460s"},
                    {"type": "word_info", "text": "world", "start_offset": "0.500s", "end_offset": "0.950s"},
                    {"type": "word_info", "text": "!", "start_offset": "0.950s", "end_offset": "0.970s"},
                ],
            }]
        }]
    }
    words, lang = subtitles._parse_gemini_interaction(payload)
    assert lang == "en"
    assert [(w.text, round(w.start, 2), round(w.end, 2)) for w in words] == [
        ("Hello,", 0.10, 0.46),
        ("world!", 0.50, 0.97),
    ]


@pytest.mark.asyncio
async def test_translate_phrases_raises_when_all_providers_fail(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "test-oa")
    monkeypatch.setenv("GEMINI_TRANSCRIBE_API_KEY", "test-gm")
    monkeypatch.setattr(subtitles, "_translate_openai", AsyncMock(return_value=None))
    monkeypatch.setattr(subtitles, "_translate_gemini", AsyncMock(return_value=None))
    src = [subtitles.Phrase([subtitles.WordTiming("Hello", 0.0, 0.5)])]
    with pytest.raises(subtitles.DownloadError):
        await subtitles.translate_phrases_to_ru(src, vertical=True)


@pytest.mark.asyncio
async def test_local_bot_api_path_remapping_duration_quota_and_expired_button(tmp_path, monkeypatch):
    app = _make_app(tmp_path, monkeypatch, owner=433491)
    # 1. Local Bot API container /api/... path remapping to host BOT_API_DATA_DIR
    api_dir = tmp_path / "api"
    fake_src = api_dir / "123:test" / "videos" / "clip.mp4"
    fake_src.parent.mkdir(parents=True)
    fake_src.write_bytes(b"fake-mp4-payload")
    monkeypatch.setenv("BOT_API_DATA_DIR", str(api_dir))
    app.tg.call = AsyncMock(return_value={"file_path": "/api/123:test/videos/clip.mp4"})
    dest_folder = tmp_path / "dl"
    dest_folder.mkdir()
    copied = await app._download_tg_file("file_123", dest_folder)
    assert copied.read_bytes() == b"fake-mp4-payload"

    # 2. Early duration rejection on direct video (> MAX_SUB_DURATION_S)
    app.tg.message.reset_mock()
    uid = 3003
    chat = {"id": uid, "type": "private"}
    await app.handle({
        "update_id": 50,
        "message": {
            "message_id": 200,
            "chat": chat,
            "from": {"id": uid},
            "video": {"file_id": "too_long", "file_size": 5_000_000, "duration": 999},
        },
    })
    assert app.store.db.execute("SELECT count(*) FROM jobs WHERE user=?", (uid,)).fetchone()[0] == 0
    assert app.tg.message.await_count == 1

    # 3. Expired tgsubs button sends clean notice
    app.tg.message.reset_mock()
    await app.handle({
        "update_id": 51,
        "callback_query": {
            "id": "cb_exp",
            "from": {"id": uid},
            "data": "tgsubs:999999",
            "message": {"chat": chat, "message_id": 201},
        },
    })
    assert app.tg.message.await_count == 1
    assert "устарело" in app.tg.message.call_args.args[1]

    # 4. Daily subtitle quota blocks regular user, allows owner
    monkeypatch.setenv("SUBS_DAILY_LIMIT", "1")
    app.store.execute(
        "INSERT INTO jobs(update_id,chat,user,message,url,mode,state,created) VALUES(?,?,?,?,?,?,?,?)",
        (52, uid, uid, 202, "tgfile://used", "subs:dynamic", "done", time.time()),
    )
    assert app._subs_quota_exceeded(uid) is True
    assert app._subs_quota_exceeded(433491) is False
