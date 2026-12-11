"""Tests for Instasaver admin /stats, /feed, /ad, user tracking, and GrowthFeed autoforwarding."""
from __future__ import annotations

import asyncio
import time
from unittest.mock import AsyncMock

import pytest

from instasaver import growth_feed
from instasaver.app import App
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


def test_store_users_stats_funnel_and_backfill(tmp_path):
    db_path = tmp_path / "state.sqlite3"
    s = Store(db_path)
    u1, created1 = s.ensure_user(1001, username="alice", name="Alice", lang="ru", source="vcru")
    assert created1 is True
    assert u1["source"] == "vcru"
    u1b, created1b = s.ensure_user(1001, username="alice_new", name="Alice K")
    assert created1b is False
    assert u1b["username"] == "alice_new"

    s.ensure_user(1002, username="bob", name="Bob", source="ref", referrer=1001)
    # Simulate completed jobs & download events
    s.execute(
        "INSERT INTO jobs(update_id,chat,user,message,url,mode,state,created) VALUES(?,?,?,?,?,?,?,?)",
        (1, 1001, 1001, 10, "https://www.instagram.com/reel/abc/", "video", "done", time.time()),
    )
    s.execute(
        "INSERT INTO jobs(update_id,chat,user,message,url,mode,state,created) VALUES(?,?,?,?,?,?,?,?)",
        (2, 1001, 1001, 11, "https://youtu.be/xyz", "audio", "done", time.time()),
    )
    s.touch_download(1001, site="instagram.com", mode="video", cached=False, took=3.2)
    s.touch_download(1001, site="youtube.com", mode="audio", cached=True, took=0.4)

    st = s.stats()
    assert st["users"] == 2
    assert st["activated"] == 1
    assert st["downloads"] == 2
    assert st["referred"] == 1
    assert dict(st["sites"])["instagram.com"] == 1
    assert dict(st["sites"])["youtube.com"] == 1

    f7 = s.funnel(7)
    assert f7["started"] == 2
    assert f7["first"] == 1
    assert f7["second"] == 1
    assert f7["referred"] == 1

    # Timings excludes cached deliveries
    assert s.timings(24) == [3.2]

    # Source counts
    srcs = dict((k, (n, a)) for k, n, a in s.source_counts(30))
    assert srcs["vcru"] == (1, 1)
    assert srcs["ref"] == (1, 0)


@pytest.mark.asyncio
async def test_admin_commands_and_non_admin_blocked(tmp_path, monkeypatch):
    app = _make_app(tmp_path, monkeypatch, owner=433491)

    # Non-admin calling /stats gets ignored (no sendMessage)
    await app.handle({
        "update_id": 1,
        "message": {
            "message_id": 10,
            "chat": {"id": 999, "type": "private"},
            "from": {"id": 999, "is_bot": False, "first_name": "Guest", "username": "guest"},
            "text": "/stats",
        },
    })
    assert app.tg.call.await_count == 0

    # Admin calling /stats gets full dashboard
    await app.handle({
        "update_id": 2,
        "message": {
            "message_id": 11,
            "chat": {"id": 433491, "type": "private"},
            "from": {"id": 433491, "is_bot": False, "first_name": "Kirill", "username": "kirniy"},
            "text": "/stats",
        },
    })
    assert app.tg.call.await_count == 1
    call_kwargs = app.tg.call.await_args.kwargs
    assert "Instasaver" in call_kwargs["text"]
    assert "Воронка 7д" in call_kwargs["text"]

    # Admin /feed media off toggles mirror
    app.tg.call.reset_mock()
    await app.handle({
        "update_id": 3,
        "message": {
            "message_id": 12,
            "chat": {"id": 433491, "type": "private"},
            "from": {"id": 433491, "is_bot": False, "first_name": "Kirill"},
            "text": "/feed media off",
        },
    })
    assert app.feed._media is False
    assert "выкл" in app.tg.call.await_args.kwargs["text"]

    # Admin /ad sets and displays campaign cost
    app.tg.call.reset_mock()
    await app.handle({
        "update_id": 4,
        "message": {
            "message_id": 13,
            "chat": {"id": 433491, "type": "private"},
            "from": {"id": 433491, "is_bot": False, "first_name": "Kirill"},
            "text": "/ad vcru 5000",
        },
    })
    assert app.feed.costs()["vcru"] == 5000.0
    assert "vcru" in app.tg.call.await_args.kwargs["text"]


@pytest.mark.asyncio
async def test_growth_feed_new_user_flush_and_media_mirror(tmp_path, monkeypatch):
    app = _make_app(tmp_path, monkeypatch, owner=433491)

    # New user arrives via deeplink /start src_vcru
    await app.handle({
        "update_id": 10,
        "message": {
            "message_id": 20,
            "chat": {"id": 5555, "type": "private"},
            "from": {"id": 5555, "is_bot": False, "first_name": "Alex", "username": "alex_test", "language_code": "ru"},
            "text": "/start src_vcru",
        },
    })
    assert len(app.feed._buf) == 1
    await app.feed.flush()
    assert app.tg.call.await_count == 1
    sent_text = app.tg.call.await_args.kwargs["text"]
    assert "alex_test" in sent_text
    assert "vcru" in sent_text

    # Mirror in + out forwards message and copies delivered media to admin
    app.tg.call.reset_mock()
    await app.feed._mirror_one(("in", 5555, 21, 5555, "alex_test", "Alex", None, "tg"))
    methods = [c.args[0] for c in app.tg.call.await_args_list]
    assert methods == ["sendMessage", "forwardMessage"]

    app.tg.call.reset_mock()
    await app.feed._mirror_one((
        "out", 5555, [301], 5555, (5555, 21),
        {"uid": 5555, "username": "alex_test", "name": "Alex", "total": 1, "took": 2.4, "site": "instagram.com", "mode": "Видео"},
    ))
    methods = [c.args[0] for c in app.tg.call.await_args_list]
    assert methods == ["copyMessage", "sendMessage"]
    assert "скачивание №1 (первое!)" in app.tg.call.await_args_list[-1].kwargs["text"]
