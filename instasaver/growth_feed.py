"""Growth feed & live usage mirror for Instasaver admins.

Mirrors the circlebot-relaunch GrowthFeed architecture:
- New users & deeplink /start returns buffered and flushed once per minute to ADMIN_IDS.
- Daily morning digest (10:00 MSK) by acquisition source + optional /ad spend ROI.
- Live media mirror (`/feed media on|off`, ON by default): forwards every user link/message
  to admins, copies the delivered media as a reply with compact stats, and posts failures.
- Runtime settings persist in `meta` table (no redeploy): `feed` and `ad_costs`.
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import time
from collections import OrderedDict
from typing import Any, Iterable, Optional

log = logging.getLogger(__name__)

MSK = 3 * 3600
DIGEST_HOUR = 10
FLUSH_SECONDS = 60
MAX_LINES = 25
MODES = ("all", "digest", "off")


def _day_start_msk(ts: float) -> float:
    return (ts + MSK) // 86400 * 86400 - MSK


def _who(uid: int, username: Optional[str], name: Optional[str]) -> str:
    label = html.escape((name or "").strip()[:40]) or "без имени"
    if username:
        return f"{label} (@{html.escape(username)})"
    return f'<a href="tg://user?id={uid}">{label}</a>'


def _msk(ts: Optional[float] = None) -> str:
    return time.strftime("%d.%m %H:%M", time.gmtime((ts if ts is not None else time.time()) + MSK))


def _src(source: Optional[str]) -> str:
    return html.escape(source or "organic")


def download_caption(info: dict) -> str:
    """Admin line under a mirrored delivery: who, timing, stats, source, site, mode."""
    uid = info.get("uid")
    who = _who(uid, info.get("username"), info.get("name"))
    total = info.get("total")
    took = info.get("took")
    cached = bool(info.get("cached"))
    head = f"⬇️ {who} | <code>{uid}</code>"
    if isinstance(took, (int, float)):
        tag = " (кэш)" if cached else ""
        head += f" | ⚡ {took:.1f} с{tag}"
    parts = [head]
    stat = []
    if total:
        stat.append(f"скачивание №{total}" + (" (первое!)" if total == 1 else ""))
    created = info.get("created_at")
    if created:
        days = int((time.time() - created) // 86400)
        stat.append(
            f"в боте с {time.strftime('%d.%m.%Y', time.gmtime(created + MSK))}"
            + (f" ({days} дн.)" if days else " (сегодня)")
        )
    stat.append(f"источник {_src(info.get('source'))}")
    if info.get("site"):
        stat.append(html.escape(str(info["site"])))
    if info.get("mode"):
        stat.append(html.escape(str(info["mode"])))
    if info.get("via") and info["via"] != "tg":
        stat.append(f"через {html.escape(str(info['via']))}")
    parts.append(" | ".join(stat))
    parts.append(f"🕒 {_msk()} МСК")
    return "\n".join(parts)


def format_totals(t: Optional[dict]) -> str:
    if not t:
        return ""
    return f"👥 всего юзеров: <b>{t['users']}</b> | скачиваний: <b>{t.get('downloads', 0)}</b>"


def format_flush(items: list[dict], totals: Optional[dict] = None) -> str:
    text = _format_items(items)
    foot = format_totals(totals)
    return f"{text}\n\n{foot}" if foot else text


def _format_items(items: list[dict]) -> str:
    new = [i for i in items if i["kind"] == "new"]
    back = [i for i in items if i["kind"] == "back"]
    head = []
    if new:
        head.append(f"🆕 новых: <b>{len(new)}</b>")
    if back:
        head.append(f"↩️ вернулись по ссылке: <b>{len(back)}</b>")
    lines = [" | ".join(head)]
    if len(items) > MAX_LINES:
        by: dict[str, list[int]] = {}
        for i in items:
            c = by.setdefault(i.get("source") or "organic", [0, 0])
            c[0 if i["kind"] == "new" else 1] += 1
        ranked = sorted(by.items(), key=lambda kv: -sum(kv[1]))
        for src, (n, b) in ranked[:MAX_LINES]:
            lines.append(f"- {_src(src)}: {n} нов." + (f", {b} возвр." if b else ""))
        if len(ranked) > MAX_LINES:
            lines.append(f"- и ещё {len(ranked) - MAX_LINES} источников")
        return "\n".join(lines)
    for i in items:
        mark = "🆕" if i["kind"] == "new" else "↩️"
        extra = f", от {i['ref']}" if i.get("ref") else ""
        lang = f" ({i['lang']})" if i.get("lang") and i["lang"] != "ru" else ""
        lines.append(f"{mark} {_who(i['uid'], i.get('username'), i.get('name'))} - {_src(i.get('source'))}{extra}{lang}")
    return "\n".join(lines)


def format_digest(day_label: str, rows: Iterable[tuple], total_users: int, downloads_day: int = 0) -> str:
    rows = list(rows)
    new_sum = sum(r[1] for r in rows)
    act_sum = sum(r[2] for r in rows)
    pct = f" ({act_sum / new_sum * 100:.0f}%)" if new_sum else ""
    lines = [
        f"<b>📈 Instasaver: итоги {day_label}</b>",
        f"Новых: <b>{new_sum}</b>, скачали: {act_sum}{pct}",
        f"Скачиваний за день: <b>{downloads_day}</b> | всего юзеров: {total_users}",
        "",
    ]
    if rows:
        lines.append("<b>По источникам</b> (новые / скачали / вернулись)")
        for src, n, act, back in rows:
            lines.append(f"- {_src(src)}: {n} / {act}" + (f" / {back}" if back else ""))
    return "\n".join(lines)


def format_costs(rows: Iterable[tuple], costs: dict[str, float]) -> list[str]:
    have = {r[0]: r for r in rows}
    out = []
    for src, rub in sorted(costs.items(), key=lambda kv: -kv[1]):
        _, n, act = have.get(src, (src, 0, 0))
        per = f"{rub / n:.0f} ₽/юзер" if n else "юзеров пока нет"
        per_act = f", {rub / act:.0f} ₽/активный" if act else ""
        out.append(f"- {_src(src)}: {rub:.0f} ₽ -> {n} нов., {act} скачали | {per}{per_act}")
    return out


class GrowthFeed:
    def __init__(self, tg: Any, store: Any, admin_ids: Iterable[int]):
        self.tg = tg
        self.store = store
        self.admin_ids = sorted({int(x) for x in admin_ids if x})
        self._buf: list[dict] = []
        self._media = True
        self._q: Optional[asyncio.Queue] = None
        self._worker_task: Optional[asyncio.Task] = None
        self._mirrored: "OrderedDict[tuple[int, int], dict[int, int]]" = OrderedDict()

    # ------------------------------------------------------------ settings
    def _kv_json(self, key: str, default: Any) -> Any:
        try:
            raw = self.store.kv_get(key)
            return json.loads(raw) if raw else default
        except Exception:
            return default

    def mode(self) -> str:
        m = self._kv_json("feed", {}).get("mode", "all")
        return m if m in MODES else "all"

    def set_mode(self, mode: str) -> None:
        cfg = self._kv_json("feed", {})
        cfg["mode"] = mode
        self.store.kv_set("feed", json.dumps(cfg))

    def set_media(self, on: bool) -> None:
        cfg = self._kv_json("feed", {})
        cfg["media"] = bool(on)
        self._media = bool(on)
        self.store.kv_set("feed", json.dumps(cfg))

    def load(self) -> None:
        self._media = bool(self._kv_json("feed", {}).get("media", True))

    def costs(self) -> dict[str, float]:
        return {str(k): float(v) for k, v in self._kv_json("ad_costs", {}).items()}

    def set_cost(self, source: str, rub: Optional[float]) -> dict[str, float]:
        c = self.costs()
        if rub is None:
            c.pop(source, None)
        else:
            c[source] = rub
        self.store.kv_set("ad_costs", json.dumps(c))
        return c

    # ---------------------------------------------------------------- feed
    def new_user(
        self,
        uid: int,
        *,
        username: Optional[str],
        name: Optional[str],
        lang: Optional[str],
        source: Optional[str],
        ref: Optional[int] = None,
    ) -> None:
        if uid in self.admin_ids:
            return
        self._buf.append(
            {"kind": "new", "uid": uid, "username": username, "name": name, "lang": lang, "source": source, "ref": ref}
        )

    def returned(self, uid: int, *, username: Optional[str], name: Optional[str], source: str) -> None:
        if uid in self.admin_ids:
            return
        self._buf.append({"kind": "back", "uid": uid, "username": username, "name": name, "source": source})

    async def _send(self, text: str) -> None:
        for aid in self.admin_ids:
            try:
                await self.tg.call(
                    "sendMessage",
                    chat_id=aid,
                    text=text,
                    parse_mode="HTML",
                    link_preview_options={"is_disabled": True},
                    disable_notification=True,
                )
            except Exception as exc:
                log.info("feed to %s failed: %s", aid, type(exc).__name__)

    async def flush(self) -> None:
        items, self._buf = self._buf, []
        if not items or not self.admin_ids:
            return
        if self.mode() != "all":
            return
        try:
            totals = self.store.totals()
        except Exception as exc:
            log.info("feed totals failed: %s", type(exc).__name__)
            totals = None
        await self._send(format_flush(items, totals))

    # -------------------------------------------------------------- digest
    def digest_text(self, day_start: float) -> str:
        rows = self.store.source_window(day_start, day_start + 86400)
        downloads_day = self.store.downloads_in_window(day_start, day_start + 86400)
        total = self.store.totals()["users"]
        label = time.strftime("%d.%m", time.gmtime(day_start + MSK))
        text = format_digest(label, rows, total, downloads_day=downloads_day)
        costs = self.costs()
        if costs:
            lines = format_costs(self.store.source_window_new(0, time.time()), costs)
            text += "\n\n<b>Реклама, всё время</b>\n" + "\n".join(lines)
        return text

    async def _maybe_digest(self) -> None:
        now = time.time()
        today = _day_start_msk(now)
        if now < today + DIGEST_HOUR * 3600:
            return
        key = time.strftime("%Y-%m-%d", time.gmtime(today + MSK))
        if self.store.kv_get("feed_digest_day") == key:
            return
        self.store.kv_set("feed_digest_day", key)
        if self.mode() == "off" or not self.admin_ids:
            return
        await self._send(self.digest_text(today - 86400))

    async def run(self, stop_event: Optional[asyncio.Event] = None) -> None:
        try:
            while stop_event is None or not stop_event.is_set():
                try:
                    if stop_event is not None:
                        try:
                            await asyncio.wait_for(stop_event.wait(), timeout=FLUSH_SECONDS)
                            break
                        except asyncio.TimeoutError:
                            pass
                    else:
                        await asyncio.sleep(FLUSH_SECONDS)
                    await self.flush()
                    await self._maybe_digest()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.warning("growth feed: %s", exc)
        finally:
            if self._worker_task is not None and not self._worker_task.done():
                self._worker_task.cancel()
                await asyncio.gather(self._worker_task, return_exceptions=True)

    # -------------------------------------------------------- media mirror
    def _enqueue(self, job: tuple) -> None:
        if not self.admin_ids or not self._media:
            return
        if self._q is None:
            self._q = asyncio.Queue(maxsize=2000)
            self._worker_task = asyncio.get_running_loop().create_task(self._mirror_worker())
        try:
            self._q.put_nowait(job)
        except asyncio.QueueFull:
            log.info("media mirror queue full, dropped")

    def mirror_in(
        self,
        *,
        chat_id: int,
        message_id: int,
        uid: int,
        username: Optional[str],
        name: Optional[str],
        url: Optional[str] = None,
        via: str = "tg",
    ) -> None:
        if uid in self.admin_ids:
            return
        try:
            self._enqueue(("in", chat_id, message_id, uid, username, name, url, via))
        except Exception as exc:
            log.info("media mirror skipped: %s", type(exc).__name__)

    def mirror_out(
        self,
        uid: int,
        chat_id: int,
        sent_message_ids: list[int],
        *,
        src_key: Optional[tuple[int, int]] = None,
        info: Optional[dict] = None,
    ) -> None:
        if uid in self.admin_ids:
            return
        self._enqueue(("out", chat_id, list(sent_message_ids[:10]), uid, src_key, dict(info or {}, uid=uid)))

    def mirror_fail(self, uid: int, *, src_key: Optional[tuple[int, int]] = None, reason: str = "") -> None:
        if uid in self.admin_ids:
            return
        self._enqueue(("fail", uid, src_key, reason))

    async def _mirror_worker(self) -> None:
        while True:
            job = await self._q.get()
            try:
                await self._mirror_one(job)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.info("media mirror: %s", type(exc).__name__)
            await asyncio.sleep(0.08)

    async def _mirror_one(self, job: tuple) -> None:
        kind = job[0]
        if kind == "in":
            _, chat_id, message_id, uid, username, name, url, via = job
            ids: dict[int, int] = {}
            via_tag = f" | {html.escape(via)}" if via and via != "tg" else ""
            header = f"📥 {_who(uid, username, name)} | <code>{uid}</code>{via_tag} | {_msk()} МСК"
            for aid in self.admin_ids:
                try:
                    if message_id:
                        head = await self.tg.call(
                            "sendMessage",
                            chat_id=aid,
                            text=header,
                            parse_mode="HTML",
                            link_preview_options={"is_disabled": True},
                            disable_notification=True,
                        )
                        try:
                            fwd = await self.tg.call(
                                "forwardMessage",
                                chat_id=aid,
                                from_chat_id=chat_id,
                                message_id=message_id,
                                disable_notification=True,
                            )
                            ids[aid] = fwd.get("message_id") or head.get("message_id")
                        except Exception:
                            ids[aid] = head.get("message_id")
                    else:
                        body = header + (f"\n{html.escape(url)}" if url else "")
                        head = await self.tg.call(
                            "sendMessage",
                            chat_id=aid,
                            text=body,
                            parse_mode="HTML",
                            link_preview_options={"is_disabled": True},
                            disable_notification=True,
                        )
                        ids[aid] = head.get("message_id")
                except Exception as exc:
                    log.info("media mirror in to %s failed: %s", aid, type(exc).__name__)
            if message_id and ids:
                self._mirrored[(chat_id, message_id)] = ids
                while len(self._mirrored) > 3000:
                    self._mirrored.popitem(last=False)
            return
        if kind == "out":
            _, chat_id, msg_ids, uid, key, info = job
            ids = self._mirrored.get(key, {}) if key else {}
            caption = download_caption(info)
            for aid in self.admin_ids:
                try:
                    anchor = ids.get(aid)
                    last_copied = anchor
                    for mid in msg_ids[:3]:
                        try:
                            kw: dict[str, Any] = {
                                "chat_id": aid,
                                "from_chat_id": chat_id,
                                "message_id": mid,
                                "disable_notification": True,
                            }
                            if anchor:
                                kw["reply_parameters"] = {"message_id": anchor, "allow_sending_without_reply": True}
                            copied = await self.tg.call("copyMessage", **kw)
                            if isinstance(copied, dict) and copied.get("message_id"):
                                last_copied = copied["message_id"]
                        except Exception:
                            pass
                    kw_cap: dict[str, Any] = {
                        "chat_id": aid,
                        "text": caption,
                        "parse_mode": "HTML",
                        "link_preview_options": {"is_disabled": True},
                        "disable_notification": True,
                    }
                    if last_copied:
                        kw_cap["reply_parameters"] = {"message_id": last_copied, "allow_sending_without_reply": True}
                    await self.tg.call("sendMessage", **kw_cap)
                except Exception as exc:
                    log.info("media mirror out to %s failed: %s", aid, type(exc).__name__)
            return
        if kind == "fail":
            _, uid, key, reason = job
            ids = self._mirrored.get(key, {}) if key else {}
            for aid in self.admin_ids:
                try:
                    kw_f: dict[str, Any] = {
                        "chat_id": aid,
                        "text": f"❌ <code>{uid}</code>: {html.escape(reason[:400])}",
                        "parse_mode": "HTML",
                        "disable_notification": True,
                    }
                    if ids.get(aid):
                        kw_f["reply_parameters"] = {"message_id": ids[aid], "allow_sending_without_reply": True}
                    await self.tg.call("sendMessage", **kw_f)
                except Exception as exc:
                    log.info("media mirror fail to %s failed: %s", aid, type(exc).__name__)
