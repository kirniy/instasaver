"""BotStat.io read-only stats for the admin /stats screen."""
from __future__ import annotations

import logging
import os
import time
from typing import Any

log = logging.getLogger(__name__)

API = "https://api.botstat.io"
_TTL = 600.0
_cache: dict[str, tuple[float, dict[str, Any] | None]] = {}


async def fetch(username: str, key: str | None = None) -> dict[str, Any] | None:
    """Return BotStat `result` for the bot, cached for 10 minutes. None when no key or on any error."""
    key = key if key is not None else os.getenv("BOTSTAT_API_KEY", "")
    username = (username or "").lstrip("@")
    if not key or not username:
        return None
    hit = _cache.get(username)
    if hit and time.monotonic() - hit[0] < _TTL:
        return hit[1]
    result = None
    try:
        import aiohttp
        async with aiohttp.ClientSession() as http:
            async with http.get(f"{API}/get/{username}/{key}", timeout=aiohttp.ClientTimeout(total=10)) as resp:
                body = await resp.json(content_type=None)
        if body.get("ok") and isinstance(body.get("result"), dict):
            result = body["result"]
        else:
            log.warning("botstat: %s", body.get("result"))
    except Exception as exc:
        log.warning("botstat fetch failed: %s", type(exc).__name__)
    _cache[username] = (time.monotonic(), result)
    return result


def _signed(n: Any) -> str:
    return f"{n:+}" if isinstance(n, (int, float)) else "-"


def format_lines(r: dict[str, Any] | None) -> list[str]:
    """Compact HTML lines for /stats. Empty list when there is nothing to show."""
    if not r:
        return []
    if r.get("is_scam"):
        return ["<b>BotStat</b>: ⚠️ помечен как scam/отключён"]
    stat = r.get("stat") or {}
    mau = stat.get("mau") or {}
    line = f"MAU <b>{r.get('mau', mau.get('value', '-'))}</b>"
    growth = mau.get("growth") or {}
    if growth:
        line += " (" + " / ".join(f"{k} {_signed(growth[k])}" for k in ("d3", "d7", "d30") if k in growth) + ")"
    place = mau.get("place") or {}
    if place.get("all"):
        line += f" | место {place['all']}/{place.get('all_total', '?')}"
    if place.get("category"):
        line += f", в категории {place['category']}/{place.get('category_total', '?')}"
    out = ["<b>BotStat</b>", line]
    if "users_live" in r or "users_die" in r:
        out.append(f"живых {r.get('users_live', '-')} | заблокировали {r.get('users_die', '-')}")
    ads = stat.get("ads")
    if isinstance(ads, dict) and ads:
        out.append("реклама: " + ", ".join(f"{k} {v}" for k, v in ads.items() if not isinstance(v, (dict, list))))
    return out
