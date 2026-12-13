import asyncio
import contextlib
import hashlib
import html
import json
import logging
import math
import os
import re
import shutil
import signal
import time
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
from urllib.parse import parse_qsl, urlencode, urlsplit

from . import botstat, growth_feed, subtitles
from .cleanup import cleanup_jobs
from .media import (
    MAX_BYTES,
    DownloadError,
    FetchResult,
    _make_thumb,
    cookie_path,
    extract_audio,
    fetch_media_turbo,
    instagram_caption,
    nice_name,
    playback,
    post_info,
    rename_files,
    shutdown_executors,
)
from .net import HttpPool, start_proxy, validate_url
from .quick import QuickServer
from .store import Store, _url_host
from .telegram import Telegram, TelegramError, rich_html

log = logging.getLogger('instasaver')
MODES = {'video': 'Видео', 'document': 'Оригинал', 'zip': 'ZIP', 'audio': 'Звук'}
WELCOME = (
    '<b>Instasaver</b>\n\n'
    'Пришлите ссылку, а я пришлю сам файл. Без подписей и мусора, чтобы его было удобно пересылать.\n\n'
    'Instagram / TikTok / YouTube / X / Threads / Pinterest / Reddit / VK / Яндекс Музыка и ещё сотни сайтов\n\n'
    '<b>Что приходит</b>\n'
    'Чистое видео или фото, альбомом, если в посте карусель.\n'
    'Оригинал файла, названный по автору и посту.\n'
    'Отдельная карточка: автор, подпись, лайки, кнопка «Звук».\n\n'
    '<b>Яндекс Музыка</b>: ссылка на трек, альбом или плейлист — пришлю mp3.\n'
    'Поиск по названию: /music &lt;запрос&gt;.\n\n'
    'Повторная ссылка приходит мгновенно.\n\n'
    '<b>Формат по умолчанию</b>: /settings\n'
    '<b>Видео</b> смотреть в чате, <b>Оригинал</b> файлом, <b>ZIP</b> архивом, <b>Звук</b> mp3.\n'
    '<b>Русские субтитры</b>: /subs (по умолчанию выкл, можно включить или просто прислать видео).\n\n'
    '<b>Кнопка «Поделиться» (iPhone / Mac / Android)</b>: /quick'
)
SEND = {
    'video': ('sendVideo', 'video'),
    'document': ('sendDocument', 'document'),
    'photo': ('sendPhoto', 'photo'),
    'audio': ('sendAudio', 'audio'),
    'text': ('sendMessage', 'text'),
}
IMAGES = ('.jpg', '.jpeg', '.png', '.webp', '.gif', '.heic')
TRACKING_PREFIXES = ('utm_',)
TRACKING_EXACT = {
    'igsh', 'igshid', 'vrfl', 'si', 's', 't', 'feature', 'fbclid', 'ref',
    'ref_src', 'ref_url', 'share', '_r', 'is_from_webapp', 'sender_device', 'pp',
    'bqrl', 'jplx', 'dmpr', 'hvrq', 'a', 'img_index',
}


@dataclass
class _JobCtx:
    partial: bool = False
    delivery: list = field(default_factory=list)
    sent_ids: list = field(default_factory=list)


def url_key(url: str) -> str:
    """Stable canonical cache key: same post across different share/mirror links."""
    if url.startswith('tgfile://'):
        return url
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.').removeprefix('mobile.')
    host = {
        'twitter.com': 'x.com',
        'fxtwitter.com': 'x.com',
        'vxtwitter.com': 'x.com',
        'fixupx.com': 'x.com',
        'fixvx.com': 'x.com',
        'ddinstagram.com': 'instagram.com',
        'kkinstagram.com': 'instagram.com',
        'instagr.am': 'instagram.com',
        'threads.net': 'threads.com',
        'youtu.be': 'youtube.com/watch',
    }.get(host, host)
    if host in ('instagram.com', 'x.com', 'tiktok.com', 'vm.tiktok.com', 'vt.tiktok.com', 'threads.com', 'pinterest.com'):
        query = ''
    else:
        query = urlencode(sorted(
            (k, v) for k, v in parse_qsl(u.query)
            if k.lower() not in TRACKING_EXACT and not k.lower().startswith(TRACKING_PREFIXES)
        ))
    path = u.path.rstrip('/')
    if host == 'youtube.com/watch':
        path, query = '', 'v=' + u.path.strip('/')
    elif host == 'youtube.com' and path.startswith('/shorts/'):
        vid = path.split('/')[2] if len(path.split('/')) > 2 else ''
        if vid:
            host, path, query = 'youtube.com/watch', '', 'v=' + vid
    if host == 'instagram.com':
        path = re.sub(r'^/(?:[\w.]+/)?(?:p|reels?)/', '/reel/', path)
    return host + path + ('?' + query if query else '')


def file_ids(result):
    for field_name in ('video', 'audio', 'document', 'animation'):
        if isinstance(result.get(field_name), dict):
            return [result[field_name]['file_id']]
    if isinstance(result.get('photo'), list) and result['photo']:
        return [result['photo'][-1]['file_id']]
    return []


def short(n):
    if n is None:
        return None
    for limit, suffix in ((1e9, ' млрд'), (1e6, ' млн'), (1e3, ' тыс')):
        if n >= limit:
            v = n / limit
            return (f'{v:.1f}'.rstrip('0').rstrip('.') if v < 100 else f'{v:.0f}').replace('.', ',') + suffix
    return str(n)


def clock(seconds):
    h, rest = divmod(int(seconds), 3600)
    m, sec = divmod(rest, 60)
    return f'{h}:{m:02}:{sec:02}' if h else f'{m}:{sec:02}'


def card_parts(info, caption, url, limit=3500):
    """Separate post card: who, what, numbers. Long captions continue in follow-ups."""
    e = html.escape
    who = e(info['creator'] or 'Источник')
    if info['profile']:
        who = f'<a href="{e(info["profile"], quote=True)}">{who}</a>'
    head = f'<b>{who}</b>' + (f' · {e(info["name"])}' if info['name'] else '')
    lines = [head]
    social = info['site'] in ('instagram', 'tiktok', 'twitter', 'threads')
    if info['title'] and not (social and caption):
        lines.append(f'<b>{e(info["title"])}</b>')
    stats = [x for x in (
        info['views'] is not None and f'👁 {short(info["views"])}',
        info['likes'] is not None and f'❤️ {short(info["likes"])}',
        info['comments'] is not None and f'💬 {short(info["comments"])}',
        info['duration'] and f'⏱ {clock(info["duration"])}',
        info['date'] and f'📅 {info["date"]}',
    ) if x]
    tail = '\n\n' + ' · '.join(stats) if stats else ''
    caption = (caption or '').strip()
    chunks = [caption[i:i + limit] for i in range(0, len(caption), limit)] if caption else []
    first = '\n'.join(lines)
    if chunks:
        first += f'\n\n<blockquote expandable>{e(chunks[0])}</blockquote>'
    parts = [first + tail]
    parts += [f'<blockquote expandable>{e(c)}</blockquote>' for c in chunks[1:]]
    return parts


def split_text(text: str, limit: int = 4096) -> list[str]:
    """Telegram-safe chunks: split on paragraphs, then lines, then hard cut."""
    pieces: list[str] = []
    for para in text.split('\n\n'):
        para = para.strip()
        if not para:
            continue
        while len(para) > limit:
            head, sep, rest = para.partition('\n')
            if sep:
                pieces.append(head)
                para = rest.strip()
            else:
                pieces.append(para[:limit])
                para = para[limit:].lstrip()
        if para:
            pieces.append(para)
    chunks: list[str] = []
    cur = ''
    for p in pieces:
        joiner = '\n\n' if cur else ''
        if len(cur) + len(joiner) + len(p) <= limit:
            cur += joiner + p
        else:
            if cur:
                chunks.append(cur)
                cur = ''
            while len(p) > limit:  # oversized single line: hard cut
                chunks.append(p[:limit])
                p = p[limit:]
            cur = p
    if cur:
        chunks.append(cur)
    return chunks


def card_buttons(job, info, *, show_audio: bool = True):
    row = [{'text': 'Открыть пост', 'url': job['url']}]
    if show_audio and job['mode'] != 'audio':
        row.append({'text': 'Звук mp3', 'callback_data': f'audio:{job["id"]}', 'style': 'primary'})
    rows = [row]
    if show_audio and job['mode'] != 'audio' and not str(job['mode']).startswith('subs:'):
        rows.append([{'text': '📝 Субтитры RU', 'callback_data': f'subs:{job["id"]}'}])
    return {'inline_keyboard': rows}


def caption_text(info, caption, url):
    head = ' · '.join(x for x in (info['creator'], info['name'], info['date']) if x)
    return (head + '\n\n' if head else '') + caption + '\n\n' + url + '\n'


def links(message):
    text = message.get('text') or message.get('caption') or ''
    urls = re.findall(r'https?://[^\s<>]+', text)
    for e in message.get('entities', []) + message.get('caption_entities', []):
        if e['type'] == 'text_link':
            urls.append(e['url'])
    return list(dict.fromkeys(x.rstrip('.,;!?)]»') for x in urls))


def is_yamusic_url(url: str) -> bool:
    host = (urlsplit(url).hostname or '').lower().removeprefix('www.')
    return bool(re.fullmatch(r'music\.yandex\.(ru|com|by|kz|uz|tm|az|ge|am|md)', host))


def _ym_album_id(t: dict) -> str:
    albums = t.get('albums') or []
    return str((albums[0].get('id') if albums else '') or '')


def _ym_track_title(t: dict) -> str:
    return str(t.get('title') or t.get('normalization') or 'Без названия')


def buttons(job=None, *, subs_on: bool = False):
    if job:
        return {'inline_keyboard': [[{'text': 'Отменить', 'callback_data': f'cancel:{job}', 'style': 'danger'}]]}
    subs_lbl = '📝 Субтитры RU: вкл' if subs_on else '📝 Субтитры RU: выкл'
    return {
        'inline_keyboard': [
            [{'text': name, 'callback_data': 'mode:' + mode, 'style': 'primary'} for mode, name in MODES.items()],
            [{'text': subs_lbl, 'callback_data': 'subs:menu'}],
            [{'text': '⚡ Кнопка «Поделиться» (iPhone / Android)', 'callback_data': 'quick:open'}],
        ]
    }


def subs_menu_markup(enabled: bool, style: str) -> dict:
    toggle = (
        {'text': '⏹ Выключить авто-субтитры', 'callback_data': 'subs:toggle:0', 'style': 'danger'}
        if enabled else
        {'text': '✅ Включить авто-субтитры', 'callback_data': 'subs:toggle:1', 'style': 'primary'}
    )
    style_row = [
        {
            'text': (f'✓ {label}' if k == style else label),
            'callback_data': f'subs:style:{k}',
            **({'style': 'primary'} if k == style else {}),
        }
        for k, label in subtitles.SUB_STYLES.items()
    ]
    return {'inline_keyboard': [[toggle], style_row]}


def _direct_video_info(m: dict) -> Optional[tuple[str, int, str, int]]:
    """Extract (file_id, file_size, filename, duration_s) when a user sends a video directly to the bot."""
    if isinstance(m.get('video'), dict) and m['video'].get('file_id'):
        v = m['video']
        return v['file_id'], int(v.get('file_size') or 0), v.get('file_name') or 'video.mp4', int(v.get('duration') or 0)
    if isinstance(m.get('video_note'), dict) and m['video_note'].get('file_id'):
        vn = m['video_note']
        return vn['file_id'], int(vn.get('file_size') or 0), 'circle.mp4', int(vn.get('duration') or 0)
    doc = m.get('document')
    if isinstance(doc, dict) and doc.get('file_id'):
        mime = (doc.get('mime_type') or '').lower()
        name = (doc.get('file_name') or '').lower()
        if mime.startswith('video/') or name.endswith(('.mp4', '.mov', '.mkv', '.webm', '.m4v', '.avi')):
            return doc['file_id'], int(doc.get('file_size') or 0), doc.get('file_name') or 'video.mp4', 0
    return None


class App:
    def __init__(self):
        self.root = Path(os.getenv('DATA_DIR', 'data')).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.secrets = os.getenv('SECRETS_DIR', 'secrets')
        self.owner = int(os.environ['OWNER_ID'])
        self.admin_ids = sorted({self.owner, *(int(x) for x in os.getenv('ADMIN_IDS', '').split(',') if x.strip())})
        self.allowed = {int(x) for x in os.getenv('ALLOWED_USER_IDS', '').split(',') if x.strip()}
        self.max_workers = max(1, min(6, int(os.getenv('MAX_CONCURRENT_JOBS', '3'))))
        self.quick_base_url = os.getenv('QUICK_BASE_URL', 'https://instasaver.82-38-148-239.sslip.io').rstrip('/')
        self.quick_host = os.getenv('QUICK_HOST', '127.0.0.1')
        self.quick_port = int(os.getenv('QUICK_PORT', '8093'))
        self.quick_server: Optional[QuickServer] = None
        self._bot_username: str = ''
        self._ext_seq = 0
        self.store = Store(self.root / 'state.sqlite3')
        self.tg = Telegram(os.environ['BOT_TOKEN'], os.getenv('BOT_API_URL', 'http://127.0.0.1:8081'))
        self.feed = growth_feed.GrowthFeed(self.tg, self.store, self.admin_ids)
        self.feed.load()
        self.proxy_server = None
        self.proxy = ''
        self.pool: Optional[HttpPool] = None
        self.active: dict[int, asyncio.Task] = {}
        self.cancel_events: dict[int, asyncio.Event] = {}
        self._bg_tasks: set[asyncio.Task] = set()
        self._prep_sem = asyncio.Semaphore(2)
        self.stop = asyncio.Event()
        self._inbox_event = asyncio.Event()
        self._queue_event = asyncio.Event()
        self._inflight: dict[tuple[str, str], asyncio.Event] = {}
        self.last_progress: dict[int, float] = {}
        self.progress_text: dict[int, str] = {}
        self.last_error: dict[int, str] = {}
        # Kept for backwards compatibility with any direct unit test access
        self.partial = False
        self.delivery: list = []

    def _is_admin(self, uid: int) -> bool:
        return uid in self.admin_ids

    @staticmethod
    def _user_meta(m: dict) -> tuple[Optional[str], Optional[str], Optional[str]]:
        f = m.get('from') or {}
        uname = f.get('username')
        first = (f.get('first_name') or '').strip()
        last = (f.get('last_name') or '').strip()
        full = (f'{first} {last}'.strip()) or None
        lang = (f.get('language_code') or '')[:8] or None
        return uname, full, lang

    @staticmethod
    def _parse_start_payload(text: str) -> tuple[Optional[int], Optional[str]]:
        parts = text.split(None, 1)
        payload = parts[1].strip() if len(parts) > 1 else ''
        referrer, source = None, None
        for part in payload.split('__'):
            if part.startswith('ref_') and part[4:].isdigit():
                referrer = int(part[4:])
            elif part.startswith('src_'):
                source = part[4:][:32]
            elif part:
                source = part[:32]
        if referrer and not source:
            source = 'ref'
        return referrer, source

    async def cmd_stats(self, chat: int, user: int) -> None:
        if not self._is_admin(user):
            return
        s = self.store.stats()
        f7 = self.store.funnel(7)
        src = self.store.source_counts(30)
        dl_dir = self.root / 'downloads'
        disk = await asyncio.to_thread(
            lambda: sum(p.stat().st_size for p in dl_dir.rglob('*') if p.is_file()) if dl_dir.exists() else 0
        )
        timing_lines = []
        for title, hours in (('сутки', 24), ('7д', 24 * 7)):
            vals = sorted(self.store.timings(hours))
            if vals:
                med = vals[len(vals) // 2]
                p95 = vals[min(len(vals) - 1, int(len(vals) * 0.95))]
                timing_lines.append(f'{title} | {len(vals)} шт: медиана {med:.1f}с, p95 {p95:.1f}с')
        conv = lambda a, b: f'{(a / b * 100):.0f}%' if b else '-'
        queued = self.store.db.execute("SELECT count(*) FROM jobs WHERE state='queued'").fetchone()[0]
        lines = [
            '<b>📊 Instasaver</b>',
            f"Пользователей: <b>{s['users']}</b> (+{s['users_24h']} за сутки)",
            f"Скачали хоть раз: {s['activated']} | активны 7д: {s['active_7d']} | Quick-Share: {s['quick_users']}",
            f"Скачиваний: <b>{s['downloads']}</b> (+{s['downloads_24h']} за сутки, ошибок 24ч: {s['failed_24h']})",
            f"Рефералы: {s['referred']}",
            '',
            '<b>Воронка 7д</b>',
            f"старт {f7['started']} -> 1+ {f7['first']} ({conv(f7['first'], f7['started'])}) -> "
            f"2+ {f7['second']} ({conv(f7['second'], f7['first'])}) -> 5+ {f7['five']}",
            f"по рефке: {f7['referred']}",
            '',
            '<b>Источники 30д</b> (старты / скачали)',
            *[f'- {html.escape(name)}: {n} / {act}' for name, n, act in src],
        ]
        if s['sites']:
            lines += ['', '<b>Площадки 7д</b>: ' + ', '.join(f'{html.escape(k)} {v}' for k, v in s['sites'])]
        if s['modes']:
            lines += ['<b>Форматы 7д</b>: ' + ', '.join(f'{MODES.get(k, k)} {v}' for k, v in s['modes'])]
        lines += [
            '',
            f'Воркеры: {len(self.active)}/{self.max_workers}, очередь {queued} | диск {disk / 1e6:.0f} МБ',
        ]
        if timing_lines:
            lines += ['', '<b>Скорость скачивания</b> (без кэша)', *timing_lines]
        bs = botstat.format_lines(await botstat.fetch(self._bot_username))
        if bs:
            lines += ['', *bs]
        await self.tg.call(
            'sendMessage', chat_id=chat, text='\n'.join(lines),
            parse_mode='HTML', link_preview_options={'is_disabled': True},
        )

    async def cmd_feed(self, chat: int, user: int, arg: str) -> None:
        if not self._is_admin(user):
            return
        arg = ' '.join(arg.strip().lower().split())
        if arg in growth_feed.MODES:
            self.feed.set_mode(arg)
        elif arg in {'media on', 'media off'}:
            self.feed.set_media(arg.endswith('on'))
        elif arg in {'today', 'yesterday', 'сегодня', 'вчера'}:
            day = growth_feed._day_start_msk(time.time())
            if arg in {'yesterday', 'вчера'}:
                day -= 86400
            await self.tg.call(
                'sendMessage', chat_id=chat, text=self.feed.digest_text(day),
                parse_mode='HTML', link_preview_options={'is_disabled': True},
            )
            return
        mode = self.feed.mode()
        text = (
            f"Лента новых юзеров: <b>{mode}</b> | пересылка скачиваний: <b>{'вкл' if self.feed._media else 'выкл'}</b>\n"
            'all - каждый новый и каждый заход по ссылке (пачкой раз в минуту) + сводка в 10:00\n'
            'digest - только сводка в 10:00 | off - ничего\n'
            '/feed media on|off - пересылать все ссылки, файлы и ошибки\n'
            '/feed today | /feed yesterday - сводка сейчас'
        )
        await self.tg.call('sendMessage', chat_id=chat, text=text, parse_mode='HTML')

    async def cmd_ad(self, chat: int, user: int, arg: str) -> None:
        if not self._is_admin(user):
            return
        parts = arg.split()
        if len(parts) == 2:
            try:
                rub = float(parts[1].replace(',', '.'))
                if not math.isfinite(rub):
                    raise ValueError('non-finite')
            except ValueError:
                await self.tg.call('sendMessage', chat_id=chat, text='/ad <метка> <рубли> (или 0 чтобы убрать)')
                return
            self.feed.set_cost(parts[0][:32], rub if rub > 0 else None)
        elif parts:
            await self.tg.call('sendMessage', chat_id=chat, text='/ad <метка> <рубли> (или 0 чтобы убрать)')
            return
        costs = self.feed.costs()
        lines = growth_feed.format_costs(self.store.source_window_new(0, time.time()), costs)
        body = '<b>Реклама</b>\n' + ('\n'.join(lines) if lines else 'расходов нет: /ad cat_ytg 5000')
        await self.tg.call('sendMessage', chat_id=chat, text=body, parse_mode='HTML')

    def _spawn_bg(self, coro) -> asyncio.Task:
        t = asyncio.create_task(coro)
        self._bg_tasks.add(t)
        t.add_done_callback(self._bg_tasks.discard)
        return t

    async def handle(self, u):
        if 'callback_query' in u:
            c = u['callback_query']
            user = c['from']['id']
            data = c.get('data', '')
            await self.tg.quiet('answerCallbackQuery', callback_query_id=c['id'])
            if self.allowed and user not in self.allowed:
                return
            if data.startswith('mode:') and data[5:] in MODES:
                mode = data[5:]
                self.store.execute('INSERT OR REPLACE INTO settings VALUES(?,?)', (user, mode))
                await self.tg.message(user, f'Готово. Формат: <b>{MODES[mode]}</b>.\nТеперь пришлите ссылку.')
            elif data.startswith('cancel:') and data[7:].isdigit():
                await self.cancel(int(data[7:]), user)
            elif data.startswith('audio:') and data[6:].isdigit():
                await self.audio(int(data[6:]), user, u['update_id'])
            elif data == 'subs:menu':
                chat = (c.get('message') or {}).get('chat', {}).get('id', user)
                await self.send_subs_menu(chat, user)
            elif data in ('subs:toggle:0', 'subs:toggle:1'):
                chat = (c.get('message') or {}).get('chat', {}).get('id', user)
                self.store.set_subs_enabled(user, data.endswith('1'))
                await self.send_subs_menu(chat, user, edit_message=(c.get('message') or {}).get('message_id'))
            elif data.startswith('subs:style:') and data[11:] in subtitles.SUB_STYLES:
                chat = (c.get('message') or {}).get('chat', {}).get('id', user)
                self.store.set_subs_style(user, data[11:])
                await self.send_subs_menu(chat, user, edit_message=(c.get('message') or {}).get('message_id'))
            elif data.startswith('subs:') and data[5:].isdigit():
                await self.subtitle_job(int(data[5:]), user, u['update_id'])
            elif data.startswith('tgsubs:') and data[7:].isdigit():
                chat = (c.get('message') or {}).get('chat', {}).get('id', user)
                await self.start_direct_subs_job(int(data[7:]), user, chat)
            elif data.startswith('ym:') and len(data.split(':')) == 3 and all(x.isdigit() for x in data[3:].split(':')):
                chat = (c.get('message') or {}).get('chat', {}).get('id', user)
                await self.ymusic_pick(user, chat, data[3:], u['update_id'])
            elif data == 'quick:open':
                await self.send_quick_menu(user, user)
            elif data == 'quick:reset':
                await self.send_quick_menu(user, user, reset=True)
            return
        if 'stopped_message_generation' in u:
            s = u['stopped_message_generation']
            job = s.get('draft_id')
            user = s.get('chat', {}).get('id')
            if job and user:
                await self.cancel(job, user)
            return
        m = u.get('message')
        if not m or m.get('from', {}).get('is_bot'):
            return
        user = m['from']['id']
        chat = m['chat']['id']
        if m['chat']['type'] != 'private':
            return
        if self.allowed and user not in self.allowed:
            await self.tg.message(chat, 'Этот Instasaver доступен владельцу бота.')
            return
        text = m.get('text', '').strip()
        command = text.split()[0].split('@')[0] if text else ''
        uname, full_name, lang = self._user_meta(m)
        if command == '/start':
            referrer, source = self._parse_start_payload(text)
            if referrer == user:
                referrer = None
            _, created = self.store.ensure_user(
                user, username=uname, name=full_name, lang=lang, source=source, referrer=referrer,
            )
            if created:
                self.store.record_event(user, 'start', source=source, ref=referrer)
                self.feed.new_user(user, username=uname, name=full_name, lang=lang, source=source, ref=referrer)
            elif source:
                self.store.record_event(user, 'entry', source=source)
                self.feed.returned(user, username=uname, name=full_name, source=source)
            await self._send_welcome(chat)
            return
        _, created = self.store.ensure_user(user, username=uname, name=full_name, lang=lang)
        if created:
            self.store.record_event(user, 'start', source='organic')
            self.feed.new_user(user, username=uname, name=full_name, lang=lang, source='organic')
        if command == '/help':
            await self._send_welcome(chat)
            return
        if command == '/stats':
            await self.cmd_stats(chat, user)
            return
        if command == '/feed':
            arg = text.split(None, 1)[1] if len(text.split(None, 1)) > 1 else ''
            await self.cmd_feed(chat, user, arg)
            return
        if command == '/ad':
            arg = text.split(None, 1)[1] if len(text.split(None, 1)) > 1 else ''
            await self.cmd_ad(chat, user, arg)
            return
        if command in ('/music', '/музыка'):
            arg = text.split(None, 1)[1].strip() if len(text.split(None, 1)) > 1 else ''
            await self.cmd_music(chat, user, arg)
            return
        if command in ('/subs', '/субтитры', '/subtitles'):
            arg = (text.split(None, 1)[1].strip().lower() if len(text.split(None, 1)) > 1 else '')
            if arg in ('on', 'вкл', '1'):
                self.store.set_subs_enabled(user, True)
            elif arg in ('off', 'выкл', '0'):
                self.store.set_subs_enabled(user, False)
            elif arg in subtitles.SUB_STYLES:
                self.store.set_subs_style(user, arg)
            await self.send_subs_menu(chat, user)
            return
        if command == '/settings':
            subs_on, _ = self.store.subs_config(user)
            await self.tg.message(
                chat,
                f'Формат по умолчанию: <b>{MODES[self.store.mode(user)]}</b>.',
                reply_markup=buttons(subs_on=subs_on),
            )
            return
        if command in ('/quick', '/shortcut'):
            await self.send_quick_menu(chat, user)
            return
        if command == '/cancel':
            jobs = self.store.db.execute("SELECT id FROM jobs WHERE user=? AND state IN ('queued','running')", (user,)).fetchall()
            for j in jobs:
                await self.cancel(j['id'], user)
            if not jobs:
                await self.tg.message(chat, 'Сейчас нет активных загрузок.')
            return
        if command == '/status':
            jobs = self.store.db.execute("SELECT id,state FROM jobs WHERE user=? AND state IN ('queued','running')", (user,)).fetchall()
            await self.tg.message(
                chat,
                '\n'.join(f'#{j["id"]} - ' + ('скачиваю' if j['state'] == 'running' else 'в очереди') for j in jobs)
                or 'Всё готово. Пришлите новую ссылку.',
            )
            return
        urls = links(m)
        if not urls:
            dv = _direct_video_info(m)
            if dv is not None:
                await self._handle_direct_video(u['update_id'], m, user, chat, dv, uname, full_name)
                return
            await self.tg.message(chat, 'Пришлите <b>ссылку</b> на видео или публикацию, либо отправьте само <b>видео</b>, чтобы добавить русские субтитры.')
            return
        if len(urls) > 5:
            await self.tg.message(chat, 'Отправьте до пяти ссылок за раз.')
            return
        pending = self.store.db.execute("SELECT count(*) FROM jobs WHERE user=? AND state IN ('queued','running')", (user,)).fetchone()[0]
        total = self.store.db.execute("SELECT count(*) FROM jobs WHERE state IN ('queued','running')").fetchone()[0]
        if pending + len(urls) > 8 or total + len(urls) > 40:
            await self.tg.message(chat, 'Очередь заполнена. Дождитесь текущих загрузок или нажмите /cancel.')
            return
        recent = self.store.db.execute('SELECT count(*) FROM jobs WHERE user=? AND created>?', (user, time.time() - 3600)).fetchone()[0]
        if recent >= 60:
            await self.tg.message(chat, 'За час уже принято 60 ссылок. Попробуйте позже.')
            return
        self.feed.mirror_in(chat_id=chat, message_id=m['message_id'], uid=user, username=uname, name=full_name)
        for url in urls:
            try:
                validate_url(url)
            except ValueError as e:
                await self.tg.message(chat, html.escape(str(e)))
                continue
            subs_on, subs_style = self.store.subs_config(user)
            if is_yamusic_url(url):
                req_mode = 'audio'
            elif subs_on and self.store.mode(user) == 'video':
                if self._subs_quota_exceeded(user):
                    await self.tg.message(chat, 'Дневной лимит авто-субтитров исчерпан, отправляю обычное видео.')
                    req_mode = None
                else:
                    req_mode = f'subs:{subs_style}'
            else:
                req_mode = None
            job = self.store.add(u['update_id'], m, url, req_mode)
            # Cache-hit fast-lane: replay instantly without waiting behind active downloads!
            # status_message=0 is NOT NULL (so restart recovery can claim it) yet falsy in Python.
            key = url_key(url)
            cached_hit = self.store.cached(key, job['mode'], user)
            if cached_hit and job['state'] == 'queued' and not job['status_message']:
                self.store.execute("UPDATE jobs SET state='running', status_message=0 WHERE id=?", (job['id'],))
                ftask = asyncio.create_task(self._fast_replay(job, key, cached_hit))
                self.active[job['id']] = ftask
                continue
            if not job['status_message']:
                status = await self.tg.message(
                    chat, '<b>Ссылка принята</b>\nСейчас скачаю и отправлю сюда.',
                    reply_parameters={'message_id': m['message_id'], 'allow_sending_without_reply': True},
                    reply_markup=buttons(job['id']),
                )
                self.store.execute('UPDATE jobs SET status_message=? WHERE id=?', (status['message_id'], job['id']))
                self._spawn_bg(self.tg.reaction(chat, m['message_id'], '👀'))
            self._queue_event.set()

    def _welcome_video_path(self) -> Path:
        return Path(__file__).resolve().parent.parent / 'assets' / 'promo_instasaver_flagship_916.mp4'

    def _welcome_video_cache_key(self, path: Path) -> tuple[str, str]:
        st = path.stat()
        sig = (str(path), st.st_size, st.st_mtime_ns)
        cached = getattr(self, '_welcome_video_key_cache', None)
        if cached and cached[0] == sig:
            return cached[1]
        h = hashlib.sha256()
        with path.open('rb') as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b''):
                h.update(chunk)
        digest = h.hexdigest()[:16]
        res = (f'welcome_video_916_v3:{st.st_size}:{digest}', digest)
        self._welcome_video_key_cache = (sig, res)
        return res

    def _stage_welcome_video(self, src: Path, digest: str) -> Path:
        """Stage welcome video inside DATA_DIR so Local Bot API container can read its file:// URI."""
        stage_dir = self.root.resolve() / 'welcome_video'
        stage_dir.mkdir(parents=True, exist_ok=True)
        dst = stage_dir / f'instasaver_all_in_one_v3_{digest}.mp4'
        if dst.exists() and dst.stat().st_size == src.stat().st_size:
            return dst
        tmp = stage_dir / f'.tmp_{digest}_{os.getpid()}.mp4'
        shutil.copyfile(src, tmp)
        os.replace(tmp, dst)
        for old in stage_dir.iterdir():
            if old != dst and (old.name.startswith('instasaver_all_in_one_') or old.name.startswith('.tmp_')):
                if old.name == f'instasaver_all_in_one_v3_{digest}_thumb.jpg':
                    continue
                with contextlib.suppress(OSError):
                    old.unlink()
        return dst

    def _stage_welcome_thumb(self, src_video: Path, digest: str) -> Optional[Path]:
        thumb_src = src_video.with_name(src_video.stem + '_thumb.jpg')
        if not thumb_src.is_file():
            return None
        stage_dir = self.root.resolve() / 'welcome_video'
        stage_dir.mkdir(parents=True, exist_ok=True)
        dst = stage_dir / f'instasaver_all_in_one_v3_{digest}_thumb.jpg'
        if dst.exists() and dst.stat().st_size == thumb_src.stat().st_size:
            return dst
        tmp = stage_dir / f'.tmp_thumb_{digest}_{os.getpid()}.jpg'
        shutil.copyfile(thumb_src, tmp)
        os.replace(tmp, dst)
        return dst

    @staticmethod
    def _is_stale_file_id_error(exc: TelegramError) -> bool:
        if exc.code != 400:
            return False
        msg = str(exc).lower()
        return any(tok in msg for tok in (
            'wrong file identifier',
            'wrong remote file identifier',
            'file reference',
            'invalid file',
            'file_id',
        ))

    async def _send_welcome_video(self, chat: int) -> bool:
        path = self._welcome_video_path()
        if not path.is_file():
            return False
        common = dict(
            caption=WELCOME,
            parse_mode='HTML',
            width=1080,
            height=1920,
            duration=26,
            supports_streaming=True,
        )
        try:
            key, digest = await asyncio.to_thread(self._welcome_video_cache_key, path)
            failed_fid = None
            fid = self.store.kv_get(key)
            if fid:
                try:
                    await self.tg.call('sendVideo', chat_id=chat, video=fid, **common)
                    return True
                except TelegramError as exc:
                    if not self._is_stale_file_id_error(exc):
                        log.info('welcome video cached send failed (code=%s): %s', exc.code, exc)
                        return False
                    failed_fid = fid
                    log.info('welcome video cached file_id stale (%s), re-uploading: %s', key, exc)
            lock = getattr(self, '_welcome_video_lock', None)
            if lock is None:
                lock = asyncio.Lock()
                self._welcome_video_lock = lock
            fresh_fid = None
            async with lock:
                fid = self.store.kv_get(key)
                if fid and fid != failed_fid:
                    fresh_fid = fid
                else:
                    is_cloud = 'api.telegram.org' in (getattr(self.tg, 'url', '') or '').lower()
                    if is_cloud:
                        result = await self.tg.send_video_multipart(
                            chat, path, filename='instasaver_all_in_one.mp4', **common,
                        )
                    else:
                        staged = await asyncio.to_thread(self._stage_welcome_video, path, digest)
                        staged_thumb = await asyncio.to_thread(self._stage_welcome_thumb, path, digest)
                        upload_params = dict(common)
                        if staged_thumb is not None:
                            upload_params['thumbnail'] = staged_thumb.as_uri()
                        result = await self.tg.call('sendVideo', chat_id=chat, video=staged.as_uri(), **upload_params)
                    vid_fid = ((result or {}).get('video') or {}).get('file_id')
                    if vid_fid:
                        try:
                            self.store.kv_set(key, vid_fid)
                        except Exception as exc:
                            log.warning('welcome video kv_set failed: %s', exc)
                    return True
            if fresh_fid:
                await self.tg.call('sendVideo', chat_id=chat, video=fresh_fid, **common)
                return True
        except Exception as exc:
            log.warning('welcome video not sent, falling back to text: %s', exc)
            return False

    async def _send_welcome(self, chat: int) -> None:
        if await self._send_welcome_video(chat):
            return
        await self.tg.message(chat, WELCOME)

    async def send_quick_menu(self, chat, user, *, reset=False):
        tok = self.store.reset_token(user, chat) if reset else self.store.get_or_create_token(user, chat)
        setup_url = f'{self.quick_base_url}/s/{tok}'
        prefix = '<b>Личная ссылка обновлена.</b> Предыдущий ключ отозван.\n\n' if reset else ''
        text = (
            prefix
            + '<b>Быстрая отправка из меню «Поделиться»</b>\n\n'
            'Сохраняйте посты из Instagram, TikTok, YouTube и X в одно касание, не открывая Telegram:\n'
            'iPhone / iPad / Mac: официальная команда Apple (подключается без копирования ключа)\n'
            'Android: кнопка прямо в системном меню «Поделиться» (без Google Play)\n'
            'Компьютер: кнопка для панели закладок\n\n'
            'Откройте вашу личную страницу настройки в Safari (iPhone) или Chrome (Android):'
        )
        markup = {
            'inline_keyboard': [
                [{'text': '⚡ Настроить в один клик', 'url': setup_url}],
                [{'text': '🔄 Сбросить личную ссылку', 'callback_data': 'quick:reset'}],
            ]
        }
        await self.tg.message(chat, text, reply_markup=markup)

    async def enqueue_external(self, user: int, chat: int, raw_text: str, *,
                               mode: Optional[str] = None, source: str = 'quick') -> tuple[int, dict]:
        """Enqueue a URL submitted via Apple Shortcut, Android PWA Share Target, or Bookmarklet."""
        if self.allowed and user not in self.allowed:
            return 403, {'ok': False, 'message': 'Этот Instasaver доступен владельцу бота.'}
        urls = links({'text': raw_text or ''})
        if not urls:
            return 400, {'ok': False, 'message': 'Ссылка не найдена.'}
        url = urls[0]
        try:
            validate_url(url)
        except ValueError as e:
            return 400, {'ok': False, 'message': str(e)}
        clean_mode = mode if mode in MODES else None

        pending = self.store.db.execute(
            "SELECT count(*) FROM jobs WHERE user=? AND state IN ('queued','running')", (user,)
        ).fetchone()[0]
        total = self.store.db.execute(
            "SELECT count(*) FROM jobs WHERE state IN ('queued','running')"
        ).fetchone()[0]
        if pending >= 8 or total >= 40:
            return 429, {'ok': False, 'message': 'Очередь заполнена. Дождитесь текущих загрузок.'}
        recent = self.store.db.execute(
            'SELECT count(*) FROM jobs WHERE user=? AND created>?', (user, time.time() - 3600)
        ).fetchone()[0]
        if recent >= 60:
            return 429, {'ok': False, 'message': 'За час уже принято 60 ссылок. Попробуйте позже.'}

        self._ext_seq = (self._ext_seq + 1) % 1000
        ext_uid = -(int(time.time() * 1_000_000) * 1000 + self._ext_seq)
        pseudo_msg = {'chat': {'id': chat}, 'from': {'id': user}, 'message_id': 0}
        job = self.store.add(ext_uid, pseudo_msg, url, clean_mode)
        u_row = self.store.get_user(user) or {}
        self.feed.mirror_in(
            chat_id=chat, message_id=0, uid=user,
            username=u_row.get('username'), name=u_row.get('name'), url=url, via=source,
        )
        key = url_key(url)
        cached_hit = self.store.cached(key, job['mode'], user)
        if cached_hit and job['state'] == 'queued':
            self.store.execute("UPDATE jobs SET state='running', status_message=0 WHERE id=?", (job['id'],))
            ftask = asyncio.create_task(self._fast_replay(job, key, cached_hit))
            self.active[job['id']] = ftask
            log.info('Quick-Share (%s) cache fast-lane job=%s user=%s', source, job['id'], user)
            return 202, {'ok': True, 'cached': True, 'job_id': job['id'], 'message': 'Уже в кеше, летит в Telegram ✓'}

        status_msg_id = 0
        try:
            status = await self.tg.message(
                chat, '<b>Ссылка принята</b>\nСейчас скачаю и отправлю сюда.',
                reply_markup=buttons(job['id']),
            )
            status_msg_id = status['message_id']
        except TelegramError as e:
            log.warning('Quick-Share status bubble failed (%s): %s', e.code, e)
        self.store.execute('UPDATE jobs SET status_message=? WHERE id=?', (status_msg_id, job['id']))
        self._queue_event.set()
        log.info('Quick-Share (%s) queued job=%s user=%s', source, job['id'], user)
        return 202, {'ok': True, 'cached': False, 'job_id': job['id'], 'message': 'Отправлено в Instasaver ✓'}

    def _record_done(self, job, *, sent_ids: list[int], took: float, cached: bool, site: Optional[str] = None) -> None:
        try:
            via = 'quick' if not job['message'] else 'tg'
            site_name = site or _url_host(job['url'])
            u_row = self.store.touch_download(job['user'], site=site_name, mode=job['mode'], cached=cached, took=took, via=via)
            self.feed.mirror_out(
                job['user'],
                job['chat'],
                sent_ids,
                src_key=(job['chat'], job['message']) if job['message'] else None,
                info={
                    'username': u_row.get('username'),
                    'name': u_row.get('name'),
                    'total': u_row.get('downloads'),
                    'created_at': u_row.get('created_at'),
                    'source': u_row.get('source'),
                    'site': site_name,
                    'mode': MODES.get(job['mode'], job['mode']),
                    'took': took,
                    'cached': cached,
                    'via': via,
                },
            )
        except Exception as exc:
            log.warning('Stats/feed record_done failed: %s', type(exc).__name__)

    def _record_fail(self, job, reason: str) -> None:
        try:
            self.store.record_event(job['user'], 'fail', error=reason[:200])
            self.feed.mirror_fail(
                job['user'],
                src_key=(job['chat'], job['message']) if job['message'] else None,
                reason=reason,
            )
        except Exception as exc:
            log.warning('Stats/feed record_fail failed: %s', type(exc).__name__)

    async def _fast_replay(self, job, key: str, payload: dict) -> None:
        jid = job['id']
        t0 = time.monotonic()
        try:
            sent_ids = await self.replay(job, payload)
            await self.finish(job, None, 'done')
            took = time.monotonic() - t0
            self._record_done(job, sent_ids=sent_ids, took=took, cached=True, site=(payload.get('info') or {}).get('site'))
            log.info('Job %s cache fast-lane done in %.2fs', jid, took)
        except TelegramError as e:
            if e.code == 400:
                log.warning('Job %s fast-lane cache replay rejected; queueing fresh download', jid)
                self.store.forget(key, job['mode'])
                try:
                    reply_kw = (
                        {'reply_parameters': {'message_id': job['message'], 'allow_sending_without_reply': True}}
                        if job['message'] else {}
                    )
                    status = await self.tg.message(
                        job['chat'], '<b>Ссылка принята</b>\nСейчас скачаю и отправлю сюда.',
                        reply_markup=buttons(jid),
                        **reply_kw,
                    )
                    self.store.execute("UPDATE jobs SET state='queued', status_message=? WHERE id=?", (status['message_id'], jid))
                    self._queue_event.set()
                except TelegramError as e2:
                    log.warning('Job %s fast-lane fallback status failed (%s): %s', jid, e2.code, e2)
                    self.store.execute("UPDATE jobs SET state='failed', error=? WHERE id=?", (str(e2), jid))
            else:
                log.warning('Job %s fast-lane failed (%s): %s', jid, e.code, e)
                self.store.execute("UPDATE jobs SET state='failed', error=? WHERE id=?", (str(e), jid))
                self._record_fail(job, str(e))
                with contextlib.suppress(TelegramError):
                    await self.finish(job, html.escape(str(e)), 'failed')
        except asyncio.CancelledError:
            state = self.store.db.execute('SELECT state FROM jobs WHERE id=?', (jid,)).fetchone()
            if state and state[0] == 'cancelled':
                with contextlib.suppress(TelegramError):
                    await self.finish(job, 'Загрузка отменена.', 'cancelled')
            else:
                self.store.execute("UPDATE jobs SET state='queued' WHERE id=?", (jid,))
            raise
        except Exception as e:
            log.error('Job %s fast-lane unexpected failure: %s', jid, type(e).__name__)
            self.store.execute("UPDATE jobs SET state='failed', error=? WHERE id=?", (type(e).__name__, jid))
        finally:
            self.active.pop(jid, None)

    async def audio(self, job_id, user, update_id):
        source = self.store.db.execute('SELECT * FROM jobs WHERE id=? AND user=?', (job_id, user)).fetchone()
        if not source:
            return
        busy = self.store.db.execute("SELECT count(*) FROM jobs WHERE user=? AND state IN ('queued','running')", (user,)).fetchone()[0]
        if busy >= 8:
            await self.tg.message(source['chat'], 'Очередь заполнена. Дождитесь текущих загрузок.')
            return
        m = {'chat': {'id': source['chat']}, 'from': {'id': user}, 'message_id': source['message']}
        job = self.store.add(update_id, m, source['url'], 'audio')
        if not job['status_message']:
            reply_kw = (
                {'reply_parameters': {'message_id': source['message'], 'allow_sending_without_reply': True}}
                if source['message'] else {}
            )
            status = await self.tg.message(
                source['chat'], '<b>Достаю звук</b>\nСейчас пришлю mp3.',
                reply_markup=buttons(job['id']),
                **reply_kw,
            )
            self.store.execute('UPDATE jobs SET status_message=? WHERE id=?', (status['message_id'], job['id']))
        self._queue_event.set()

    async def send_subs_menu(self, chat: int, user: int, *, edit_message: Optional[int] = None) -> None:
        enabled, style = self.store.subs_config(user)
        state_lbl = '<b>включены</b> (автоматически на новые видео)' if enabled else '<b>выключены</b> (по умолчанию)'
        style_lbl = subtitles.SUB_STYLES.get(style, subtitles.SUB_STYLES['dynamic'])
        text = (
            '<b>📝 Динамические русские субтитры</b>\n\n'
            f'Авто-режим: {state_lbl}\n'
            f'Стиль: <b>{style_lbl}</b>\n\n'
            'Если видео на английском или другом языке, бот сам переведёт речь на живой русский и синхронизирует подсветку по словам.\n\n'
            'Можно оставить выключенным и добавлять субтитры кнопкой <b>«📝 Субтитры RU»</b> под любым скачанным видео, либо просто отправить видео-файл в чат.'
        )
        markup = subs_menu_markup(enabled, style)
        if edit_message:
            try:
                await self.tg.call(
                    'editMessageText', chat_id=chat, message_id=edit_message,
                    text=text, parse_mode='HTML', reply_markup=markup,
                )
                return
            except TelegramError:
                pass
        await self.tg.call('sendMessage', chat_id=chat, text=text, parse_mode='HTML', reply_markup=markup)

    def _subs_quota_exceeded(self, user: int) -> bool:
        if self._is_admin(user):
            return False
        limit = int(os.getenv('SUBS_DAILY_LIMIT', '20'))
        if limit <= 0:
            return False
        used = self.store.db.execute(
            "SELECT count(*) FROM jobs WHERE user=? AND mode LIKE 'subs:%' "
            "AND state IN ('queued','running','done','starting') AND created>=?",
            (user, time.time() - 86400),
        ).fetchone()[0]
        return used >= limit

    async def subtitle_job(self, job_id: int, user: int, update_id: int) -> None:
        source = self.store.db.execute('SELECT * FROM jobs WHERE id=? AND user=?', (job_id, user)).fetchone()
        if not source:
            return
        if is_yamusic_url(source['url']):
            await self.tg.message(source['chat'], 'В этом треке нет видео, субтитры можно добавить только к видео.')
            return
        if self._subs_quota_exceeded(user):
            await self.tg.message(source['chat'], 'Достигнут дневной лимит субтитров (20 видео в сутки). Попробуйте завтра.')
            return
        busy = self.store.db.execute("SELECT count(*) FROM jobs WHERE user=? AND state IN ('queued','running')", (user,)).fetchone()[0]
        if busy >= 8:
            await self.tg.message(source['chat'], 'Очередь заполнена. Дождитесь текущих загрузок.')
            return
        _, style = self.store.subs_config(user)
        m = {'chat': {'id': source['chat']}, 'from': {'id': user}, 'message_id': source['message']}
        job = self.store.add(update_id, m, source['url'], f'subs:{style}')
        if not job['status_message']:
            reply_kw = (
                {'reply_parameters': {'message_id': source['message'], 'allow_sending_without_reply': True}}
                if source['message'] else {}
            )
            status = await self.tg.message(
                source['chat'], '<b>📝 Делаю русские субтитры</b>\nРаспознаю речь и оформляю видео.',
                reply_markup=buttons(job['id']),
                **reply_kw,
            )
            self.store.execute('UPDATE jobs SET status_message=? WHERE id=?', (status['message_id'], job['id']))
        self._queue_event.set()

    async def _handle_direct_video(
        self, update_id: int, m: dict, user: int, chat: int,
        dv: tuple[str, int, str, int], uname: Optional[str], full_name: Optional[str],
    ) -> None:
        file_id, file_size, _, duration_s = dv
        is_cloud_api = 'api.telegram.org' in self.tg.url
        max_direct = 20 * 1024 * 1024 if is_cloud_api else MAX_BYTES
        if file_size and file_size > max_direct:
            lim_lbl = '20 МБ' if is_cloud_api else '1,95 ГБ'
            await self.tg.message(chat, f'Видео слишком большое (максимум {lim_lbl}).')
            return
        if duration_s and duration_s > subtitles.MAX_SUB_DURATION_S:
            await self.tg.message(
                chat,
                f'Для субтитров поддерживаются видео до {int(subtitles.MAX_SUB_DURATION_S // 60)} минут.',
            )
            return
        busy = self.store.db.execute("SELECT count(*) FROM jobs WHERE user=? AND state IN ('queued','running')", (user,)).fetchone()[0]
        if busy >= 8:
            await self.tg.message(chat, 'Очередь заполнена. Дождитесь текущих загрузок или нажмите /cancel.')
            return
        self.feed.mirror_in(chat_id=chat, message_id=m['message_id'], uid=user, username=uname, name=full_name)
        enabled, style = self.store.subs_config(user)
        tg_url = f'tgfile://{file_id}'
        if enabled:
            if self._subs_quota_exceeded(user):
                await self.tg.message(chat, 'Достигнут дневной лимит субтитров (20 видео в сутки). Попробуйте завтра.')
                return
            job = self.store.add(update_id, m, tg_url, f'subs:{style}')
            if not job['status_message']:
                status = await self.tg.message(
                    chat, '<b>📝 Видео принято</b>\nДобавляю динамические русские субтитры…',
                    reply_parameters={'message_id': m['message_id'], 'allow_sending_without_reply': True},
                    reply_markup=buttons(job['id']),
                )
                self.store.execute('UPDATE jobs SET status_message=? WHERE id=?', (status['message_id'], job['id']))
                self._spawn_bg(self.tg.reaction(chat, m['message_id'], '👀'))
            self._queue_event.set()
            return
        job = self.store.add(update_id, m, tg_url, f'subs:{style}')
        # Off by default: park the job until the user taps the 1-tap button
        self.store.execute("UPDATE jobs SET state='pending_subs' WHERE id=?", (job['id'],))
        style_lbl = subtitles.SUB_STYLES.get(style, subtitles.SUB_STYLES['dynamic'])
        markup = {
            'inline_keyboard': [
                [{'text': f'📝 Добавить русские субтитры ({style_lbl})', 'callback_data': f'tgsubs:{job["id"]}', 'style': 'primary'}],
                [{'text': '🎨 Выбрать стиль субтитров', 'callback_data': 'subs:menu'}],
            ]
        }
        await self.tg.call(
            'sendMessage', chat_id=chat,
            text='🎬 <b>Видео получено.</b>\nДобавить красивые динамические русские субтитры?',
            parse_mode='HTML',
            reply_parameters={'message_id': m['message_id'], 'allow_sending_without_reply': True},
            reply_markup=markup,
        )

    async def start_direct_subs_job(self, job_id: int, user: int, chat: Optional[int] = None) -> None:
        job = self.store.db.execute('SELECT * FROM jobs WHERE id=? AND user=?', (job_id, user)).fetchone()
        if not job or job['state'] != 'pending_subs':
            if chat and (not job or job['state'] not in ('queued', 'running', 'starting')):
                await self.tg.message(chat, 'Это видео устарело или уже обработано. Пришлите видео заново.')
            return
        if self._subs_quota_exceeded(user):
            await self.tg.message(job['chat'], 'Достигнут дневной лимит субтитров (20 видео в сутки). Попробуйте завтра.')
            return
        busy = self.store.db.execute("SELECT count(*) FROM jobs WHERE user=? AND state IN ('queued','running')", (user,)).fetchone()[0]
        if busy >= 8:
            await self.tg.message(job['chat'], 'Очередь заполнена. Дождитесь текущих загрузок.')
            return
        _, style = self.store.subs_config(user)
        # Claim atomically as 'starting' so neither double-taps nor workers can touch it until status_message is saved
        cur = self.store.execute(
            "UPDATE jobs SET state='starting', mode=? WHERE id=? AND user=? AND state='pending_subs'",
            (f'subs:{style}', job['id'], user),
        )
        if cur.rowcount != 1:
            return
        reply_kw = (
            {'reply_parameters': {'message_id': job['message'], 'allow_sending_without_reply': True}}
            if job['message'] else {}
        )
        try:
            status = await self.tg.message(
                job['chat'], '<b>📝 Делаю русские субтитры</b>\nРаспознаю речь и оформляю видео.',
                reply_markup=buttons(job['id']),
                **reply_kw,
            )
        except Exception:
            self.store.execute(
                "UPDATE jobs SET state='pending_subs' WHERE id=? AND state='starting'",
                (job['id'],),
            )
            raise
        self.store.execute(
            "UPDATE jobs SET state='queued', status_message=? WHERE id=? AND state='starting'",
            (status['message_id'], job['id']),
        )
        self._queue_event.set()

    async def _download_tg_file(self, file_id: str, folder: Path) -> Path:
        finfo = await self.tg.call('getFile', file_id=file_id)
        fp = str(finfo.get('file_path') or '')
        if not fp:
            raise DownloadError('Не удалось получить видео из Telegram.')
        dest = folder / 'source.mp4'
        # Local Bot API (--local) returns an absolute path inside the container (e.g. /api/<token>/videos/...)
        candidates: list[Path] = []
        raw_p = Path(fp)
        if raw_p.is_absolute():
            candidates.append(raw_p)
            api_dir = Path(os.getenv('BOT_API_DATA_DIR', str(self.root.parent / 'api')))
            if fp.startswith('/api/'):
                candidates.append(api_dir / fp[len('/api/'):])
            elif fp.startswith('/var/lib/telegram-bot-api/'):
                candidates.append(api_dir / fp[len('/var/lib/telegram-bot-api/'):])
        for cand in candidates:
            if cand.is_file() and os.access(cand, os.R_OK):
                try:
                    await asyncio.to_thread(shutil.copy2, cand, dest)
                    return dest
                except OSError:
                    pass
        if raw_p.is_absolute():
            # Local Bot API --local mode does not serve absolute paths over HTTP
            log.warning('Local Bot API file not accessible on host (candidates=%d)', len(candidates))
            raise DownloadError('Не удалось прочитать видео с сервера Telegram.')
        file_base = self.tg.url.replace('/bot', '/file/bot', 1)
        dl_url = file_base + fp.lstrip('/')
        written = 0
        try:
            async with self.tg.session.get(dl_url) as resp:
                if resp.status != 200:
                    raise DownloadError(f'Не удалось скачать видео из Telegram (HTTP {resp.status}).')
                with dest.open('wb') as fh:
                    async for chunk in resp.content.iter_chunked(256 * 1024):
                        written += len(chunk)
                        if written > MAX_BYTES:
                            raise DownloadError('Видео слишком большое (максимум 1,95 ГБ).')
                        fh.write(chunk)
        except DownloadError:
            raise
        except Exception as exc:
            log.warning('Telegram file HTTP download failed: %s', type(exc).__name__)
            raise DownloadError('Не удалось скачать видео из Telegram.') from None
        return dest

    async def cmd_music(self, chat, user, query: str) -> None:
        """`/music <запрос>`: search Yandex Music and offer tracks as buttons."""
        text = (query or '').strip()
        if len(text) < 3:
            await self.tg.message(
                chat,
                'Напиши запрос, например: <code>/music The Oceans The Storm</code>',
            )
            return
        if not os.getenv('YANDEX_MUSIC_PROXY'):
            await self.tg.message(chat, 'Поиск Яндекс Музыки ещё не настроен на сервере.')
            return
        import aiohttp
        from . import yamusic
        cookies = None
        if user == self.owner:
            p = None
            with contextlib.suppress(Exception):
                p = cookie_path('https://music.yandex.ru/', self.secrets)
            if p and p.is_file():
                cookies = p.read_text(errors='replace').strip()
        await self.tg.message(chat, f'Ищу в Яндекс Музыке: <b>{html.escape(text[:80])}</b>')
        try:
            async with aiohttp.ClientSession() as session:
                client = yamusic.YandexMusicClient(
                    session, proxy=os.getenv('YANDEX_MUSIC_PROXY') or None, cookies=cookies)
                tracks = await client.search(text)
        except aiohttp.ClientResponseError as e:
            await self.tg.message(chat, yamusic._api_error_text(e.status))
            return
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
            await self.tg.message(chat, 'Яндекс Музыка не отвечает. Попробуй позже.')
            return
        tracks = [
            t for t in tracks[:5]
            if t.get('id') and _ym_album_id(t).isdigit()
        ]
        if not tracks:
            await self.tg.message(chat, 'Ничего не нашлось. Попробуй сформулировать иначе.')
            return
        e = html.escape
        lines = []
        keyboard = []
        for i, t in enumerate(tracks, 1):
            artists = ', '.join(a.get('name') or '' for a in t.get('artists') or [] if a.get('name')) or '—'
            dur = clock((t.get('durationMs') or 0) // 1000)
            lines.append(f'{i}. <b>{e(_ym_track_title(t))}</b> — {e(artists)} · {dur}')
            keyboard.append([{'text': f'{i}. ' + _ym_track_title(t)[:38], 'callback_data': f"ym:{t['id']}:{_ym_album_id(t)}"}])
        await self.tg.message(
            chat,
            '<b>Яндекс Музыка</b>\n' + '\n'.join(lines) + '\n\nВыбери трек — пришлю mp3.',
            reply_markup={'inline_keyboard': keyboard},
        )

    async def ymusic_pick(self, user: int, chat: int, ids: str, update_id: int) -> None:
        track_id, album_id = ids.split(':', 1)
        url = f'https://music.yandex.ru/album/{album_id}/track/{track_id}'
        m = {'chat': {'id': chat}, 'from': {'id': user}, 'message_id': 0}
        job = self.store.add(update_id, m, url, 'audio')
        if not job['status_message']:
            status = await self.tg.message(
                chat, '<b>Ссылка принята</b>\nСейчас скачаю и отправлю сюда.',
                reply_markup=buttons(job['id']),
            )
            self.store.execute('UPDATE jobs SET status_message=? WHERE id=?', (status['message_id'], job['id']))
        self._queue_event.set()

    async def cancel(self, job_id, user):
        job = self.store.db.execute('SELECT * FROM jobs WHERE id=? AND user=?', (job_id, user)).fetchone()
        if not job or job['state'] not in ('queued', 'running'):
            return
        self.store.execute("UPDATE jobs SET state='cancelled' WHERE id=?", (job_id,))
        ev = self.cancel_events.get(job_id)
        if ev is not None:
            ev.set()
        if job_id in self.active:
            self.active[job_id].cancel()
        else:
            await self.finish(job, 'Загрузка отменена.', 'cancelled')

    async def progress(self, job, text, force=False):
        now = time.monotonic()
        jid = job['id']
        if not force and now - self.last_progress.get(jid, 0) < 3.5:
            return
        self.last_progress[jid] = now
        escaped = '<b>' + html.escape(text) + '</b>'
        self.progress_text[jid] = escaped
        try:
            await self.tg.draft(job['chat'], jid, escaped)
            if job['status_message']:
                await self.tg.quiet(
                    'editMessageText', chat_id=job['chat'], message_id=job['status_message'],
                    rich_message={'html': rich_html(escaped)}, reply_markup=buttons(jid),
                )
        except TelegramError:
            pass

    async def finish(self, job, text, state):
        self.store.execute('UPDATE jobs SET state=? WHERE id=?', (state, job['id']))
        if text:
            await self.tg.message(job['chat'], text)
        if job['status_message']:
            await self.tg.quiet('deleteMessage', chat_id=job['chat'], message_id=job['status_message'])
        if job['message']:
            await self.tg.reaction(job['chat'], job['message'], '👍' if state == 'done' else '🤔' if state == 'failed' else '👌')
        self.last_progress.pop(job['id'], None)
        self.progress_text.pop(job['id'], None)

    async def send_once(self, job, item, kind, path, *, ctx: Optional[_JobCtx] = None, **extra):
        if self.store.db.execute('SELECT 1 FROM sent WHERE job=? AND item=? AND kind=?', (job['id'], item, kind)).fetchone():
            if ctx is not None:
                ctx.partial = True
            else:
                self.partial = True
            return
        method, field_name = SEND[kind]
        result = await self.tg.call(
            method, chat_id=job['chat'],
            **{field_name: path.as_uri() if isinstance(path, Path) else path}, **extra,
        )
        fids = file_ids(result)
        file_id = fids[0] if fids else ''
        self.store.execute('INSERT OR REPLACE INTO sent VALUES(?,?,?,?,?)', (job['id'], item, kind, file_id, result['message_id']))
        if ctx is not None:
            ctx.sent_ids.append(result['message_id'])
        if file_id or kind == 'text':
            entry = [kind, (str(path) if kind == 'text' else file_id), {k: v for k, v in extra.items() if k in ('width', 'height', 'duration', 'supports_streaming', 'title', 'performer')}]
            if ctx is not None:
                ctx.delivery.append(entry)
            else:
                self.delivery.append(entry)

    async def send_album(self, job, index, media, *, ctx: Optional[_JobCtx] = None):
        key = f'album:{index}'
        if self.store.db.execute('SELECT 1 FROM sent WHERE job=? AND item=? AND kind=?', (job['id'], key, 'album')).fetchone():
            if ctx is not None:
                ctx.partial = True
            return
        result = await self.tg.call('sendMediaGroup', chat_id=job['chat'], media=media)
        ids = [file_ids(m)[0] if file_ids(m) else '' for m in result]
        self.store.execute('INSERT OR REPLACE INTO sent VALUES(?,?,?,?,?)', (job['id'], key, 'album', json.dumps(ids), result[0]['message_id']))
        if ctx is not None:
            ctx.sent_ids.append(result[0]['message_id'])
        if all(ids):
            entry = ['album', [{'type': m['type'], 'media': i} for m, i in zip(media, ids)], {}]
            if ctx is not None:
                ctx.delivery.append(entry)

    async def send_article(self, job, path: Path, info, *, ctx: Optional[_JobCtx] = None) -> None:
        """Deliver resolved article text as readable messages (cached via 'text' items)."""
        raw = path.read_text(encoding='utf-8', errors='replace')
        raw = re.sub(r'^#\s+[^\n]*\n+', '', raw)
        if len(raw) > 60_000:
            raw = raw[:60_000].rsplit('\n', 1)[0] + '\n\n… продолжение в исходной статье.'
        chunks = split_text(raw, 3500)
        e = html.escape
        head = f'<b><a href="{e(str(job["url"]), quote=True)}">{e((info.get("title") or "Статья")[:200], quote=False)}</a></b>'
        meta_bits = ' · '.join(x for x in (
            (info.get('creator') or '')[:60],
            (info.get('date') or '')[:20],
        ) if x)
        if meta_bits:
            head += f'\n{e(meta_bits, quote=False)}'
        first = (head + '\n\n' + chunks[0])[:4090]
        parts = [first] + chunks[1:]
        for i, part in enumerate(parts):
            await self.send_once(
                job, f'article:{i}', 'text', part, ctx=ctx,
                parse_mode='HTML', link_preview_options={'is_disabled': True},
            )

    async def send_text(self, job, key, text, *, ctx: Optional[_JobCtx] = None, **extra):
        if self.store.db.execute('SELECT 1 FROM sent WHERE job=? AND item=? AND kind=?', (job['id'], key, 'text')).fetchone():
            if ctx is not None:
                ctx.partial = True
            return
        result = await self.tg.call(
            'sendMessage', chat_id=job['chat'], text=text, parse_mode='HTML',
            link_preview_options={'is_disabled': True}, **extra,
        )
        self.store.execute('INSERT OR REPLACE INTO sent VALUES(?,?,?,?,?)', (job['id'], key, 'text', '', result['message_id']))

    async def send_card(self, job, info, parts, *, ctx: Optional[_JobCtx] = None, show_audio: bool = True):
        for i, part in enumerate(parts):
            await self.send_text(
                job, 'card' if i == 0 else f'caption:{i}', part, ctx=ctx,
                **({'reply_markup': card_buttons(job, info, show_audio=show_audio)} if i == 0 else {}),
            )

    async def replay(self, job, payload) -> list[int]:
        """Resend a cached delivery by file_id: instant, no download."""
        sent_ids: list[int] = []
        for kind, ref, extra in payload['items']:
            if kind == 'album':
                res = await self.tg.call('sendMediaGroup', chat_id=job['chat'], media=ref)
                if isinstance(res, list) and res and isinstance(res[0], dict) and res[0].get('message_id'):
                    sent_ids.append(res[0]['message_id'])
            else:
                method, field_name = SEND[kind]
                res = await self.tg.call(method, chat_id=job['chat'], **{field_name: ref}, **extra)
                if isinstance(res, dict) and res.get('message_id'):
                    sent_ids.append(res['message_id'])
        info = payload['info']
        show_audio = not all(k == 'text' for k, _, _ in payload['items'])
        for i, part in enumerate(payload['card']):
            await self.tg.call(
                'sendMessage', chat_id=job['chat'], text=part, parse_mode='HTML',
                link_preview_options={'is_disabled': True},
                **({'reply_markup': card_buttons(job, info, show_audio=show_audio)} if i == 0 else {}),
            )
        return sent_ids

    async def heartbeat(self, job, phase):
        tick = 0
        while True:
            if tick % 3 == 0 and job['id'] in self.progress_text:
                with contextlib.suppress(TelegramError):
                    await self.tg.draft(job['chat'], job['id'], self.progress_text[job['id']])
            tick += 1
            await self.tg.quiet(
                'sendChatAction', chat_id=job['chat'],
                action='upload_document' if phase[0] == 'upload' else 'upload_video',
            )
            await asyncio.sleep(4)

    async def download(self, job, folder: Path, cancel_event: asyncio.Event) -> FetchResult:
        manifest = folder / 'manifest.json'
        if manifest.is_file():
            data = json.loads(manifest.read_text())
            files = [folder / n for n in data['files']]
            if all(f.is_file() for f in files):
                thumb = Path(data['thumb']) if data.get('thumb') and Path(data['thumb']).is_file() else None
                return FetchResult(
                    files=files, engine=data.get('engine', 'resume'), private=bool(data.get('private')),
                    resolved_url=data.get('resolved_url', job['url']), thumb_path=thumb,
                )
            manifest.unlink()

        # Owner gets full cookie access (including private/protected posts).
        # Other users get public-only cookie fallback strictly limited to guarded sites
        # (currently X/Twitter 18+ age-gated posts where `protected is False` is enforced fail-closed).
        is_owner = job['user'] == self.owner
        if is_owner:
            resolver = lambda u: cookie_path(u, self.secrets)
        else:
            raw_pub = os.getenv('PUBLIC_COOKIE_SITES', 'twitter').strip()
            safe_public_sites = frozenset({'twitter'})
            pub_sites = frozenset(s.strip().lower() for s in raw_pub.split(',') if s.strip()) & safe_public_sites
            resolver = (lambda u: cookie_path(u, self.secrets, allowed_sites=pub_sites)) if pub_sites else None
        res = await fetch_media_turbo(
            job['url'], folder, self.proxy, lambda s: self.progress(job, s),
            pool=self.pool, cookie_resolver=resolver, cancel_event=cancel_event,
            allow_protected=is_owner,
        )
        res.files = rename_files(res.files, nice_name(post_info(folder, res.resolved_url or job['url'])))
        manifest.write_text(json.dumps({
            'files': [f.name for f in res.files],
            'private': res.private,
            'engine': res.engine,
            'resolved_url': res.resolved_url,
            'thumb': str(res.thumb_path) if res.thumb_path else '',
        }))
        return res

    async def process(self, job):
        jid = job['id']
        t_job = time.monotonic()
        folder = self.root / 'downloads' / str(jid)
        folder.mkdir(parents=True, exist_ok=True)
        phase = ['download']
        pulse = asyncio.create_task(self.heartbeat(job, phase))
        cancel_ev = asyncio.Event()
        self.cancel_events[jid] = cancel_ev
        ctx = _JobCtx()
        key = url_key(job['url'])
        dedup_key = (key, job['mode'])
        owner_event: Optional[asyncio.Event] = None

        try:
            # In-flight coalescing: wait while identical (url_key, mode) is already downloading
            while (existing := self._inflight.get(dedup_key)) is not None:
                await existing.wait()

            is_tgfile = str(job['url']).startswith('tgfile://')
            hit = (
                None
                if (is_tgfile or self.store.db.execute('SELECT 1 FROM sent WHERE job=?', (jid,)).fetchone())
                else self.store.cached(key, job['mode'], job['user'])
            )
            if hit:
                try:
                    phase[0] = 'upload'
                    await self.progress(job, 'Уже скачивал это. Отправляю сразу…', True)
                    sent_ids = await self.replay(job, hit)
                    await self.finish(job, None, 'done')
                    took = time.monotonic() - t_job
                    self._record_done(job, sent_ids=sent_ids, took=took, cached=True, site=(hit.get('info') or {}).get('site'))
                    log.info('Job %s cache replay done in %.2fs', jid, took)
                    return
                except TelegramError as e:
                    if e.code != 400:
                        raise
                    log.warning('Job %s cache replay rejected; downloading again', jid)
                    self.store.forget(key, job['mode'])

            if dedup_key not in self._inflight:
                owner_event = asyncio.Event()
                self._inflight[dedup_key] = owner_event

            if shutil.disk_usage(self.root).free < 6_000_000_000:
                raise DownloadError('На сервере временно недостаточно места. Попробуйте позже.')

            # Direct Telegram video -> dynamic Russian subtitles
            if str(job['url']).startswith('tgfile://'):
                style = str(job['mode']).split(':', 1)[1] if ':' in str(job['mode']) else 'dynamic'
                await self.progress(job, 'Загружаю видео…', True)
                src_video = await self._download_tg_file(str(job['url'])[len('tgfile://'):], folder)
                out_mp4, s_meta = await subtitles.add_russian_subtitles(
                    src_video, folder, style=style,
                    progress_cb=lambda msg: self.progress(job, msg, True),
                    cancel_event=cancel_ev,
                )
                thumb = await _make_thumb(out_mp4, folder / 'thumb.jpg')
                phase[0] = 'upload'
                await self.progress(job, 'Отправляю видео с субтитрами…', True)
                await self.send_once(
                    job, out_mp4.name, 'video', out_mp4, ctx=ctx, supports_streaming=True,
                    width=s_meta['width'], height=s_meta['height'], duration=s_meta['duration'],
                    **({'thumbnail': thumb.as_uri()} if thumb else {}),
                )
                await self.finish(job, None, 'done')
                took = time.monotonic() - t_job
                self._record_done(job, sent_ids=ctx.sent_ids, took=took, cached=False, site='tg_video')
                log.info('Job %s direct subs(%s) done phrases=%d total=%.2fs', jid, style, s_meta['phrases'], took)
                shutil.rmtree(folder, ignore_errors=True)
                return

            await self.progress(job, 'Открываю ссылку…', True)
            res = await self.download(job, folder, cancel_ev)
            files = res.files
            private = res.private
            resolved_key = url_key(res.resolved_url) if res.resolved_url else key

            info = post_info(folder, res.resolved_url or job['url'])
            stem = nice_name(info)
            post_caption = info['description'] or instagram_caption(folder, res.resolved_url or job['url'])

            phase[0] = 'upload'
            t_prep = time.monotonic()
            prep_s = 0.0
            t_upload = 0.0

            if res.engine == 'paywall':
                # Article text: deliver as readable messages instead of a file
                await self.progress(job, 'Отправляю текст статьи…', True)
                await self.send_article(job, files[0], info, ctx=ctx)
                parts = card_parts(info, '', job['url'])
                await self.send_card(job, info, parts, ctx=ctx, show_audio=False)
                upload_s = time.monotonic() - t_prep
                if not ctx.partial and ctx.delivery:
                    payload = {'items': ctx.delivery, 'card': parts, 'info': info}
                    self.store.remember(key, job['mode'], job['user'], private, payload)
                    if resolved_key and resolved_key != key:
                        self.store.remember(resolved_key, job['mode'], job['user'], private, payload)
                await self.finish(job, None, 'done')
                took = time.monotonic() - t_job
                self._record_done(job, sent_ids=ctx.sent_ids, took=took, cached=False, site=info.get('site'))
                log.info('Job %s done engine=paywall chars=%d total=%.2fs', jid, len(files[0].read_bytes()), took)
                shutil.rmtree(folder, ignore_errors=True)
                return

            if job['mode'] == 'audio':
                sources = [f for f in files if f.suffix.lower() not in IMAGES]
                if not sources:
                    raise DownloadError('В этой публикации только фото, звука нет.')
                if len(sources) == 1:
                    source = sources[0]
                    if source.suffix.lower() in ('.mp3', '.flac', '.m4a', '.ogg', '.opus', '.wav'):
                        track = source
                    else:
                        await self.progress(job, 'Вытаскиваю звук…', True)
                        track = await extract_audio(source, folder, stem, info)
                    prep_s = time.monotonic() - t_prep
                    t_upload = time.monotonic()
                    await self.progress(job, 'Отправляю звук…', True)
                    await self.send_once(
                        job, track.name, 'audio', track, ctx=ctx,
                        title=(info['track'] or info['title'] or stem)[:64],
                        performer=(info['artist'] or info['name'] or info['creator'] or '')[:64],
                        **({'duration': info['duration']} if info['duration'] else {}),
                    )
                else:
                    prep_s = time.monotonic() - t_prep
                    t_upload = time.monotonic()
                    await self.progress(job, f'Отправляю {len(sources)} треков…', True)
                    for f in sources:
                        t_name, _, t_artist = f.stem.partition(' - ')
                        await self.send_once(
                            job, f.name, 'audio', f, ctx=ctx,
                            title=(t_name or stem)[:64],
                            performer=(t_artist or info['artist'] or info['creator'] or '')[:64],
                        )
            elif str(job['mode']).startswith('subs:'):
                style = str(job['mode']).split(':', 1)[1] or 'dynamic'
                video_src = next((f for f in files if f.suffix.lower() not in IMAGES), None)
                if not video_src:
                    raise DownloadError('В этой публикации только фото: субтитры можно добавить только к видео.')
                out_mp4, s_meta = await subtitles.add_russian_subtitles(
                    video_src, folder, style=style,
                    progress_cb=lambda msg: self.progress(job, msg, True),
                    cancel_event=cancel_ev,
                )
                thumb = await _make_thumb(out_mp4, folder / 'thumb.jpg')
                prep_s = time.monotonic() - t_prep
                t_upload = time.monotonic()
                await self.progress(job, 'Отправляю видео с субтитрами…', True)
                await self.send_once(
                    job, out_mp4.name, 'video', out_mp4, ctx=ctx, supports_streaming=True,
                    width=s_meta['width'], height=s_meta['height'], duration=s_meta['duration'],
                    **({'thumbnail': thumb.as_uri()} if thumb else {}),
                )
            elif job['mode'] == 'zip' or (job['mode'] == 'document' and len(files) > 1):
                await self.progress(job, 'Собираю ZIP…', True)
                archive = folder / (stem + '.zip')

                def pack():
                    with zipfile.ZipFile(archive, 'w', compression=zipfile.ZIP_STORED) as z:
                        for f in files:
                            z.write(f, f.name)
                        if post_caption:
                            z.writestr('caption.txt', caption_text(info, post_caption, job['url']))

                await asyncio.to_thread(pack)
                prep_s = time.monotonic() - t_prep
                if archive.stat().st_size > MAX_BYTES:
                    raise DownloadError('Архив больше 1,95 ГБ. Выберите «Оригинал» и отправьте отдельную ссылку.')
                t_upload = time.monotonic()
                await self.progress(job, 'Отправляю архив…', True)
                await self.send_once(job, 'archive', 'document', archive, ctx=ctx, disable_content_type_detection=True)
            elif job['mode'] == 'video' and len(files) > 1:
                await self.progress(job, 'Собираю альбом…', True)

                async def prep_slide(f: Path):
                    if f.suffix.lower() in IMAGES and f.stat().st_size < 10_000_000 and f.suffix.lower() != '.gif':
                        return ('media', {'type': 'photo', 'media': f.as_uri()})
                    if f.suffix.lower() in IMAGES:
                        return ('loose', f)
                    async with self._prep_sem:
                        video, vinfo, _ = await playback(f, folder, f.stem)
                    if video:
                        return ('media', {
                            'type': 'video', 'media': video.as_uri(), 'supports_streaming': True,
                            'width': vinfo['width'], 'height': vinfo['height'], 'duration': vinfo['duration'],
                        })
                    return ('loose', f)

                slide_tasks = [asyncio.create_task(prep_slide(f)) for f in files]
                try:
                    prepared = await asyncio.gather(*slide_tasks)
                except BaseException:
                    for st in slide_tasks:
                        if not st.done():
                            st.cancel()
                    await asyncio.gather(*slide_tasks, return_exceptions=True)
                    raise
                media = [item for kind, item in prepared if kind == 'media']
                loose = [item for kind, item in prepared if kind == 'loose']
                prep_s = time.monotonic() - t_prep
                t_upload = time.monotonic()
                await self.progress(job, 'Отправляю альбом…', True)
                for index in range(0, len(media), 10):
                    chunk = media[index:index + 10]
                    if len(chunk) == 1:
                        m_item = chunk[0]
                        await self.send_once(
                            job, f'single:{index}', m_item['type'], m_item['media'], ctx=ctx,
                            **{k: v for k, v in m_item.items() if k not in ('type', 'media')},
                        )
                    else:
                        await self.send_album(job, index, chunk, ctx=ctx)
                for f in loose:
                    await self.send_once(job, f.name, 'document', f, ctx=ctx, disable_content_type_detection=True)
            else:
                f = files[0]
                if job['mode'] == 'video':
                    await self.progress(job, 'Готовлю видео для просмотра…', True)
                    is_photo = f.suffix.lower() in IMAGES
                    if is_photo and f.stat().st_size < 10_000_000:
                        prep_s = time.monotonic() - t_prep
                        t_upload = time.monotonic()
                        try:
                            await self.send_once(job, f.name, 'photo', f, ctx=ctx)
                        except TelegramError as e:
                            if e.code != 400:
                                raise
                    video, vinfo, thumb = (None, None, None) if is_photo else await playback(
                        f, folder, f.stem, prefetched_thumb=res.thumb_path,
                    )
                    if not is_photo:
                        prep_s = time.monotonic() - t_prep
                        t_upload = time.monotonic()
                    if video:
                        await self.progress(job, 'Отправляю видео…', True)
                        try:
                            await self.send_once(
                                job, f.name, 'video', video, ctx=ctx, supports_streaming=True,
                                width=vinfo['width'], height=vinfo['height'], duration=vinfo['duration'],
                                **({'thumbnail': thumb.as_uri()} if thumb else {}),
                            )
                        except TelegramError as e:
                            if e.code != 400:
                                raise
                            log.warning('Video rejected; delivering original as document')
                else:
                    t_upload = time.monotonic()
                await self.progress(job, 'Отправляю оригинал…', True)
                await self.send_once(job, f.name, 'document', f, ctx=ctx, disable_content_type_detection=True)

            parts = card_parts(info, post_caption, job['url'])
            await self.send_card(job, info, parts, ctx=ctx)
            upload_s = time.monotonic() - t_upload if t_upload else 0.0

            if not ctx.partial and ctx.delivery:
                payload = {'items': ctx.delivery, 'card': parts, 'info': info}
                self.store.remember(key, job['mode'], job['user'], private, payload)
                if resolved_key and resolved_key != key:
                    self.store.remember(resolved_key, job['mode'], job['user'], private, payload)

            await self.finish(job, None, 'done')
            took = time.monotonic() - t_job
            self._record_done(job, sent_ids=ctx.sent_ids, took=took, cached=False, site=info.get('site'))
            log.info(
                'Job %s done engine=%s files=%d extract=%.2fs dl=%.2fs prep=%.2fs upload=%.2fs total=%.2fs',
                jid, res.engine, len(files), res.extract_s, res.download_s, prep_s, upload_s, took,
            )
            shutil.rmtree(folder, ignore_errors=True)
        except asyncio.CancelledError:
            cancel_ev.set()
            state = self.store.db.execute('SELECT state FROM jobs WHERE id=?', (jid,)).fetchone()[0]
            if state == 'cancelled':
                with contextlib.suppress(TelegramError):
                    await self.finish(job, 'Загрузка отменена.', 'cancelled')
                shutil.rmtree(folder, ignore_errors=True)
            else:
                self.store.execute("UPDATE jobs SET state='queued' WHERE id=?", (jid,))
            raise
        except (DownloadError, TelegramError, asyncio.TimeoutError) as e:
            text = str(e) if not isinstance(e, asyncio.TimeoutError) else 'Загрузка заняла слишком много времени. Попробуйте ещё раз.'
            log.warning('Job %s failed (%s) in %.2fs: %s', jid, type(e).__name__, time.monotonic() - t_job, text)
            self.store.execute('UPDATE jobs SET error=? WHERE id=?', (text, jid))
            self._record_fail(job, text)
            with contextlib.suppress(TelegramError):
                await self.finish(job, html.escape(text), 'failed')
            self.store.execute("UPDATE jobs SET state='failed' WHERE id=?", (jid,))
            shutil.rmtree(folder, ignore_errors=True)
        except Exception as e:
            log.exception('Job %s unexpected failure: %s', jid, type(e).__name__)
            self.store.execute('UPDATE jobs SET error=? WHERE id=?', (type(e).__name__, jid))
            self.store.execute("UPDATE jobs SET state='failed' WHERE id=?", (jid,))
            self._record_fail(job, type(e).__name__)
            with contextlib.suppress(TelegramError):
                await self.finish(job, 'Не удалось завершить загрузку. Попробуйте ещё раз.', 'failed')
            shutil.rmtree(folder, ignore_errors=True)
        finally:
            self.cancel_events.pop(jid, None)
            if owner_event is not None:
                if self._inflight.get(dedup_key) is owner_event:
                    self._inflight.pop(dedup_key, None)
                owner_event.set()
                self._queue_event.set()
            state = self.store.db.execute('SELECT state FROM jobs WHERE id=?', (jid,)).fetchone()
            if state and state[0] in ('done', 'failed', 'cancelled'):
                shutil.rmtree(folder, ignore_errors=True)
            pulse.cancel()
            await asyncio.gather(pulse, return_exceptions=True)

    def _claim_next_job(self):
        rows = self.store.db.execute(
            "SELECT * FROM jobs WHERE state='queued' AND status_message IS NOT NULL ORDER BY id LIMIT 20"
        ).fetchall()
        for job in rows:
            # Do not burn a worker slot on a duplicate URL whose identical download is already running
            if (url_key(job['url']), job['mode']) in self._inflight:
                continue
            self.store.execute("UPDATE jobs SET state='running' WHERE id=?", (job['id'],))
            return job
        return None

    async def worker(self, worker_id: int = 0):
        while not self.stop.is_set():
            job = self._claim_next_job()
            if not job:
                self._queue_event.clear()
                # Re-check after clear to close wakeup race
                job = self._claim_next_job()
                if not job:
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(self._queue_event.wait(), timeout=2.0)
                    continue
            # Wake sibling workers immediately if more jobs remain queued
            self._queue_event.set()
            task = asyncio.create_task(self.process(job))
            self.active[job['id']] = task
            try:
                await task
            except asyncio.CancelledError:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                if self.stop.is_set():
                    raise
            except Exception:
                log.exception('Worker %d caught unexpected failure on job %s', worker_id, job['id'])
            finally:
                self.active.pop(job['id'], None)

    async def dispatch(self):
        while not self.stop.is_set():
            rows = self.store.pending()
            if not rows:
                self._inbox_event.clear()
                rows = self.store.pending()
                if not rows:
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(self._inbox_event.wait(), timeout=1.0)
                    continue
            for row in rows:
                try:
                    await self.handle(json.loads(row['body']))
                except TelegramError as e:
                    log.warning('Update %s Telegram failure %s', row['id'], e.code)
                    if e.code in (429, 503):
                        await asyncio.sleep(3)
                        break
                except Exception as e:
                    log.error('Update %s failed: %s', row['id'], type(e).__name__)
                self.store.execute('UPDATE inbox SET done=1,body=? WHERE id=?', ('{}', row['id']))

    async def janitor(self):
        while not self.stop.is_set():
            try:
                count = cleanup_jobs(self.store, self.root, self.active)
                if count:
                    log.info('Removed %s orphan job folders', count)
            except OSError as e:
                log.warning('Cleanup will retry: %s', type(e).__name__)
            await asyncio.sleep(300)

    async def poll(self):
        while not self.stop.is_set():
            try:
                updates = await self.tg.call(
                    'getUpdates', offset=self.store.offset(), timeout=30,
                    allowed_updates=['message', 'callback_query', 'stopped_message_generation'],
                )
                if updates:
                    self.store.ingest(updates)
                    self._inbox_event.set()
                (self.root / 'healthy').touch()
            except TelegramError as e:
                log.warning('Polling failure %s', e.code)
                await asyncio.sleep(5)

    async def run(self):
        self.proxy_server, self.proxy = await start_proxy()
        self.pool = HttpPool(self.proxy)
        me = await self.tg.call('getMe')
        self._bot_username = me.get('username', '')
        log.info('Started @%s (workers=%d)', me['username'], self.max_workers)
        await self.tg.call('deleteWebhook', drop_pending_updates=False)
        await self.tg.call('setMyCommands', commands=[{'command': c, 'description': d} for c, d in [
            ('start', 'Скачать по ссылке'),
            ('subs', 'Русские субтитры к видео'),
            ('quick', 'Кнопка «Поделиться» (iPhone / Android)'),
            ('music', 'Найти трек в Яндекс Музыке'),
            ('settings', 'Видео, оригинал, ZIP или звук'),
            ('status', 'Мои загрузки'),
            ('cancel', 'Отменить загрузки'),
            ('help', 'Как пользоваться'),
        ]])
        if self.quick_port > 0:
            qs = QuickServer(
                self, host=self.quick_host, port=self.quick_port,
                base_url=self.quick_base_url, bot_username=me['username'],
            )
            try:
                await qs.start()
                self.quick_server = qs
            except OSError as e:
                log.error('Quick-Share server failed to bind %s:%d (%s); continuing without it', self.quick_host, self.quick_port, e)
                self.quick_server = None
        for sig in (signal.SIGTERM, signal.SIGINT):
            asyncio.get_running_loop().add_signal_handler(sig, self.stop.set)
        self._inbox_event.set()
        self._queue_event.set()
        tasks = [
            *(asyncio.create_task(self.worker(i)) for i in range(self.max_workers)),
            asyncio.create_task(self.dispatch()),
            asyncio.create_task(self.poll()),
            asyncio.create_task(self.janitor()),
            asyncio.create_task(self.feed.run(self.stop)),
        ]
        stop_task = asyncio.create_task(self.stop.wait())
        done, _ = await asyncio.wait([*tasks, stop_task], return_when=asyncio.FIRST_COMPLETED)
        self.stop.set()
        if self.quick_server is not None:
            await self.quick_server.close()
            self.quick_server = None
        for t in tasks:
            t.cancel()
        for t in list(self.active.values()):
            t.cancel()
        for t in list(self._bg_tasks):
            t.cancel()
        stop_task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        if self.active:
            await asyncio.gather(*list(self.active.values()), return_exceptions=True)
        if self._bg_tasks:
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)
        shutdown_executors()
        if self.pool is not None:
            await self.pool.close()
        self.proxy_server.close()
        await self.proxy_server.wait_closed()
        await self.tg.close()
        for result in results:
            if isinstance(result, Exception):
                raise result


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')

    async def serve():
        await App().run()

    asyncio.run(serve())


if __name__ == '__main__':
    main()
