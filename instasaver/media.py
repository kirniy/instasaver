"""High-speed media extraction, parallel downloading, zero-copy MP4 playback prep,
metadata normalization, and audio extraction for Instasaver."""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import re
import shutil
import signal
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable, Optional
from urllib.parse import urlsplit

from .extractors import (
    COOKIE_HEALTH,
    IG_MIRROR_EXTRACTORS,
    ExtractedPost,
    MediaItem,
    TwitterAccessError,
    extract_instagram,
    extract_threads,
    extract_tiktok_tikwm,
    extract_twitter,
    extract_twitter_graphql,
    ig_direct_in_cooldown,
    is_short_or_share_url,
    normalize_social_url,
    parse_instagram_shortcode,
    resolve_instagram_share_via_mirrors,
    trip_ig_direct_cooldown,
)
from .fast_dl import MAX_BYTES, download_many_fast, download_url_fast, fetch_thumbnail_fast
from .mp4fast import fast_probe_mp4
from .net import HttpPool, validate_url
from .yamusic import is_yamusic_host
from . import paywall

log = logging.getLogger('instasaver.media')

SAFE_FORMATS = 'mov,matroska,webm,avi,mp3,wav,aac,flac,ogg,image2,jpeg_pipe,png_pipe,webp_pipe,gif'
_DIRECT_SUFFIXES = (
    '.mp4', '.mov', '.webm', '.mp3', '.m4a', '.wav', '.jpg', '.jpeg', '.png',
    '.gif', '.webp', '.pdf', '.zip',
)
_GALLERY_SITES = (
    'instagram.com', 'pinterest.com', 'reddit.com', 'x.com', 'twitter.com',
    'threads.net', 'threads.com', 'tumblr.com', 'pixiv.net', 'imgur.com',
    'flickr.com', 'deviantart.com', 'bsky.app', 'tiktok.com',
)
_AUTH_ERROR_MARKERS = (
    '401', 'unauthorized', 'login', 'sign in', 'cookies', 'authentication',
    'not logged in', 'checkpoint', 'challenge', 'confirm you',
)
_YTDLP_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix='ytdlp-inproc')
_TRANSCODE_SEMS: dict[int, asyncio.Semaphore] = {}
_COOKIE_ATTRS = {
    'domain', 'path', 'expires', 'max-age', 'secure', 'httponly', 'samesite',
    'version', 'comment', 'priority', 'partitioned',
}


def shutdown_executors() -> None:
    """Release yt-dlp worker threads promptly on SIGTERM without blocking shutdown."""
    _YTDLP_POOL.shutdown(wait=False, cancel_futures=True)


def _get_transcode_sem() -> asyncio.Semaphore:
    loop_id = id(asyncio.get_running_loop())
    sem = _TRANSCODE_SEMS.get(loop_id)
    if sem is None:
        if len(_TRANSCODE_SEMS) > 8:
            _TRANSCODE_SEMS.clear()
        sem = asyncio.Semaphore(2)
        _TRANSCODE_SEMS[loop_id] = sem
    return sem


async def _gather_cancel(*coros):
    """Run coroutines concurrently and cancel+await ALL siblings on any error."""
    tasks = [asyncio.create_task(c) for c in coros]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for t in tasks:
            if not t.done():
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


def _strip_auth_headers(headers: Optional[dict[str, str]]) -> dict[str, str]:
    if not headers:
        return {}
    return {k: v for k, v in headers.items() if k.lower() not in ('cookie', 'authorization')}


def _ytdlp_cookie_header(raw_cookies: str, target_url: str) -> str:
    """Convert yt-dlp's Set-Cookie-formatted `cookies` string into a valid HTTP `Cookie:`
    header (name=value pairs only), scoping Domain= per cookie even when joined on one line."""
    if not raw_cookies or not isinstance(raw_cookies, str):
        return ''
    target_host = (urlsplit(target_url).hostname or '').lower()
    pairs: list[str] = []

    def _flush(nv: Optional[str], dom: str) -> None:
        if not nv:
            return
        if dom and target_host and not (target_host == dom or target_host.endswith('.' + dom)):
            return
        pairs.append(nv)

    for line in re.split(r'\r?\n', raw_cookies):
        cur_nv: Optional[str] = None
        cur_dom = ''
        for part in (p.strip() for p in line.split(';') if p.strip()):
            if '=' not in part:
                continue
            k, v = part.split('=', 1)
            kl = k.strip().lower()
            if kl == 'domain':
                cur_dom = v.strip().lower().lstrip('.')
            elif kl in _COOKIE_ATTRS:
                continue
            else:
                _flush(cur_nv, cur_dom)
                cur_nv = f'{k.strip()}={v.strip()}'
                cur_dom = ''
        _flush(cur_nv, cur_dom)
    return '; '.join(dict.fromkeys(pairs))


class DownloadError(Exception):
    def __init__(self, message: str, *, reason: str = 'generic', stage: str = '') -> None:
        super().__init__(message)
        self.reason = reason
        self.stage = stage


class _YtdlpCancelled(Exception):
    pass


class _YdlHandle:
    """Thread-safe single-owner wrapper ensuring YoutubeDL is closed exactly once
    on a worker thread (never blocking the asyncio loop and never leaked)."""

    def __init__(self, ydl) -> None:
        self._ydl = ydl
        self._lock = threading.Lock()
        self._closed = False
        self._in_use = False

    def acquire_for_download(self):
        with self._lock:
            if self._closed or self._in_use or self._ydl is None:
                return None
            self._in_use = True
            return self._ydl

    def finish_download_and_close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._in_use = False
            ydl, self._ydl = self._ydl, None
        self._close_ydl(ydl)

    def close_if_idle(self) -> None:
        with self._lock:
            if self._closed or self._in_use:
                return
            self._closed = True
            ydl, self._ydl = self._ydl, None
        self._close_ydl(ydl)

    @staticmethod
    def _close_ydl(ydl) -> None:
        if ydl is None:
            return
        try:
            ydl.close()
        except Exception as exc:
            log.debug('YoutubeDL.close() failed (%s)', type(exc).__name__)


@dataclass
class FetchResult:
    files: list[Path]
    engine: str = 'ytdlp'
    private: bool = False
    resolved_url: str = ''
    extract_s: float = 0.0
    download_s: float = 0.0
    thumb_path: Optional[Path] = None


def _allow_hevc_preview() -> bool:
    return os.getenv('PREVIEW_ALLOW_HEVC', '1').strip().lower() not in ('0', 'false', 'no', 'off')


async def run_process(args, cwd=None, timeout=1500, on_line=None, max_disk=None):
    proc = await asyncio.create_subprocess_exec(
        *args, cwd=cwd, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT, start_new_session=True, limit=1024 * 1024,
    )
    output = []

    async def read():
        async for raw in proc.stdout:
            line = raw.decode(errors='replace').strip()
            output.append(line)
            if len(output) > 400:
                del output[:100]
            if max_disk and cwd and sum(p.stat().st_size for p in Path(cwd).glob('*') if p.is_file()) > max_disk:
                raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.')
            if on_line:
                await on_line(line)
        await proc.wait()

    async def supervise():
        async def guard():
            while True:
                await asyncio.sleep(1)
                if max_disk and cwd and sum(p.stat().st_size for p in Path(cwd).glob('**/*') if p.is_file()) > max_disk:
                    raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.')

        tasks = [asyncio.create_task(read()), asyncio.create_task(guard())]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                await task
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    try:
        await asyncio.wait_for(supervise(), timeout)
    except BaseException:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGTERM)
            try:
                await asyncio.wait_for(proc.wait(), 5)
            except asyncio.TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)
                await proc.wait()
        raise
    return proc.returncode, '\n'.join(output)


def classify_error(raw: str) -> tuple[str, str]:
    s = (raw or '').lower()
    if 'this post may not be comfortable for some audiences' in s:
        return (
            'age_restricted',
            'TikTok ограничил доступ к этой публикации по возрасту. Владельцу бота нужно обновить cookies авторизованного аккаунта TikTok.',
        )
    if 'suspended' in s:
        return ('suspended', 'Аккаунт автора заблокирован, публикация недоступна.')
    if 'bouncedeleted' in s:
        return ('deleted', 'Публикация удалена автором или площадкой.')
    if any(x in s for x in ('429', 'rate-limit', 'too many')):
        return ('rate_limit', 'Площадка временно ограничила скачивания. Попробуйте через несколько минут.')
    if any(x in s for x in ('sign in', 'login', 'cookies', 'authentication', 'confirm you’re not', "confirm you're not")):
        return ('auth', 'Площадка запросила вход или проверку аккаунта. Попробуйте позже или пришлите другую публичную ссылку.')
    if any(x in s for x in ('private', 'not available', 'unavailable', 'removed', '404')):
        return ('unavailable', 'Материал удалён, закрыт или недоступен в регионе сервера.')
    if 'unsupported url' in s:
        return ('unsupported', 'Этот сайт пока не поддерживается. Пришлите прямую ссылку на видео или публикацию.')
    if 'maximum' in s or 'larger than max' in s or 'file_too_large' in s:
        return ('too_large', 'Файл слишком большой. Максимум 1,95 ГБ.')
    return ('generic', 'Не получилось скачать материал с этой площадки. Проверьте ссылку и попробуйте ещё раз.')


def friendly_error(raw: str) -> str:
    return classify_error(raw)[1]


def _is_auth_failure(raw: str, *, is_twitter: bool = False) -> bool:
    s = (raw or '').lower()
    if is_twitter and ('not authorized' in s or 'protected' in s):
        return False
    return any(k in s for k in _AUTH_ERROR_MARKERS)


def cookie_path(
    url: str,
    secrets: str | Path,
    *,
    allowed_sites: Optional[set[str] | frozenset[str] | tuple[str, ...]] = None,
) -> Optional[Path]:
    host = (urlsplit(url).hostname or '').lower()
    for site, domains in {
        'youtube': ('youtube.com', 'youtu.be'),
        'instagram': ('instagram.com', 'instagr.am'),
        'tiktok': ('tiktok.com',),
        'twitter': ('x.com', 'twitter.com'),
        'yandex': ('yandex.ru', 'yandex.com', 'yandex.by', 'yandex.net'),
    }.items():
        if allowed_sites is not None and site not in allowed_sites:
            continue
        if any(host == d or host.endswith('.' + d) for d in domains):
            p = Path(secrets) / (site + '.txt')
            if p.is_file():
                return p
    return None


async def _mux_av(video_path: Path, audio_path: Path, out_path: Path, folder: Path) -> Path:
    code, raw = await run_process(
        [
            'ffmpeg', '-nostdin', '-v', 'error', '-y',
            '-protocol_whitelist', 'file,pipe', '-format_whitelist', SAFE_FORMATS,
            '-i', str(video_path), '-i', str(audio_path),
            '-map', '0:v:0', '-map', '1:a:0',
            '-c', 'copy', '-movflags', '+faststart', str(out_path),
        ],
        cwd=folder, timeout=300, max_disk=MAX_BYTES * 2 + 100_000_000,
    )
    if code != 0 or not out_path.is_file() or out_path.stat().st_size == 0:
        out_path.unlink(missing_ok=True)
        raise DownloadError(f'Не удалось собрать видео и звук: {raw[-160:]}')
    return out_path


def _write_meta_json(folder: Path, metadata: dict) -> None:
    # Strip any potentially sensitive signed URLs before persisting metadata
    safe = {
        k: v for k, v in metadata.items()
        if k in (
            'id', 'channel', 'username', 'uploader', 'uploader_id', 'fullname', 'full_name',
            'uploader_url', 'channel_url', 'title', 'fulltitle', 'description', 'caption',
            'like_count', 'likes', 'view_count', 'play_count', 'comment_count', 'comments',
            'duration', 'upload_date', 'date', 'artist', 'creator', 'track', 'display_id',
        ) and v is not None
    }
    try:
        (folder / 'meta.info.json').write_text(json.dumps(safe, ensure_ascii=False), encoding='utf-8')
    except OSError:
        pass


async def _materialize_post(
    post: ExtractedPost,
    folder: Path,
    pool: HttpPool,
    progress: Callable[[str], Awaitable[None]],
) -> tuple[list[Path], Optional[Path]]:
    if len(post.items) > 20:
        raise DownloadError('В публикации больше 20 файлов. Пришлите ссылку на отдельный материал.')

    _write_meta_json(folder, post.metadata)
    thumb_dest = folder / 'preview' / 'cdn_thumb.jpg'
    thumb_task: Optional[asyncio.Task] = None
    if post.thumbnail_url and any(it.kind == 'video' for it in post.items):
        thumb_task = asyncio.create_task(
            fetch_thumbnail_fast(post.thumbnail_url, thumb_dest, pool=pool, headers=_strip_auth_headers(post.headers))
        )

    created: list[Path] = []
    try:
        if len(post.items) == 1:
            item = post.items[0]
            headers = {**post.headers, **item.headers}
            if item.audio_url:
                vtmp = folder / 'raw_video.mp4'
                atmp = folder / 'raw_audio.m4a'
                out = folder / f'media{item.ext or ".mp4"}'
                try:
                    await _gather_cancel(
                        download_url_fast(item.url, vtmp, pool=pool, headers=headers, progress=progress, concurrency=6),
                        download_url_fast(item.audio_url, atmp, pool=pool, headers=headers, concurrency=4),
                    )
                    await _mux_av(vtmp, atmp, out, folder)
                finally:
                    vtmp.unlink(missing_ok=True)
                    atmp.unlink(missing_ok=True)
                files = [out]
                created.append(out)
            else:
                out = folder / f'media{item.ext or ".mp4"}'
                files = [await download_url_fast(item.url, out, pool=pool, headers=headers, progress=progress, concurrency=6)]
                created.extend(files)
        else:
            # Carousel: download non-DASH items concurrently, mux any DASH video slides cleanly
            plain_jobs: list[tuple[int, str, str, dict[str, str]]] = []
            dash_jobs: list[tuple[int, MediaItem]] = []
            for idx, item in enumerate(post.items, 1):
                ext = item.ext or ('.mp4' if item.kind == 'video' else '.jpg')
                if item.audio_url:
                    dash_jobs.append((idx, item))
                else:
                    plain_jobs.append((idx, item.url, f'{idx:02d}_media{ext}', {**post.headers, **item.headers}))

            ordered: dict[int, Path] = {}
            if plain_jobs:
                dl_list = [(u, fn, hdr) for _, u, fn, hdr in plain_jobs]
                dl_paths = await download_many_fast(
                    dl_list, folder, pool=pool, headers=post.headers, progress=progress, concurrency=6,
                )
                for (idx, _, _, _), p in zip(plain_jobs, dl_paths):
                    ordered[idx] = p
                    created.append(p)

            for idx, item in dash_jobs:
                headers = {**post.headers, **item.headers}
                vtmp = folder / f'{idx:02d}_v.mp4'
                atmp = folder / f'{idx:02d}_a.m4a'
                out = folder / f'{idx:02d}_media.mp4'
                try:
                    await _gather_cancel(
                        download_url_fast(item.url, vtmp, pool=pool, headers=headers, concurrency=4),
                        download_url_fast(item.audio_url, atmp, pool=pool, headers=headers, concurrency=2),
                    )
                    await _mux_av(vtmp, atmp, out, folder)
                    ordered[idx] = out
                    created.append(out)
                finally:
                    vtmp.unlink(missing_ok=True)
                    atmp.unlink(missing_ok=True)

            files = [ordered[i] for i in sorted(ordered)]

        for p in files:
            if p.stat().st_size > MAX_BYTES:
                raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.')

        thumb_path = None
        if thumb_task is not None:
            with contextlib.suppress(Exception):
                thumb_path = await asyncio.wait_for(thumb_task, timeout=3.0)
        return files, thumb_path
    except BaseException as exc:
        # Clean stale metadata and partial media so fallback engines start clean
        with contextlib.suppress(OSError):
            (folder / 'meta.info.json').unlink(missing_ok=True)
        for p in created:
            with contextlib.suppress(OSError):
                p.unlink(missing_ok=True)
        if isinstance(exc, OverflowError):
            raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.') from None
        if isinstance(exc, (DownloadError, asyncio.CancelledError)):
            raise
        raise DownloadError(friendly_error(str(exc))) from None
    finally:
        if thumb_task is not None and not thumb_task.done():
            thumb_task.cancel()
            with contextlib.suppress(BaseException):
                await thumb_task


def _direct_http_format_ok(fmt: dict) -> bool:
    proto = (fmt.get('protocol') or '').lower()
    url = fmt.get('url') or ''
    if proto not in ('http', 'https') or not url.startswith(('http://', 'https://')):
        return False
    # Skip segmented/manifest formats
    if fmt.get('fragments') or url.endswith('.m3u8') or url.endswith('.mpd'):
        return False
    return True


_YT_PROG_FORMAT = 'b[protocol=https][ext=mp4]/b[protocol=http][ext=mp4]/b[protocol=https]/b[protocol=http]'


def _schedule_dir_cleanup(path: Path, worker_futs: Optional[list[asyncio.Future]] = None) -> None:
    """Remove a temporary attempt directory only after ALL worker and close futures finish."""
    pending = [f for f in (worker_futs or ()) if f is not None and not f.done()]
    if not pending:
        shutil.rmtree(path, ignore_errors=True)
        return
    remaining = [len(pending)]

    def _on_done(_fut) -> None:
        remaining[0] -= 1
        if remaining[0] <= 0:
            shutil.rmtree(path, ignore_errors=True)

    for fut in pending:
        fut.add_done_callback(_on_done)


def _promote_attempt_outputs(
    attempt_dir: Path,
    folder: Path,
    files: list[Path],
    thumb: Optional[Path],
) -> tuple[list[Path], Optional[Path]]:
    """Move verified outputs, metadata JSON, and thumbnail from an isolated attempt directory
    into the job folder before removing the temporary attempt directory."""
    promoted_files: list[Path] = []
    for src in files:
        dest = folder / src.name
        if dest.exists():
            dest = folder / f'{src.stem}_{src.stat().st_ino}{src.suffix}'
        src.rename(dest)
        promoted_files.append(dest)

    for meta in attempt_dir.glob('*.info.json'):
        if meta.is_file():
            with contextlib.suppress(OSError):
                meta.rename(folder / meta.name)

    promoted_thumb: Optional[Path] = None
    if thumb is not None and thumb.is_file():
        t_dest = folder / 'preview' / thumb.name
        t_dest.parent.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            thumb.rename(t_dest)
            promoted_thumb = t_dest

    shutil.rmtree(attempt_dir, ignore_errors=True)
    return promoted_files, promoted_thumb


async def _ytdlp_inproc(
    url: str,
    folder: Path,
    proxy: str,
    pool: HttpPool,
    progress: Callable[[str], Awaitable[None]],
    cookies: Optional[Path] = None,
    *,
    cancel_event: Optional[asyncio.Event] = None,
    impersonate: bool = False,
    yt_clients: Optional[list[str]] = None,
    format_override: Optional[str] = None,
    extract_timeout: float = 60.0,
    download_timeout: float = 1500.0,
    deadline: Optional[float] = None,
    worker_futures: Optional[list[asyncio.Future]] = None,
) -> tuple[list[Path], Optional[Path], float, float]:
    """Warm in-process yt-dlp engine: 0 ms Python startup + parallel Range CDN download
    for direct progressive & DASH streams + single-session HLS/DASH download (sequential
    fragments on YouTube to avoid GoogleVideo burst-401, 8x concurrent elsewhere)."""
    import yt_dlp

    validate_url(url)
    host = (urlsplit(url).hostname or '').lower().removeprefix('www.').removeprefix('m.')
    is_yt = host in ('youtube.com', 'youtu.be') or host.endswith('.youtube.com')
    is_tw = host in ('x.com', 'twitter.com')
    is_ig = host in ('instagram.com', 'instagr.am')
    loop = asyncio.get_running_loop()

    jar: Optional[Path] = None
    if cookies:
        jar = folder / 'session.cookies'
        shutil.copyfile(cookies, jar)
        jar.chmod(0o600)

    attempt_cancel = threading.Event()
    last_prog = [0.0]

    def _is_cancelled() -> bool:
        return attempt_cancel.is_set() or (cancel_event is not None and cancel_event.is_set())

    def _consume_future(fut) -> None:
        with contextlib.suppress(Exception):
            if not fut.cancelled():
                fut.exception()

    def _remaining_timeout(cap: float, stage: str) -> float:
        if deadline is None:
            return max(0.05, cap)
        rem = deadline - loop.time()
        if rem <= 0.0:
            raise DownloadError(
                'Загрузка заняла слишком много времени. Попробуйте ещё раз.',
                reason='timeout', stage=stage,
            )
        return min(cap, rem)

    def _schedule_close(h: Optional[_YdlHandle]) -> Optional[asyncio.Future]:
        if h is None:
            return None
        if loop.is_closed():
            h.close_if_idle()
            return None
        try:
            cfut = loop.run_in_executor(None, h.close_if_idle)
            cfut.add_done_callback(_consume_future)
            if worker_futures is not None:
                worker_futures.append(cfut)
            return cfut
        except RuntimeError:
            h.close_if_idle()
            return None

    async def _close_idle_and_wait(h: Optional[_YdlHandle]) -> None:
        cfut = _schedule_close(h)
        if cfut is not None:
            with contextlib.suppress(Exception):
                await asyncio.shield(cfut)

    def cancel_hook(d: dict) -> None:
        if _is_cancelled():
            raise _YtdlpCancelled('cancelled')

    def progress_hook(d: dict) -> None:
        if _is_cancelled():
            raise _YtdlpCancelled('cancelled')
        if d.get('status') == 'downloading':
            exact_total = d.get('total_bytes') or 0
            est_total = d.get('total_bytes_estimate') or 0
            done = d.get('downloaded_bytes') or 0
            frag_idx = d.get('fragment_index')
            frag_cnt = d.get('fragment_count')
            if exact_total > MAX_BYTES or done > MAX_BYTES:
                raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.', reason='too_large', stage='download')
            if est_total > MAX_BYTES and (not frag_cnt or (frag_idx or 0) >= 10):
                if est_total > (MAX_BYTES * 1.25 if frag_cnt else MAX_BYTES):
                    raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.', reason='too_large', stage='download')
            now = time.monotonic()
            if now - last_prog[0] < 2.0:
                return
            last_prog[0] = now
            if sum(p.stat().st_size for p in folder.glob('*') if p.is_file()) > MAX_BYTES * 2:
                raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.', reason='too_large', stage='download')
            spd = d.get('speed') or 0
            if frag_cnt and frag_idx is not None and frag_cnt > 1:
                pct = min(99.0, frag_idx * 100.0 / frag_cnt)
                msg = f'Скачиваю {pct:.0f}%' + (f' ({spd / 1_048_576:.1f} МБ/с)' if spd else '')
            elif (exact_total or est_total) > 0:
                total = exact_total or est_total
                pct = min(99.0, done * 100.0 / total)
                msg = f'Скачиваю {pct:.0f}%' + (f' ({spd / 1_048_576:.1f} МБ/с)' if spd else '')
            else:
                msg = f'Скачиваю {done / 1_048_576:.1f} МБ'
            if not loop.is_closed():
                with contextlib.suppress(RuntimeError):
                    fut = asyncio.run_coroutine_threadsafe(progress(msg), loop)
                    fut.add_done_callback(_consume_future)

    def _build_opts() -> dict:
        opts: dict = {
            'ignoreconfig': True,
            'noplaylist': True,
            'playlistend': 10,
            'quiet': True,
            'no_warnings': True,
            'noprogress': True,
            'retries': 3,
            'fragment_retries': 3,
            'skip_unavailable_fragments': not is_yt,
            'socket_timeout': 20,
            'concurrent_fragment_downloads': 1 if is_yt else 8,
            'max_filesize': MAX_BYTES,
            'max_downloads': 10,
            'proxy': proxy,
            'js_runtimes': {'node': {}, 'deno': {}},
            'format': format_override or 'bv*[vcodec^=avc1]+ba[acodec^=mp4a]/b[vcodec^=avc1][ext=mp4]/b[ext=mp4]/bv*+ba/b',
            'merge_output_format': 'mp4',
            'outtmpl': str(folder / '%(title).100B [%(id)s].%(ext)s'),
            'writeinfojson': False,
            'progress_hooks': [cancel_hook],
            'match_filter': yt_dlp.utils.match_filter_func('!is_live'),
        }
        if jar is not None:
            opts['cookiefile'] = str(jar)
        if is_yt:
            yt_args: dict[str, list[str]] = {'fetch_pot': ['always']}
            if yt_clients:
                yt_args['player_client'] = yt_clients
            ext_args: dict[str, dict[str, list[str]]] = {'youtube': yt_args}
            pot_url = os.getenv('YT_POT_BASE_URL', '').strip()
            if pot_url:
                ext_args['youtubepot-bgutilhttp'] = {'base_url': [pot_url]}
            opts['extractor_args'] = ext_args
        if impersonate:
            try:
                from yt_dlp.networking.impersonate import ImpersonateTarget
                opts['impersonate'] = ImpersonateTarget('chrome')
            except Exception:
                pass
        return opts

    # Stage 1: Fast in-process metadata & format selection (keep YoutubeDL alive in a
    # thread-safe _YdlHandle so Case C reuses cookies, User-Agent, PO-token cache, and HTTP pool).
    t_ext = time.monotonic()
    stage1_timeout = _remaining_timeout(extract_timeout, 'extract')
    extract_lock = threading.Lock()
    extract_abandoned = [False]
    extract_handle_ref: list[Optional[_YdlHandle]] = [None]

    def _do_extract():
        if _is_cancelled():
            raise _YtdlpCancelled('cancelled')
        inst = yt_dlp.YoutubeDL(_build_opts())
        try:
            res = inst.extract_info(url, download=False)
        except BaseException:
            _YdlHandle._close_ydl(inst)
            raise
        with extract_lock:
            if extract_abandoned[0] or _is_cancelled():
                should_close = True
                h = None
            else:
                should_close = False
                h = _YdlHandle(inst)
                extract_handle_ref[0] = h
        if should_close:
            _YdlHandle._close_ydl(inst)
            return None, None
        return h, res

    extract_fut = loop.run_in_executor(_YTDLP_POOL, _do_extract)
    if worker_futures is not None:
        worker_futures.append(extract_fut)
    handle: Optional[_YdlHandle] = None
    try:
        handle, info = await asyncio.wait_for(asyncio.shield(extract_fut), timeout=stage1_timeout)
    except asyncio.TimeoutError:
        attempt_cancel.set()
        with extract_lock:
            extract_abandoned[0] = True
            late_handle = extract_handle_ref[0]
        _schedule_close(late_handle)
        extract_fut.add_done_callback(_consume_future)
        raise DownloadError(
            'Загрузка заняла слишком много времени. Попробуйте ещё раз.',
            reason='timeout', stage='extract',
        ) from None
    except _YtdlpCancelled:
        attempt_cancel.set()
        raise asyncio.CancelledError() from None
    except asyncio.CancelledError:
        attempt_cancel.set()
        with extract_lock:
            extract_abandoned[0] = True
            late_handle = extract_handle_ref[0]
        _schedule_close(late_handle)
        extract_fut.add_done_callback(_consume_future)
        raise
    except Exception as exc:
        raw = str(exc)
        if is_ig and any(k in raw.lower() for k in ('429', 'too many requests', 'rate-limit', 'please wait a few minutes')):
            trip_ig_direct_cooldown(180.0, reason='ytdlp 429')
        if cookies and _is_auth_failure(raw, is_twitter=is_tw):
            COOKIE_HEALTH.mark_bad(cookies)
        reason, msg = classify_error(raw)
        raise DownloadError(msg, reason=reason, stage='extract') from None
    extract_s = time.monotonic() - t_ext

    try:
        if handle is None or not isinstance(info, dict):
            raise DownloadError('Не получилось получить информацию о видео.', reason='generic', stage='extract')
        if info.get('is_live'):
            raise DownloadError('Прямые эфиры не поддерживаются.', reason='live', stage='extract')
        if cookies:
            COOKIE_HEALTH.mark_good(cookies)

        # Check if we can use our 6-connection Parallel Range Downloader directly!
        t_dl = time.monotonic()
        is_single = info.get('_type') != 'playlist' and not info.get('entries')
        req_fmts = info.get('requested_formats') or []
        thumb_url = info.get('thumbnail') or ''
        thumb_dest = folder / 'preview' / 'cdn_thumb.jpg'

        # Case A: Single progressive HTTP(S) file -> 6-connection fast_dl!
        if is_single and not req_fmts and _direct_http_format_ok(info):
            f_headers = _strip_auth_headers(info.get('http_headers'))
            ck = _ytdlp_cookie_header(info.get('cookies') or '', info['url'])
            if ck:
                f_headers['Cookie'] = ck
            ext = '.' + (info.get('ext') or 'mp4').lstrip('.').lower()
            out = folder / f'media{ext}'
            _write_meta_json(folder, info)
            thumb_task = (
                asyncio.create_task(
                    fetch_thumbnail_fast(thumb_url, thumb_dest, pool=pool, headers=_strip_auth_headers(f_headers))
                )
                if thumb_url else None
            )
            try:
                dl_budget = _remaining_timeout(download_timeout, 'download')
                async with asyncio.timeout_at(loop.time() + dl_budget):
                    await download_url_fast(info['url'], out, pool=pool, headers=f_headers, progress=progress, concurrency=6)
                    thumb_path = None
                    if thumb_task is not None:
                        with contextlib.suppress(Exception):
                            thumb_path = await asyncio.wait_for(thumb_task, timeout=3.0)
                await _close_idle_and_wait(handle)
                handle = None
                return [out], thumb_path, extract_s, time.monotonic() - t_dl
            except TimeoutError:
                out.unlink(missing_ok=True)
                (folder / 'meta.info.json').unlink(missing_ok=True)
                raise DownloadError(
                    'Загрузка заняла слишком много времени. Попробуйте ещё раз.',
                    reason='timeout', stage='download',
                ) from None
            except OverflowError:
                raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.', reason='too_large', stage='download') from None
            except Exception as exc:
                log.info('Direct fast_dl for yt-dlp progressive format failed (%s); falling back to yt-dlp downloader', exc)
                out.unlink(missing_ok=True)
                (folder / 'meta.info.json').unlink(missing_ok=True)
            finally:
                if thumb_task is not None and not thumb_task.done():
                    thumb_task.cancel()
                    with contextlib.suppress(BaseException):
                        await thumb_task

        # Case B: Dual direct HTTP(S) DASH streams (video + audio) -> parallel fast_dl + 25ms mux!
        if (
            is_single and len(req_fmts) == 2
            and all(_direct_http_format_ok(f) for f in req_fmts)
            and sum(int(f.get('filesize') or f.get('filesize_approx') or 0) for f in req_fmts) <= MAX_BYTES
        ):
            vfmt, afmt = req_fmts[0], req_fmts[1]
            v_hdr = _strip_auth_headers(vfmt.get('http_headers') or info.get('http_headers'))
            a_hdr = _strip_auth_headers(afmt.get('http_headers') or info.get('http_headers'))
            v_ck = _ytdlp_cookie_header(vfmt.get('cookies') or info.get('cookies') or '', vfmt['url'])
            a_ck = _ytdlp_cookie_header(afmt.get('cookies') or info.get('cookies') or '', afmt['url'])
            if v_ck:
                v_hdr['Cookie'] = v_ck
            if a_ck:
                a_hdr['Cookie'] = a_ck
            vtmp = folder / f'dash_v.{vfmt.get("ext") or "mp4"}'
            atmp = folder / f'dash_a.{afmt.get("ext") or "m4a"}'
            out = folder / 'media.mp4'
            _write_meta_json(folder, info)
            thumb_task = (
                asyncio.create_task(
                    fetch_thumbnail_fast(thumb_url, thumb_dest, pool=pool, headers=_strip_auth_headers(v_hdr))
                )
                if thumb_url else None
            )
            try:
                dl_budget = _remaining_timeout(download_timeout, 'download')
                async with asyncio.timeout_at(loop.time() + dl_budget):
                    await _gather_cancel(
                        download_url_fast(vfmt['url'], vtmp, pool=pool, headers=v_hdr, progress=progress, concurrency=6),
                        download_url_fast(afmt['url'], atmp, pool=pool, headers=a_hdr, concurrency=4),
                    )
                    await _mux_av(vtmp, atmp, out, folder)
                    if out.stat().st_size > MAX_BYTES:
                        out.unlink(missing_ok=True)
                        raise OverflowError('FILE_TOO_LARGE')
                    thumb_path = None
                    if thumb_task is not None:
                        with contextlib.suppress(Exception):
                            thumb_path = await asyncio.wait_for(thumb_task, timeout=3.0)
                await _close_idle_and_wait(handle)
                handle = None
                return [out], thumb_path, extract_s, time.monotonic() - t_dl
            except TimeoutError:
                out.unlink(missing_ok=True)
                (folder / 'meta.info.json').unlink(missing_ok=True)
                raise DownloadError(
                    'Загрузка заняла слишком много времени. Попробуйте ещё раз.',
                    reason='timeout', stage='download',
                ) from None
            except OverflowError:
                raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.', reason='too_large', stage='download') from None
            except Exception as exc:
                log.info('Direct fast_dl for yt-dlp DASH failed (%s); falling back to yt-dlp downloader', exc)
                out.unlink(missing_ok=True)
                (folder / 'meta.info.json').unlink(missing_ok=True)
            finally:
                vtmp.unlink(missing_ok=True)
                atmp.unlink(missing_ok=True)
                if thumb_task is not None and not thumb_task.done():
                    thumb_task.cancel()
                    with contextlib.suppress(BaseException):
                        await thumb_task

        # Case C: HLS / fragmented / playlist -> warm single-session yt-dlp download!
        downloaded_files: list[Path] = []
        active_handle = handle
        stage2_timeout = _remaining_timeout(download_timeout, 'download')

        def _do_download():
            if _is_cancelled():
                active_handle.close_if_idle()
                raise _YtdlpCancelled('cancelled')
            dl_ydl = active_handle.acquire_for_download()
            if dl_ydl is None:
                raise _YtdlpCancelled('cancelled')
            try:
                def pp_hook(d: dict) -> None:
                    if _is_cancelled():
                        raise _YtdlpCancelled('cancelled')
                    if d.get('status') == 'finished':
                        fp = d.get('info_dict', {}).get('filepath') or d.get('info_dict', {}).get('_filename')
                        if fp:
                            p = Path(fp).resolve()
                            if p.parent == folder.resolve() and p.is_file():
                                downloaded_files.append(p)

                dl_ydl.params['writeinfojson'] = True
                dl_ydl.add_progress_hook(progress_hook)
                dl_ydl.add_postprocessor_hook(pp_hook)
                try:
                    res = dl_ydl.process_ie_result(info, download=True)
                except yt_dlp.utils.MaxDownloadsReached:
                    return
                if isinstance(res, dict):
                    entries = res.get('entries') or [res]
                    for ent in entries:
                        if not isinstance(ent, dict):
                            continue
                        for req in (ent.get('requested_downloads') or [ent]):
                            fp = req.get('filepath') or req.get('_filename')
                            if fp:
                                p = Path(fp).resolve()
                                if p.parent == folder.resolve() and p.is_file():
                                    downloaded_files.append(p)
            finally:
                active_handle.finish_download_and_close()

        dl_fut = loop.run_in_executor(_YTDLP_POOL, _do_download)
        if worker_futures is not None:
            worker_futures.append(dl_fut)
        try:
            await asyncio.wait_for(asyncio.shield(dl_fut), timeout=stage2_timeout)
        except asyncio.TimeoutError:
            attempt_cancel.set()
            dl_fut.add_done_callback(_consume_future)
            raise DownloadError(
                'Загрузка заняла слишком много времени. Попробуйте ещё раз.',
                reason='timeout', stage='download',
            ) from None
        except _YtdlpCancelled:
            attempt_cancel.set()
            raise asyncio.CancelledError() from None
        except asyncio.CancelledError:
            attempt_cancel.set()
            dl_fut.add_done_callback(_consume_future)
            raise
        except DownloadError:
            raise
        except Exception as exc:
            reason, msg = classify_error(str(exc))
            raise DownloadError(msg, reason=reason, stage='download') from None

        files = [p for p in dict.fromkeys(downloaded_files) if p.is_file()]
        if not files:
            files = sorted(
                p for p in folder.iterdir()
                if p.is_file() and p.suffix.lower() in ('.mp4', '.mkv', '.webm', '.mov', '.mp3', '.m4a', '.jpg', '.jpeg', '.png', '.webp')
            )
        if not files:
            raise DownloadError(
                'Не получилось скачать материал с этой площадки. Проверьте ссылку и попробуйте ещё раз.',
                reason='generic', stage='download',
            )
        for p in files:
            if p.stat().st_size > MAX_BYTES:
                raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.', reason='too_large', stage='download')
        return files, None, extract_s, time.monotonic() - t_dl
    finally:
        # Closes YoutubeDL on a background thread if idle (early error or cancellation
        # before _do_download acquired it). Safe no-op if already closed or owned by _do_download.
        _schedule_close(handle)


async def download(url, folder, proxy, progress, cookies=None, *, pool: Optional[HttpPool] = None,
                   cancel_event: Optional[asyncio.Event] = None):
    """Backwards-compatible yt-dlp downloader (in-process warm engine + auto impersonate retry)."""
    own_pool = pool is None
    active_pool = pool or HttpPool(proxy)
    try:
        try:
            files, _, _, _ = await _ytdlp_inproc(
                url, Path(folder), proxy, active_pool, progress, cookies, cancel_event=cancel_event,
            )
            return files
        except DownloadError as first_err:
            # Auto retry with Chrome TLS impersonation if blocked with 403/generic failure
            if 'большой' in str(first_err) or 'эфир' in str(first_err):
                raise
            try:
                files, _, _, _ = await _ytdlp_inproc(
                    url, Path(folder), proxy, active_pool, progress, cookies,
                    cancel_event=cancel_event, impersonate=True,
                )
                return files
            except DownloadError:
                raise first_err
    finally:
        if own_pool:
            await active_pool.close()


def geometry(stream):
    w, h = int(stream.get('width', 0)), int(stream.get('height', 0))
    sar = stream.get('sample_aspect_ratio', '1:1')
    try:
        a, b = map(int, sar.split(':'))
        if a > 0 and b > 0:
            w = round(w * a / b)
    except (ValueError, ZeroDivisionError):
        pass
    rotation = float(stream.get('tags', {}).get('rotate', 0))
    for side in stream.get('side_data_list', []):
        if 'rotation' in side:
            rotation = float(side['rotation'])
    if round(rotation) % 180:
        w, h = h, w
    return w, h


async def probe(path):
    code, raw = await run_process(
        ['ffprobe', '-v', 'error', '-protocol_whitelist', 'file,pipe', '-format_whitelist', SAFE_FORMATS,
         '-show_streams', '-show_format', '-of', 'json', str(path)],
        timeout=30,
    )
    if code:
        return None
    try:
        data = json.loads(raw)
        video = next(
            s for s in data['streams']
            if s.get('codec_type') == 'video' and not s.get('disposition', {}).get('attached_pic')
        )
        w, h = geometry(video)
        duration = float(data.get('format', {}).get('duration', video.get('duration', 0)))
        if not math.isfinite(duration):
            duration = 0
        audio = [s for s in data['streams'] if s.get('codec_type') == 'audio']
        return dict(width=w, height=h, duration=round(duration), stream=video, audio=audio)
    except (ValueError, KeyError, StopIteration):
        return None


async def _make_thumb(video_path: Path, thumb_path: Path) -> Optional[Path]:
    thumb_path.parent.mkdir(parents=True, exist_ok=True)
    code, _ = await run_process(
        ['ffmpeg', '-nostdin', '-v', 'error', '-y',
         '-protocol_whitelist', 'file,pipe', '-format_whitelist', SAFE_FORMATS,
         '-ss', '0', '-i', str(video_path),
         '-frames:v', '1', '-vf', 'scale=320:320:force_original_aspect_ratio=decrease', '-q:v', '5',
         str(thumb_path)],
        timeout=30,
    )
    return thumb_path if code == 0 and thumb_path.is_file() and thumb_path.stat().st_size < 200_000 else None


async def playback(path, folder, stem=None, *, prefetched_thumb: Optional[Path] = None):
    """Prepare streamable Telegram video preview with 0.1 ms MP4 prober + zero-copy faststart
    + native hvc1 remux (10-30x faster than CPU re-encoding TikTok 1080p HEVC)."""
    path = Path(path)
    folder = Path(folder)
    allow_hevc = _allow_hevc_preview()

    # Fast path 0: 0.1 ms pure-Python ISO-BMFF header inspection!
    fast = fast_probe_mp4(path)
    if fast is not None:
        audio_aac = all(a == 'aac' for a in fast.acodecs)
        base_ok = fast.sar_1_1 and fast.rotation == 0 and fast.pix_fmt in ('yuv420p', 'yuvj420p') and audio_aac
        is_h264_ok = base_ok and fast.vcodec == 'h264'
        is_hevc_ok = allow_hevc and base_ok and fast.vcodec == 'hevc'

        meta_dict = {
            'width': fast.width,
            'height': fast.height,
            'duration': fast.duration,
            'stream': {'codec_name': fast.vcodec, 'pix_fmt': fast.pix_fmt, 'sample_aspect_ratio': '1:1'},
            'audio': [{'codec_name': a} for a in fast.acodecs],
        }
        thumb_path = (
            prefetched_thumb
            if prefetched_thumb is not None and prefetched_thumb.is_file() and prefetched_thumb.stat().st_size < 200_000
            else None
        )

        # Case 1: ZERO-COPY! Already faststart H.264 (or hvc1-tagged HEVC) -> 0 ms ffmpeg copy!
        if (is_h264_ok or (is_hevc_ok and fast.vtag == 'hvc1')) and fast.faststart and path.stat().st_size <= MAX_BYTES:
            if thumb_path is None:
                thumb_path = await _make_thumb(path, folder / 'preview' / ((stem or 'preview') + '.jpg'))
            return path, meta_dict, thumb_path

        # Case 2: FAST REMUX! Needs +faststart and/or hev1->hvc1 tag (~20 ms, zero re-encode!)
        if is_h264_ok or is_hevc_ok:
            target = folder / 'preview' / ((stem or 'Для просмотра') + '.mp4')
            target.parent.mkdir(parents=True, exist_ok=True)
            remux = [
                'ffmpeg', '-nostdin', '-v', 'error', '-y',
                '-protocol_whitelist', 'file,pipe', '-format_whitelist', SAFE_FORMATS,
                '-i', str(path), '-map', '0:v:0', '-map', '0:a?', '-c', 'copy',
            ]
            if is_hevc_ok:
                remux += ['-tag:v', 'hvc1']
            remux += ['-movflags', '+faststart', str(target)]
            code, _ = await run_process(remux, cwd=folder, timeout=600, max_disk=MAX_BYTES * 2 + 50_000_000)
            if code == 0 and target.is_file() and target.stat().st_size <= MAX_BYTES:
                if thumb_path is None:
                    thumb_path = await _make_thumb(target, target.with_suffix('.jpg'))
                return target, meta_dict, thumb_path
            target.unlink(missing_ok=True)

    # Fallback path: full ffprobe inspection (non-MP4, rotated, anamorphic SAR, VP9/AV1, 10-bit HDR)
    info = await probe(path)
    if not info or not info['width'] or not info['height']:
        return None, None, None
    s = info['stream']
    audio_aac = all(a.get('codec_name') == 'aac' for a in info['audio'])
    base_simple = (
        s.get('pix_fmt') in ('yuv420p', 'yuvj420p')
        and s.get('color_transfer') not in ('smpte2084', 'arib-std-b67')
        and s.get('sample_aspect_ratio', '1:1') in ('1:1', 'N/A')
        and not any(x.get('rotation', 0) for x in s.get('side_data_list', []))
        and not s.get('tags', {}).get('rotate')
        and audio_aac
    )
    simple_h264 = base_simple and s.get('codec_name') == 'h264'
    # Only stream-copy HEVC on the ffprobe fallback if already hvc1 (fast_probe_mp4 already checked hev1 hvcC arrays)
    simple_hevc = allow_hevc and base_simple and s.get('codec_name') == 'hevc' and s.get('codec_tag_string') == 'hvc1'

    target = folder / 'preview' / ((stem or 'Для просмотра') + '.mp4')
    target.parent.mkdir(parents=True, exist_ok=True)
    thumb = (
        prefetched_thumb
        if prefetched_thumb is not None and prefetched_thumb.is_file() and prefetched_thumb.stat().st_size < 200_000
        else None
    )
    need_thumb = thumb is None
    thumb_out = target.with_suffix('.jpg')

    args = [
        'ffmpeg', '-nostdin', '-v', 'error', '-y',
        '-protocol_whitelist', 'file,pipe', '-format_whitelist', SAFE_FORMATS,
        '-i', str(path), '-map', '0:v:0', '-map', '0:a?',
    ]
    if simple_h264 or simple_hevc:
        args += ['-c', 'copy']
        if simple_hevc:
            args += ['-tag:v', 'hvc1']
        args += ['-movflags', '+faststart', str(target)]
    else:
        args += [
            '-vf', "scale=w='trunc(iw*sar/2)*2':h='trunc(ih/2)*2',setsar=1",
            '-c:v', 'libx264', '-preset', 'superfast', '-crf', '20', '-pix_fmt', 'yuv420p', '-threads', '3',
            *(['-c:a', 'copy'] if audio_aac and info['audio'] else ['-c:a', 'aac', '-b:a', '192k']),
            '-movflags', '+faststart', str(target),
        ]
        # Extract thumbnail in the same single decode pass when transcoding!
        if need_thumb:
            args += [
                '-map', '0:v:0', '-frames:v', '1',
                '-vf', 'scale=320:320:force_original_aspect_ratio=decrease', '-q:v', '5', str(thumb_out),
            ]
            need_thumb = False

    if simple_h264 or simple_hevc:
        code, _ = await run_process(args, cwd=folder, timeout=1200, max_disk=MAX_BYTES * 2 + 50_000_000)
    else:
        # Process-wide concurrency cap on libx264 transcodes keeps RSS safely inside MemoryMax=1500M
        async with _get_transcode_sem():
            code, _ = await run_process(args, cwd=folder, timeout=1200, max_disk=MAX_BYTES * 2 + 50_000_000)
    if code or not target.is_file() or target.stat().st_size > MAX_BYTES:
        target.unlink(missing_ok=True)
        return None, None, None
    actual = (
        {
            'width': info['width'], 'height': info['height'], 'duration': info['duration'],
            'stream': {'codec_name': s.get('codec_name'), 'sample_aspect_ratio': '1:1'},
            'audio': info['audio'],
        }
        if (simple_h264 or simple_hevc)
        else (await probe(target) or info)
    )
    if thumb is None:
        if thumb_out.is_file() and thumb_out.stat().st_size < 200_000:
            thumb = thumb_out
        else:
            thumb = await _make_thumb(target, thumb_out)
    return target, actual, thumb


async def gallery(url, folder, proxy, progress, cookies=None):
    """Universal gallery-dl extractor (Instagram carousels, Pinterest, Reddit galleries, X photos, etc.)."""
    u = urlsplit(url)
    host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.')
    if host in ('instagram.com', 'instagr.am'):
        if not (
            re.match(r'^/(?:[A-Za-z0-9_.]+/)?(?:p|reel|reels|tv|stories)/[^/]+', u.path)
            or re.match(r'^/share/[^/]+', u.path)
        ):
            raise DownloadError('Пришлите ссылку на конкретную публикацию, а не профиль.')
    dest = Path(folder) / 'gallery'
    shutil.rmtree(dest, ignore_errors=True)
    dest.mkdir(parents=True, exist_ok=True)
    args = [
        sys.executable, '-m', 'gallery_dl', '--config-ignore', '--no-colors', '--proxy', proxy,
        '--http-timeout', '20', '--retries', '2', '--range', '1-21', '--directory', str(dest),
        '--filename', '{num:02}_{filename}.{extension}', '--write-metadata',
        '-o', 'extractor.instagram.videos=true', '-o', 'extractor.instagram.max-posts=1',
        '-o', 'extractor.skip=false', '-o', 'downloader.part=true',
    ]
    if cookies:
        args += ['--cookies', str(cookies)]
    await progress('Скачиваю публикацию…')
    code, raw = await run_process(args + ['--', url], cwd=dest, timeout=120, max_disk=MAX_BYTES)
    files = sorted(
        p for p in dest.rglob('*')
        if p.is_file() and p.suffix.lower() in ('.mp4', '.jpg', '.jpeg', '.png', '.webp', '.gif', '.mov', '.webm')
    )
    if code or not files:
        gal_host = (urlsplit(url).hostname or '').lower().removeprefix('www.').removeprefix('m.').removeprefix('mobile.')
        if gal_host in ('instagram.com', 'instagr.am') and any(k in raw.lower() for k in ('429', 'too many requests', 'please wait a few minutes')):
            trip_ig_direct_cooldown(180.0, reason='gallery-dl 429')
        if cookies and _is_auth_failure(raw, is_twitter=gal_host in ('x.com', 'twitter.com')):
            COOKIE_HEALTH.mark_bad(cookies)
        raise DownloadError(friendly_error(raw))
    if cookies:
        COOKIE_HEALTH.mark_good(cookies)
    if len(files) > 20:
        raise DownloadError('В публикации больше 20 файлов. Пришлите ссылку на отдельный материал.')
    result = []
    for i, f in enumerate(files, 1):
        target = Path(folder) / f'{i:02d}_{f.name}'
        f.rename(target)
        result.append(target)
    return result


async def direct_file(url, folder, proxy, progress, *, pool: Optional[HttpPool] = None):
    own_pool = pool is None
    active_pool = pool or HttpPool(proxy)
    try:
        p = await download_url_fast(
            url, Path(folder) / '__AUTO__', pool=active_pool, progress=progress,
            concurrency=6, allow_any_mime=False,
        )
        return [p]
    except ValueError:
        raise DownloadError('Это не прямая ссылка на файл.') from None
    except OverflowError:
        raise DownloadError('Файл слишком большой. Максимум 1,95 ГБ.') from None
    except Exception:
        raise DownloadError('Сайт не отвечает. Попробуйте отправить ссылку ещё раз.') from None
    finally:
        if own_pool:
            await active_pool.close()


async def fetch_media_turbo(
    url: str,
    folder: Path,
    proxy: str,
    progress: Callable[[str], Awaitable[None]],
    *,
    pool: Optional[HttpPool] = None,
    cookies: Optional[Path] = None,
    cookie_resolver: Optional[Callable[[str], Optional[Path]]] = None,
    cancel_event: Optional[asyncio.Event] = None,
    allow_protected: bool = False,
) -> FetchResult:
    """Multi-engine racing/cascading downloader across Instagram, TikTok, X, YouTube,
    Threads, Pinterest, Reddit, VK, and 1800+ sites."""
    folder = Path(folder)
    own_pool = pool is None
    active_pool = pool or HttpPool(proxy)
    try:
        # 0. Normalize wrapper domains & resolve short/share redirects (instagram.com/share, vt.tiktok.com, pin.it, t.co)
        work_url = normalize_social_url(url)
        if is_short_or_share_url(work_url):
            work_url = normalize_social_url(await active_pool.resolve_redirect(work_url))
            if (urlsplit(work_url).hostname or '').lower().removeprefix('www.').removeprefix('m.') in ('instagram.com', 'instagr.am'):
                if not parse_instagram_shortcode(work_url) and '/share/' in (urlsplit(work_url).path or '').lower():
                    work_url = normalize_social_url(await resolve_instagram_share_via_mirrors(work_url, active_pool))
        if cookie_resolver is not None:
            cookies = cookie_resolver(work_url) or cookies

        u = urlsplit(work_url)
        host = (u.hostname or '').lower().removeprefix('www.').removeprefix('m.').removeprefix('mobile.')
        is_ig = host in ('instagram.com', 'instagr.am')
        is_tw = host in ('x.com', 'twitter.com')
        is_tt = host == 'tiktok.com' or host.endswith('.tiktok.com')
        is_yt = host in ('youtube.com', 'youtu.be') or host.endswith('.youtube.com')
        is_th = host in ('threads.net', 'threads.com')
        is_gallery_host = any(host == d or host.endswith('.' + d) for d in _GALLERY_SITES)

        # 0.5 Yandex Music native engine (signed file-info requires an RU exit)
        if is_yamusic_host(work_url):
            from . import yamusic
            cookie_text = ''
            if cookies is not None and Path(cookies).is_file():
                cookie_text = Path(cookies).read_text(errors='replace').strip()
            ym_proxy = os.getenv('YANDEX_MUSIC_PROXY', '').strip()
            if not ym_proxy:
                raise DownloadError('Выгрузка Яндекс Музыки ещё не настроена на сервере.')
            try:
                return await yamusic.download_yamusic(
                    work_url, folder, pool=active_pool, cookies=cookie_text or None,
                    proxy=ym_proxy, progress=progress, cancel_event=cancel_event,
                    host=os.getenv('YANDEX_MUSIC_API_HOST', '').strip() or yamusic.API_HOST,
                    scheme=os.getenv('YANDEX_MUSIC_API_SCHEME', 'https').strip() or 'https',
                )
            except yamusic.YandexMusicError as e:
                raise DownloadError(str(e)) from e
            except asyncio.CancelledError:
                raise

        # Reject bare Instagram profiles immediately with clear guidance
        if is_ig and not parse_instagram_shortcode(work_url) and not re.match(r'^/(?:stories|share)/', u.path):
            raise DownloadError('Пришлите ссылку на конкретную публикацию, а не профиль.')

        # 1. Direct media file suffix fast-path (6-connection parallel Range!)
        if Path(u.path).suffix.lower() in _DIRECT_SUFFIXES:
            t0 = time.monotonic()
            try:
                files = await direct_file(work_url, folder, proxy, progress, pool=active_pool)
                return FetchResult(files=files, engine='direct_fast', resolved_url=work_url,
                                   download_s=time.monotonic() - t0)
            except DownloadError:
                pass

        # 2. Platform-native ZERO-COOKIE fast-paths (~200-450 ms extract + 6x parallel CDN download!)
        native_post: Optional[ExtractedPost] = None
        t_ext = time.monotonic()
        if is_ig and parse_instagram_shortcode(work_url):
            native_post = await extract_instagram(work_url, active_pool)
        elif is_tw:
            native_post = await extract_twitter(work_url, active_pool)
        elif is_th:
            native_post = await extract_threads(work_url, active_pool)
        elif is_tt and '/photo/' in u.path:
            native_post = await extract_tiktok_tikwm(work_url, active_pool)
        extract_s = time.monotonic() - t_ext

        if native_post is not None:
            t_dl = time.monotonic()
            try:
                files, thumb = await _materialize_post(native_post, folder, active_pool, progress)
                return FetchResult(
                    files=files, engine=native_post.engine, private=False, resolved_url=work_url,
                    extract_s=extract_s, download_s=time.monotonic() - t_dl, thumb_path=thumb,
                )
            except DownloadError as exc:
                if 'больше 20' in str(exc) or 'большой' in str(exc):
                    raise
                log.info('Native engine %s download failed (%s); cascading', native_post.engine, exc)

        # 2.2 Instagram resilient multi-tier fallback:
        #   a) optional secondary egress proxy (IG_FALLBACK_PROXY) if configured
        #   b) 3 independent distributed public mirrors (fxinstagram -> uuinstagram -> kkinstagram)
        #      running on separate IP pools so direct-IP 429 blocks never break user downloads!
        ig_mirrors_tried = False
        if is_ig and parse_instagram_shortcode(work_url):
            ig_fb_proxy = os.getenv('IG_FALLBACK_PROXY', '').strip()
            if ig_fb_proxy:
                fb_pool = HttpPool(ig_fb_proxy)
                try:
                    t_fb = time.monotonic()
                    fb_post = await extract_instagram(work_url, fb_pool, ignore_cooldown=True)
                    if fb_post is not None:
                        t_dl_fb = time.monotonic()
                        files, thumb = await _materialize_post(fb_post, folder, fb_pool, progress)
                        return FetchResult(
                            files=files, engine=f'{fb_post.engine}_proxy', private=False, resolved_url=work_url,
                            extract_s=time.monotonic() - t_fb, download_s=time.monotonic() - t_dl_fb,
                            thumb_path=thumb,
                        )
                except DownloadError as exc:
                    if 'больше 20' in str(exc) or 'большой' in str(exc):
                        raise
                    log.info('Instagram fallback proxy failed (%s); trying public mirrors', exc)
                finally:
                    await fb_pool.close()

            ig_mirrors_tried = True
            for mirror_name, mirror_fn in IG_MIRROR_EXTRACTORS:
                t_m_ext = time.monotonic()
                try:
                    m_post = await mirror_fn(work_url, active_pool)
                except Exception as exc:
                    log.info('Instagram mirror %s extract error (%s)', mirror_name, exc)
                    continue
                if m_post is None:
                    continue
                m_ext_s = time.monotonic() - t_m_ext
                t_m_dl = time.monotonic()
                try:
                    files, thumb = await _materialize_post(m_post, folder, active_pool, progress)
                    return FetchResult(
                        files=files, engine=m_post.engine, private=False, resolved_url=work_url,
                        extract_s=m_ext_s, download_s=time.monotonic() - t_m_dl, thumb_path=thumb,
                    )
                except DownloadError as exc:
                    if 'больше 20' in str(exc) or 'большой' in str(exc):
                        raise
                    log.info('Instagram mirror %s download failed (%s); trying next mirror', mirror_name, exc)
                    for stale in list(folder.glob('media*')) + list(folder.glob('0*_*')):
                        with contextlib.suppress(OSError):
                            if stale.is_file():
                                stale.unlink()

        # 2.5 Authenticated X/Twitter GraphQL fast-path for age-restricted 18+ posts
        # (runs only after anonymous fxtwitter/vxtwitter failed; rejects protected accounts for non-owners)
        healthy_cookies = cookies if COOKIE_HEALTH.is_healthy(cookies) else None
        tw_cookie_allowed = allow_protected
        if is_tw and healthy_cookies is not None:
            t_tw_auth = time.monotonic()
            try:
                tw_post, tw_protected, tw_verified_public = await extract_twitter_graphql(
                    work_url, healthy_cookies, proxy=proxy, allow_protected=allow_protected,
                )
            except TwitterAccessError as exc:
                raise DownloadError(str(exc)) from None
            tw_cookie_allowed = allow_protected or tw_verified_public
            if tw_post is not None:
                t_dl_tw = time.monotonic()
                try:
                    files, thumb = await _materialize_post(tw_post, folder, active_pool, progress)
                    return FetchResult(
                        files=files, engine=tw_post.engine, private=bool(tw_protected), resolved_url=work_url,
                        extract_s=time.monotonic() - t_tw_auth, download_s=time.monotonic() - t_dl_tw,
                        thumb_path=thumb,
                    )
                except DownloadError as exc:
                    if 'больше 20' in str(exc) or 'большой' in str(exc):
                        raise
                    log.info('Authenticated X GraphQL download failed (%s); cascading to yt-dlp', exc)
            # Re-evaluate cookie health in case GraphQL detected an expired session
            healthy_cookies = cookies if COOKIE_HEALTH.is_healthy(cookies) else None

        # 3. Warm in-process yt-dlp 2026.12.6 (smart cookie strategy + Circuit Breaker)
        if is_tw and not tw_cookie_allowed:
            healthy_cookies = None
        # YouTube on datacenter IP: try anonymous web_embedded first (bypasses datacenter bot-check
        # and delivers up to 1080p original-audio avc1 HLS using sequential fragments + bgutil PO
        # tokens + single YoutubeDL session), with a strict progressive-HTTP safety net on download
        # failure, plus healthy cookies, default clients, and android_vr fallbacks. Every attempt
        # runs in a sibling temp directory (outside `folder` on the same filesystem) with a shared
        # deadline so neither job cleanup nor retries can race with timed-out background workers.
        if is_yt:
            yt_plan: list[tuple[Optional[Path], Optional[list[str]], Optional[str], str]] = [
                (None, ['web_embedded'], None, 'ytdlp_web_embedded'),
                (None, ['web_embedded'], _YT_PROG_FORMAT, 'ytdlp_web_embedded_prog'),
            ]
            if healthy_cookies is not None:
                yt_plan.append((healthy_cookies, None, None, 'ytdlp_inproc'))
            yt_plan.append((None, None, None, 'ytdlp_inproc'))
            yt_plan.append((None, ['android_vr'], None, 'ytdlp_android_vr'))

            loop = asyncio.get_running_loop()
            yt_deadline = loop.time() + 1800.0
            best_err: Optional[DownloadError] = None
            allow_web_embedded_prog = False
            for idx, (jar, clients, fmt_override, eng_name) in enumerate(yt_plan):
                if eng_name == 'ytdlp_web_embedded_prog' and not allow_web_embedded_prog:
                    continue
                if yt_deadline - loop.time() <= 5.0:
                    break
                attempt_dir = Path(tempfile.mkdtemp(prefix=f'yt_{folder.name}_{idx}_', dir=folder.parent))
                attempt_futs: list[asyncio.Future] = []
                try:
                    files, thumb, ext_s, dl_s = await _ytdlp_inproc(
                        work_url, attempt_dir, proxy, active_pool, progress, jar,
                        cancel_event=cancel_event, yt_clients=clients,
                        format_override=fmt_override,
                        extract_timeout=60.0,
                        download_timeout=1500.0,
                        deadline=yt_deadline,
                        worker_futures=attempt_futs,
                    )
                    promoted_files, promoted_thumb = _promote_attempt_outputs(attempt_dir, folder, files, thumb)
                    return FetchResult(
                        files=promoted_files, engine=eng_name, private=bool(jar), resolved_url=work_url,
                        extract_s=ext_s, download_s=dl_s, thumb_path=promoted_thumb,
                    )
                except DownloadError as exc:
                    _schedule_dir_cleanup(attempt_dir, attempt_futs)
                    if exc.reason in ('too_large', 'live', 'deleted', 'suspended', 'rate_limit'):
                        raise
                    if eng_name == 'ytdlp_web_embedded' and exc.stage == 'download' and exc.reason != 'auth':
                        allow_web_embedded_prog = True
                    if best_err is None or best_err.reason == 'generic':
                        best_err = exc
                    elif exc.reason == 'unavailable' and exc.stage == 'extract' and best_err.reason == 'auth':
                        best_err = exc
                    has_next = any(
                        not (next_eng == 'ytdlp_web_embedded_prog' and not allow_web_embedded_prog)
                        for *_, next_eng in yt_plan[idx + 1:]
                    )
                    if has_next and (yt_deadline - loop.time()) > 5.0:
                        await progress('Пробую другим способом…')
                except BaseException:
                    _schedule_dir_cleanup(attempt_dir, attempt_futs)
                    raise
            raise best_err or DownloadError('Не получилось скачать видео с YouTube. Попробуйте позже.')

        if healthy_cookies is not None:
            cookie_plan: list[Optional[Path]] = [None, healthy_cookies]
        else:
            cookie_plan = [None]

        # When Instagram direct IP is in 429 cooldown and all mirrors already tried, skip pointless anonymous
        # hammering against instagram.com (still allow owner's authenticated cookies if present).
        last_err: Optional[DownloadError] = None
        if is_ig and ig_mirrors_tried and ig_direct_in_cooldown():
            cookie_plan = [jar for jar in cookie_plan if jar is not None]
            if not cookie_plan:
                last_err = DownloadError('Площадка временно ограничила скачивания. Попробуйте через несколько минут.')

        for idx, jar in enumerate(cookie_plan):
            try:
                files, thumb, ext_s, dl_s = await _ytdlp_inproc(
                    work_url, folder, proxy, active_pool, progress, jar, cancel_event=cancel_event,
                )
                return FetchResult(
                    files=files, engine='ytdlp_inproc', private=bool(jar and (not is_tw or allow_protected)),
                    resolved_url=work_url, extract_s=ext_s, download_s=dl_s, thumb_path=thumb,
                )
            except DownloadError as exc:
                last_err = exc
                if 'большой' in str(exc) or 'эфир' in str(exc):
                    raise
                # Retry anonymous with Chrome impersonate once before burning cookies
                if jar is None and not (is_ig and ig_direct_in_cooldown()):
                    try:
                        files, thumb, ext_s, dl_s = await _ytdlp_inproc(
                            work_url, folder, proxy, active_pool, progress, None,
                            cancel_event=cancel_event, impersonate=True,
                        )
                        return FetchResult(
                            files=files, engine='ytdlp_impersonate', private=False, resolved_url=work_url,
                            extract_s=ext_s, download_s=dl_s, thumb_path=thumb,
                        )
                    except DownloadError as exc2:
                        if 'не получилось скачать материал' not in str(exc2).lower():
                            last_err = exc2
                if idx < len(cookie_plan) - 1:
                    await progress('Пробую другим способом…')

        # 4. TikTok TikWM HD fallback (covers regional/extractor hiccups & photo slideshows)
        if is_tt:
            t_ext2 = time.monotonic()
            tt_post = await extract_tiktok_tikwm(work_url, active_pool)
            if tt_post is not None:
                t_dl2 = time.monotonic()
                try:
                    files, thumb = await _materialize_post(tt_post, folder, active_pool, progress)
                    return FetchResult(
                        files=files, engine='tikwm', private=False, resolved_url=work_url,
                        extract_s=time.monotonic() - t_ext2, download_s=time.monotonic() - t_dl2,
                        thumb_path=thumb,
                    )
                except DownloadError as exc:
                    last_err = exc

        # 5. Universal gallery-dl fallback (image posts, Pinterest pins, Reddit galleries, IG/X fallback)
        if is_gallery_host or (last_err and ('не поддерживается' in str(last_err).lower() or 'не получилось' in str(last_err).lower())):
            gal_cookies = cookies if (COOKIE_HEALTH.is_healthy(cookies) and (not is_tw or tw_cookie_allowed)) else None
            gal_plan = [None, gal_cookies] if gal_cookies is not None else [None]
            if is_ig and ig_mirrors_tried and ig_direct_in_cooldown():
                gal_plan = [jar for jar in gal_plan if jar is not None]
            for jar in gal_plan:
                t_g = time.monotonic()
                try:
                    files = await gallery(work_url, folder, proxy, progress, jar)
                    return FetchResult(
                        files=files, engine='gallery_dl', private=bool(jar and (not is_tw or allow_protected)),
                        resolved_url=work_url, download_s=time.monotonic() - t_g,
                    )
                except DownloadError as g_err:
                    # Never overwrite a specific rate-limit / deleted / auth error with a generic fallback error
                    if last_err is None or 'не получилось скачать материал' not in str(g_err).lower():
                        last_err = g_err

        # 6. Paywall/article text resolver (ladder -> FlareSolverr -> freedium -> r.jina.ai)
        if paywall.looks_like_article(work_url) and paywall.paywall_services_configured():
            try:
                return await paywall.resolve_article(work_url, folder, progress=progress,
                                                     cancel_event=cancel_event)
            except (paywall.PaywallError, DownloadError) as e:
                raise DownloadError(str(e)) from e
            except asyncio.CancelledError:
                raise
            except Exception as e:  # resolver must never mask the original engine error
                log.info('paywall resolver failed for %s (%s)', (urlsplit(work_url).hostname or '?'), type(e).__name__)

        raise last_err or DownloadError('Не получилось скачать материал с этой площадки. Проверьте ссылку и попробуйте ещё раз.')
    finally:
        if own_pool:
            await active_pool.close()


async def fetch_media(url, folder, proxy, progress, cookies=None):
    """Backwards-compatible wrapper returning `list[Path]`."""
    res = await fetch_media_turbo(url, Path(folder), proxy, progress, cookies=cookies)
    return res.files


def instagram_caption(folder, url):
    """Read extractor metadata; never include cookies or signed media URLs."""
    host = (urlsplit(url).hostname or '').lower()
    if host != 'instagram.com' and not host.endswith('.instagram.com'):
        return ''
    for path in sorted(Path(folder).rglob('*.json')):
        if path.name == 'manifest.json' or path.stat().st_size > 5_000_000:
            continue
        try:
            data = json.loads(path.read_text())
        except (ValueError, OSError):
            continue
        if not isinstance(data, dict):
            continue
        description = data.get('description') or data.get('caption')
        if isinstance(description, dict):
            description = description.get('text')
        if isinstance(description, str) and description.strip():
            return description.strip()
    return ''


GENERIC_TITLE = ('video by ', 'photo by ', 'post by ', 'reel by ', 'instagram post', 'tiktok video', 'untitled')
HANDLE_SITES = {
    'instagram': 'https://www.instagram.com/{}/',
    'tiktok': 'https://www.tiktok.com/@{}',
    'twitter': 'https://x.com/{}',
    'threads': 'https://www.threads.com/@{}',
}


def _site(url):
    host = (urlsplit(url).hostname or '').lower().removeprefix('www.').removeprefix('m.')
    for site, domains in {
        'instagram': ('instagram.com', 'instagr.am'),
        'tiktok': ('tiktok.com',),
        'twitter': ('x.com', 'twitter.com', 'fxtwitter.com', 'vxtwitter.com', 'fixupx.com'),
        'youtube': ('youtube.com', 'youtu.be'),
        'threads': ('threads.net', 'threads.com'),
        'yandexmusic': ('music.yandex.ru', 'music.yandex.com', 'music.yandex.by', 'music.yandex.kz', 'music.yandex.uz'),
    }.items():
        if any(host == d or host.endswith('.' + d) for d in domains):
            return site
    return host


def _first_line(text):
    for line in (text or '').splitlines():
        line = re.sub(r'https?://\S+', '', line)
        line = re.sub(r'(?:^|\s)[#@][\w.]+', '', line).strip(' \t-–—|·:')
        if len(line) >= 3:
            return line
    return ''


def _clip(text, limit):
    text = re.sub(r'\s+', ' ', text).strip()
    if len(text) <= limit:
        return text
    cut = text[:limit].rsplit(' ', 1)[0] if ' ' in text[:limit] else text[:limit]
    return cut.rstrip(' ,.;:-–—') + '…'


def post_info(folder, url):
    """Normalized creator/title/stats from native, yt-dlp, or gallery-dl metadata."""
    site = _site(url)
    data = {}
    for path in sorted(Path(folder).rglob('*.json'), key=lambda p: (not p.name.endswith('.info.json'), str(p))):
        if path.name == 'manifest.json' or path.stat().st_size > 5_000_000:
            continue
        try:
            value = json.loads(path.read_text())
        except (ValueError, OSError):
            continue
        if isinstance(value, dict) and value.get('_type') != 'playlist':
            data = value
            break

    def pick(*keys):
        for k in keys:
            v = data.get(k)
            if v not in (None, '', 'NA') and not isinstance(v, (dict, list)):
                return v

    description = data.get('description') or data.get('caption') or ''
    if isinstance(description, dict):
        description = description.get('text') or ''
    if site == 'instagram':
        handle = pick('channel', 'username', 'owner_username', 'uploader_id')
        name = pick('uploader', 'fullname', 'full_name')
    elif site == 'tiktok':
        handle = pick('uploader', 'uploader_id', 'author')
        name = pick('channel', 'creator', 'nickname')
    elif site == 'twitter':
        handle = pick('uploader_id', 'author_name', 'username')
        name = pick('uploader', 'nick')
    elif site == 'threads':
        handle = pick('channel', 'uploader', 'username')
        name = pick('fullname', 'full_name')
    else:
        handle = None
        name = pick('channel', 'uploader', 'artist', 'creator', 'uploader_id', 'author', 'username')
    if handle and not re.fullmatch(r'[\w.\-]{1,40}', str(handle)) or (handle and str(handle).isdigit()):
        handle = None
    handle = str(handle).lstrip('@') if handle else None
    name = str(name).strip() if name else None
    creator = ('@' + handle) if handle else name or ''
    profile = pick('uploader_url', 'channel_url') if site not in HANDLE_SITES else None
    if handle and site in HANDLE_SITES:
        profile = HANDLE_SITES[site].format(handle)
    title = str(pick('track', 'title', 'fulltitle') or '')
    if name and title.lower().startswith(name.lower() + ' - '):
        title = title[len(name) + 3:]
    generic = not title or title.lower().startswith(GENERIC_TITLE) or title == str(data.get('id', ''))
    if site in ('instagram', 'tiktok', 'twitter', 'threads') or generic:
        title = _first_line(description) or ('' if generic else title)
    date = pick('upload_date')
    if date and re.fullmatch(r'\d{8}', str(date)):
        date = f'{date[6:8]}.{date[4:6]}.{date[:4]}'
    elif isinstance(data.get('date'), str) and re.match(r'\d{4}-\d\d-\d\d', data['date']):
        date = '.'.join(reversed(data['date'][:10].split('-')))
    else:
        date = None
    num = lambda *k: (lambda v: int(v) if isinstance(v, (int, float)) and v >= 0 else None)(pick(*k))
    return dict(
        site=site,
        creator=creator,
        name=name if handle and name and name.lower() != handle.lower() else None,
        profile=profile,
        title=_clip(title, 200),
        description=description.strip() if isinstance(description, str) else '',
        likes=num('like_count', 'likes'),
        views=num('view_count', 'play_count'),
        comments=num('comment_count', 'comments'),
        duration=num('duration'),
        date=date,
        artist=pick('artist', 'creator'),
        track=pick('track'),
        id=str(pick('id', 'display_id', 'post_shortcode', 'shortcode') or ''),
    )


def nice_name(info, limit=160):
    """Human file stem: creator — title. Never empty, never a path."""
    parts = [p for p in (info.get('creator', '').lstrip('@'), _clip(info.get('title') or '', 70)) if p]
    stem = ' — '.join(parts) or info.get('id') or 'Instasaver'
    stem = re.sub(r'[\x00-\x1f\x7f/\\:*?"<>|]+', ' ', stem)
    stem = re.sub(r'\s+', ' ', stem).strip(' .')
    if len(stem.encode()) > limit:
        cut = stem
        while len((cut + '…').encode()) > limit:
            cut = cut[:-1]
        stem = (cut.rsplit(' ', 1)[0] if ' ' in cut[len(parts[0]) if parts else 0:] else cut).rstrip(' ,.;:-–—') + '…'
    return stem.rstrip(' .') or 'Instasaver'


def rename_files(files, stem):
    """Rename downloads in place; numbered when there are several."""
    out = []
    for i, f in enumerate(files, 1):
        name = f'{stem} {i:02}{f.suffix.lower()}' if len(files) > 1 else stem + f.suffix.lower()
        target = f.with_name(name)
        if target != f:
            if target.exists():
                target = f.with_name(f'{target.stem} {f.stat().st_ino}{target.suffix}')
            f.rename(target)
        out.append(target)
    return out


async def extract_audio(path, folder, stem, info=None):
    target = Path(folder) / 'audio' / (stem + '.mp3')
    target.parent.mkdir(parents=True, exist_ok=True)
    meta = []
    if info:
        for key, value in (
            ('title', info.get('track') or info.get('title')),
            ('artist', info.get('artist') or info.get('name') or info.get('creator')),
        ):
            if value:
                meta += ['-metadata', f'{key}={value}']
    code, raw = await run_process(
        ['ffmpeg', '-nostdin', '-v', 'error', '-y',
         '-protocol_whitelist', 'file,pipe', '-format_whitelist', SAFE_FORMATS,
         '-i', str(path), '-map', '0:a:0', '-vn', '-c:a', 'libmp3lame', '-q:a', '2', *meta, str(target)],
        cwd=folder, timeout=600, max_disk=MAX_BYTES,
    )
    if code or not target.is_file() or not target.stat().st_size:
        target.unlink(missing_ok=True)
        raise DownloadError('В этом материале нет звука.' if 'matches no streams' in raw else 'Не получилось вытащить звук.')
    return target
