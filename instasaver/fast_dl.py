"""High-throughput parallel HTTP Range downloader, concurrent carousel fetcher,
and in-process Pillow thumbnail generator."""
from __future__ import annotations

import asyncio
import contextlib
import io
import os
import re
import time
from email.message import Message
from pathlib import Path
from typing import Awaitable, Callable, Optional
from urllib.parse import unquote, urlsplit

import aiohttp

from .net import HttpPool, validate_url

MAX_BYTES = 1_950_000_000
_RANGE_PROBE_BYTES = 1024 * 1024          # 1 MiB initial ranged fetch (zero extra RTT for <=1 MiB files)
_STREAM_CHUNK = 262144                    # 256 KiB read chunks
_THUMB_MAX_BYTES = 8 * 1024 * 1024
_THUMB_MAX_PIXELS = 25_000_000
_CONTENT_RANGE_RE = re.compile(r'^bytes\s+(\d+)-(\d+)/(\d+|\*)$', re.I)

ProgressFn = Callable[[str], Awaitable[None]]


class _ByteBudget:
    """Shared byte budget enforced incrementally across concurrent carousel downloads."""

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.used = 0

    def consume(self, n: int) -> None:
        self.used += n
        if self.used > self.limit:
            raise OverflowError('FILE_TOO_LARGE')

    def check_total(self, n: int) -> None:
        if self.used + n > self.limit:
            raise OverflowError('FILE_TOO_LARGE')


def _safe_filename(raw_name: str, default_ext: str = '') -> str:
    name = Path(raw_name or 'download').name
    name = ''.join(c for c in name if ord(c) >= 32 and c not in '/\\')[:150].strip(' .')
    if name in ('', '.', '..'):
        name = 'download'
    if default_ext and not Path(name).suffix:
        name += default_ext
    return name


def _ext_from_mime(mime: str) -> str:
    m = (mime or '').split(';')[0].strip().lower()
    return {
        'video/mp4': '.mp4',
        'video/quicktime': '.mov',
        'video/webm': '.webm',
        'audio/mpeg': '.mp3',
        'audio/mp4': '.m4a',
        'audio/aac': '.aac',
        'audio/ogg': '.ogg',
        'audio/wav': '.wav',
        'image/jpeg': '.jpg',
        'image/jpg': '.jpg',
        'image/png': '.png',
        'image/webp': '.webp',
        'image/gif': '.gif',
        'application/pdf': '.pdf',
        'application/zip': '.zip',
    }.get(m, '')


def _pwrite_all(fd: int, offset: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    total = len(view)
    while written < total:
        n = os.pwrite(fd, view[written:], offset + written)
        if n <= 0:
            raise OSError('Short pwrite')
        written += n


class _RangeFallback(Exception):
    pass


async def _drain_and_close_fd(fd: int, pending_writes: set[asyncio.Future]) -> None:
    """Wait for every off-loop pwrite thread to finish before closing fd, even under cancellation."""
    cancelled = False
    while pending_writes:
        try:
            await asyncio.shield(asyncio.gather(*list(pending_writes), return_exceptions=True))
        except asyncio.CancelledError:
            cancelled = True
    os.close(fd)
    if cancelled:
        raise asyncio.CancelledError()


async def _pwrite_async(
    loop: asyncio.AbstractEventLoop,
    pending_writes: set[asyncio.Future],
    fd: int,
    offset: int,
    data: bytes,
) -> None:
    fut = loop.run_in_executor(None, _pwrite_all, fd, offset, data)
    pending_writes.add(fut)
    fut.add_done_callback(pending_writes.discard)
    await asyncio.shield(fut)


async def _stream_to_file(
    resp: aiohttp.ClientResponse,
    tmp: Path,
    max_bytes: int,
    budget: Optional[_ByteBudget],
    done_bytes: list[int],
    total_size: int,
    report: Callable[[int], Awaitable[None]],
) -> int:
    """Stream response body asynchronously using off-loop pwrite with safe fd lifecycle."""
    loop = asyncio.get_running_loop()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    pending: set[asyncio.Future] = set()
    offset = 0
    try:
        async for chunk in resp.content.iter_chunked(_STREAM_CHUNK):
            n = len(chunk)
            if not n:
                continue
            if offset + n > max_bytes:
                raise OverflowError('FILE_TOO_LARGE')
            if budget is not None:
                budget.consume(n)
            await _pwrite_async(loop, pending, fd, offset, chunk)
            offset += n
            done_bytes[0] = offset
            await report(total_size)
        return offset
    finally:
        await _drain_and_close_fd(fd, pending)


async def download_url_fast(
    url: str,
    dest: Path,
    *,
    pool: HttpPool,
    headers: Optional[dict[str, str]] = None,
    max_bytes: int = MAX_BYTES,
    progress: Optional[ProgressFn] = None,
    concurrency: int = 6,
    allow_any_mime: bool = True,
    _budget: Optional[_ByteBudget] = None,
) -> Path:
    """Download a single HTTP(S) media URL at full NIC line rate.

    Uses a 1 MiB ranged initial GET (zero extra RTT):
    - Files <= 1 MiB finish in 1 single warm HTTP request.
    - Larger files on range-capable CDNs fan out across up to `concurrency` concurrent
      HTTP Range workers writing lock-free via off-loop `os.pwrite`.
    - Non-range or quirky servers fall back cleanly to non-blocking 200 OK streaming.
    """
    validate_url(url)
    base_headers = dict(headers or {})
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + '.part')

    t_start = time.monotonic()
    last_report = [0.0]
    done_bytes = [0]

    async def report(total: int) -> None:
        if not progress:
            return
        now = time.monotonic()
        if now - last_report[0] < 1.5:
            return
        last_report[0] = now
        elapsed = max(now - t_start, 0.05)
        speed_mb = (done_bytes[0] / 1_048_576) / elapsed
        if total > 0:
            pct = min(99.0, done_bytes[0] * 100.0 / total)
            await progress(f'Скачиваю {pct:.0f}% ({speed_mb:.1f} МБ/с)')
        else:
            await progress(f'Скачиваю {done_bytes[0] / 1_048_576:.1f} МБ ({speed_mb:.1f} МБ/с)')

    def check_mime(resp: aiohttp.ClientResponse) -> str:
        mime = resp.headers.get('Content-Type', '').split(';')[0].strip().lower()
        if not allow_any_mime:
            ok = mime.startswith(('video/', 'audio/', 'image/')) or mime in (
                'application/pdf', 'application/zip', 'application/octet-stream',
            )
            if not ok:
                raise ValueError('NOT_DIRECT_MEDIA')
        return mime

    def resolve_final_dest(resp: aiohttp.ClientResponse, mime: str) -> Path:
        if dest.name != '__AUTO__':
            return dest
        msg = Message()
        msg['Content-Disposition'] = resp.headers.get('Content-Disposition', '')
        raw_name = msg.get_filename() or unquote(urlsplit(str(resp.url)).path).rsplit('/', 1)[-1] or 'download'
        fname = _safe_filename(raw_name, _ext_from_mime(mime))
        return dest.parent / fname

    # Initial probe+first-chunk request (falls back to non-Range on 416)
    first_headers = {**base_headers, 'Range': f'bytes=0-{_RANGE_PROBE_BYTES - 1}'}
    resp = None
    for attempt in range(3):
        try:
            resp = await pool.safe_get(url, headers=first_headers)
            if resp.status == 416:
                resp.release()
                first_headers = dict(base_headers)
                resp = await pool.safe_get(url, headers=first_headers)
            if resp.status in (200, 206):
                break
            if resp.status in (429, 500, 502, 503, 504) and attempt < 2:
                resp.release()
                resp = None
                await asyncio.sleep(0.5 * (2 ** attempt))
                continue
            status = resp.status
            resp.release()
            resp = None
            raise IOError(f'HTTP {status}')
        except (aiohttp.ClientError, asyncio.TimeoutError):
            if resp is not None:
                resp.release()
                resp = None
            if attempt == 2:
                raise
            await asyncio.sleep(0.5 * (2 ** attempt))
    assert resp is not None

    try:
        mime = check_mime(resp)
        final_dest = resolve_final_dest(resp, mime)
        if final_dest != dest:
            tmp = final_dest.with_name(final_dest.name + '.part')

        total_size = 0
        if resp.status == 206:
            cr = resp.headers.get('Content-Range', '')
            m = _CONTENT_RANGE_RE.match(cr.strip())
            if m and int(m.group(1)) == 0 and m.group(3) != '*':
                total_size = int(m.group(3))
            else:
                # Ambiguous 206 (e.g. bytes 0-N/* or non-zero start): never truncate, re-fetch 200 OK
                resp.release()
                resp = None
                resp = await pool.safe_get(url, headers=base_headers)
                if resp.status != 200:
                    st = resp.status
                    resp.release()
                    resp = None
                    raise IOError(f'HTTP {st}')
                mime = check_mime(resp)
                cl = resp.headers.get('Content-Length', '')
                if cl.isdigit():
                    total_size = int(cl)
        else:
            cl = resp.headers.get('Content-Length', '')
            if cl.isdigit():
                total_size = int(cl)

        if total_size > max_bytes:
            raise OverflowError('FILE_TOO_LARGE')
        if _budget is not None and total_size > 0:
            _budget.check_total(total_size)

        # Fast path A: 206 Partial Content and total_size known -> parallel range download!
        if resp.status == 206 and total_size > 0:
            # Write first chunk directly to disk (bounded RAM even if server ignores Range end!)
            loop = asyncio.get_running_loop()
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            pending_writes: set[asyncio.Future] = set()
            first_len = 0
            range_ok = True
            try:
                async for chunk in resp.content.iter_chunked(_STREAM_CHUNK):
                    n = len(chunk)
                    if not n:
                        continue
                    if first_len + n > total_size:
                        chunk = chunk[:total_size - first_len]
                        n = len(chunk)
                    if not n:
                        break
                    if first_len + n > max_bytes:
                        raise OverflowError('FILE_TOO_LARGE')
                    if _budget is not None:
                        _budget.consume(n)
                    await _pwrite_async(loop, pending_writes, fd, first_len, chunk)
                    first_len += n
                    done_bytes[0] = first_len
                    await report(total_size)
                resp.release()
                resp = None

                if first_len == total_size:
                    pass  # 1-RTT complete!
                else:
                    remaining = total_size - first_len
                    n_workers = max(2, min(concurrency, (remaining + 1_048_575) // 1_048_576))
                    part_size = 4 * 1024 * 1024 if total_size >= 32 * 1024 * 1024 else 2 * 1024 * 1024
                    ranges: list[tuple[int, int]] = []
                    pos = first_len
                    while pos < total_size:
                        end = min(total_size - 1, pos + part_size - 1)
                        ranges.append((pos, end))
                        pos = end + 1

                    sem = asyncio.Semaphore(n_workers)

                    async def fetch_range(start: int, end: int) -> None:
                        expected = end - start + 1
                        async with sem:
                            for att in range(4):
                                r = None
                                att_debited = 0
                                try:
                                    r = await pool.safe_get(
                                        url,
                                        headers={**base_headers, 'Range': f'bytes={start}-{end}'},
                                    )
                                    if r.status == 200:
                                        raise _RangeFallback('Server returned 200 for range request')
                                    if r.status != 206:
                                        st = r.status
                                        if st in (429, 500, 502, 503, 504) and att < 3:
                                            r.release()
                                            r = None
                                            await asyncio.sleep(0.4 * (2 ** att))
                                            continue
                                        raise IOError(f'Range HTTP {st}')
                                    cr_hdr = r.headers.get('Content-Range', '').strip()
                                    cr_m = _CONTENT_RANGE_RE.match(cr_hdr)
                                    if (
                                        not cr_m
                                        or int(cr_m.group(1)) != start
                                        or int(cr_m.group(2)) < end
                                        or (cr_m.group(3) != '*' and int(cr_m.group(3)) != total_size)
                                    ):
                                        raise _RangeFallback(f'Unexpected Content-Range: {cr_hdr!r}')
                                    offset = start
                                    got = 0
                                    async for chunk in r.content.iter_chunked(_STREAM_CHUNK):
                                        if got + len(chunk) > expected:
                                            chunk = chunk[:expected - got]
                                        if chunk:
                                            if _budget is not None:
                                                _budget.consume(len(chunk))
                                                att_debited += len(chunk)
                                            await _pwrite_async(loop, pending_writes, fd, offset, chunk)
                                            offset += len(chunk)
                                            got += len(chunk)
                                            done_bytes[0] += len(chunk)
                                            await report(total_size)
                                        if got >= expected:
                                            break
                                    if got == expected:
                                        return
                                    raise IOError(f'Short range {got}/{expected}')
                                except _RangeFallback:
                                    raise
                                except (aiohttp.ClientError, asyncio.TimeoutError, IOError):
                                    if _budget is not None and att_debited:
                                        _budget.used = max(0, _budget.used - att_debited)
                                    if att == 3:
                                        raise
                                    await asyncio.sleep(0.4 * (2 ** att))
                                finally:
                                    if r is not None:
                                        r.release()

                    tasks = [asyncio.create_task(fetch_range(s, e)) for s, e in ranges]
                    try:
                        await asyncio.gather(*tasks)
                    except _RangeFallback:
                        range_ok = False
                        for t in tasks:
                            t.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
                    except BaseException:
                        for t in tasks:
                            t.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
                        raise
            finally:
                await _drain_and_close_fd(fd, pending_writes)

            if range_ok:
                if os.path.getsize(tmp) != total_size:
                    raise IOError(f'Size mismatch {os.path.getsize(tmp)} != {total_size}')
                os.replace(tmp, final_dest)
                return final_dest

            # Clean fallback to full 200 OK stream when server rejects mid-file Range
            if _budget is not None:
                # Reclaim failed range bytes from budget before streaming fresh
                _budget.used = max(0, _budget.used - done_bytes[0])
            done_bytes[0] = 0
            resp = await pool.safe_get(url, headers=base_headers)
            if resp.status != 200:
                st = resp.status
                resp.release()
                resp = None
                raise IOError(f'HTTP {st}')
            check_mime(resp)

        # Fast path B: Single-stream 200 OK download (non-blocking off-loop writes)
        count = await _stream_to_file(resp, tmp, max_bytes, _budget, done_bytes, total_size, report)
        resp.release()
        resp = None
        if count == 0:
            raise IOError('Empty response body')
        os.replace(tmp, final_dest)
        return final_dest
    except BaseException:
        if resp is not None:
            resp.release()
        with contextlib.suppress(OSError):
            tmp.unlink(missing_ok=True)
        raise


async def download_many_fast(
    items: list[tuple],
    folder: Path,
    *,
    pool: HttpPool,
    headers: Optional[dict[str, str]] = None,
    max_bytes: int = MAX_BYTES,
    progress: Optional[ProgressFn] = None,
    concurrency: int = 6,
) -> list[Path]:
    """Download a carousel of `(url, filename)` or `(url, filename, headers)` items concurrently
    under one shared collective byte budget."""
    sem = asyncio.Semaphore(concurrency)
    total = len(items)
    completed = [0]
    budget = _ByteBudget(max_bytes)
    results: list[Optional[Path]] = [None] * total

    async def one(idx: int, item: tuple) -> None:
        item_url, fname = item[0], item[1]
        item_headers = item[2] if len(item) > 2 and item[2] is not None else headers
        async with sem:
            dest = folder / fname
            p = await download_url_fast(
                item_url, dest, pool=pool, headers=item_headers,
                max_bytes=max_bytes, concurrency=4, _budget=budget,
            )
            results[idx] = p
            completed[0] += 1
            if progress and total > 1:
                await progress(f'Скачиваю {completed[0]} из {total}')

    tasks = [asyncio.create_task(one(i, item)) for i, item in enumerate(items)]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    return [p for p in results if p is not None]


async def fetch_thumbnail_fast(
    thumb_url: str,
    dest: Path,
    *,
    pool: HttpPool,
    headers: Optional[dict[str, str]] = None,
) -> Optional[Path]:
    """Download CDN poster thumbnail completely (chunked, never truncated) and resize in-process
    with Pillow (<=320px, <200KB, max 25 MP bomb guard). Returns None on error."""
    if not thumb_url:
        return None
    try:
        validate_url(thumb_url)
        safe_headers = (
            {k: v for k, v in headers.items() if k.lower() not in ('cookie', 'authorization')}
            if headers else None
        )
        resp = await pool.safe_get(
            thumb_url,
            headers=safe_headers,
            timeout=aiohttp.ClientTimeout(total=10, connect=5),
        )
        try:
            if resp.status != 200:
                return None
            buf = bytearray()
            async for chunk in resp.content.iter_chunked(65536):
                buf.extend(chunk)
                if len(buf) > _THUMB_MAX_BYTES:
                    return None
        finally:
            resp.release()
        if not buf:
            return None
        raw = bytes(buf)

        def _convert() -> Optional[Path]:
            from PIL import Image
            with Image.open(io.BytesIO(raw)) as img:
                if img.width * img.height > _THUMB_MAX_PIXELS:
                    return None
                img = img.convert('RGB')
                img.thumbnail((320, 320), Image.Resampling.LANCZOS)
                dest.parent.mkdir(parents=True, exist_ok=True)
                for q in (84, 72, 60):
                    out_buf = io.BytesIO()
                    img.save(out_buf, format='JPEG', quality=q, optimize=True)
                    data = out_buf.getvalue()
                    if len(data) < 200_000:
                        dest.write_bytes(data)
                        return dest
            return None

        return await asyncio.to_thread(_convert)
    except Exception:
        return None
