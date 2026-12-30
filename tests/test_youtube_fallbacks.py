"""Tests for resilient YouTube yt-dlp extraction: single-session reuse,
sequential HLS fragments (preventing GoogleVideo burst-401), PO-token args,
cancellation-safe _YdlHandle cleanup on worker threads, isolated attempt directories,
strict progressive fallback, and structured error classification."""
from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from instasaver import media
from instasaver.media import (
    _YT_PROG_FORMAT,
    DownloadError,
    _YdlHandle,
    _ytdlp_inproc,
    classify_error,
    fetch_media_turbo,
)


@pytest.mark.asyncio
async def test_ytdlp_inproc_youtube_uses_sequential_fragments_single_session_and_pot(tmp_path, monkeypatch):
    """YouTube HLS extraction must use concurrent_fragment_downloads=1,
    skip_unavailable_fragments=False, fetch_pot=['always'], and reuse the exact
    same YoutubeDL instance from Stage 1 extract_info into Case C process_ie_result."""
    created_instances: list[_FakeYDL] = []
    out_file = tmp_path / "Optimus [nEjjXxtQ6wI].mp4"
    main_tid = threading.get_ident()
    close_tids: list[int] = []

    class _FakeYDL:
        def __init__(self, opts):
            self.opts = dict(opts)
            self.params = dict(opts)
            self.progress_hooks = list(opts.get("progress_hooks") or [])
            self.pp_hooks = []
            self.close_calls = 0
            self.extract_calls = 0
            self.process_calls = 0
            created_instances.append(self)

        def add_progress_hook(self, hook):
            self.progress_hooks.append(hook)

        def add_postprocessor_hook(self, hook):
            self.pp_hooks.append(hook)

        def extract_info(self, url, download=False):
            self.extract_calls += 1
            return {
                "id": "nEjjXxtQ6wI",
                "title": "Optimus",
                "ext": "mp4",
                "protocol": "m3u8_native",
                "url": "https://manifest.googlevideo.com/api/manifest/hls_playlist/test.m3u8",
                "is_live": False,
            }

        def process_ie_result(self, info, download=True):
            self.process_calls += 1
            assert self.params.get("writeinfojson") is True
            for h in self.progress_hooks:
                h({
                    "status": "downloading",
                    "downloaded_bytes": 10_000_000,
                    "fragment_index": 50,
                    "fragment_count": 200,
                    "speed": 40 * 1_048_576,
                })
            out_file.write_bytes(b"mp4-hls-payload")
            for h in self.pp_hooks:
                h({"status": "finished", "info_dict": {"filepath": str(out_file)}})
            return {"filepath": str(out_file)}

        def close(self):
            self.close_calls += 1
            close_tids.append(threading.get_ident())

    import yt_dlp
    monkeypatch.setattr(yt_dlp, "YoutubeDL", _FakeYDL)
    monkeypatch.setenv("YT_POT_BASE_URL", "http://127.0.0.1:4416")

    prog = AsyncMock()
    files, thumb, ext_s, dl_s = await _ytdlp_inproc(
        "https://www.youtube.com/watch?v=nEjjXxtQ6wI",
        tmp_path,
        "http://127.0.0.1:9999",
        pool=object(),
        progress=prog,
        yt_clients=["web_embedded"],
    )

    assert files == [out_file]
    assert thumb is None
    assert len(created_instances) == 1, "Must reuse ONE YoutubeDL instance across Stage 1 and Case C"
    ydl = created_instances[0]
    assert ydl.extract_calls == 1
    assert ydl.process_calls == 1
    assert ydl.close_calls == 1
    assert close_tids == [close_tids[0]] and close_tids[0] != main_tid, "close() must run off the event loop"
    assert ydl.opts["concurrent_fragment_downloads"] == 1
    assert ydl.opts["skip_unavailable_fragments"] is False
    assert ydl.opts["js_runtimes"] == {"node": {}, "deno": {}}
    assert ydl.opts["extractor_args"] == {
        "youtube": {"fetch_pot": ["always"], "player_client": ["web_embedded"]},
        "youtubepot-bgutilhttp": {"base_url": ["http://127.0.0.1:4416"]},
    }


@pytest.mark.asyncio
async def test_ytdlp_inproc_non_youtube_keeps_8x_fragment_concurrency(tmp_path, monkeypatch):
    captured = []
    out_file = tmp_path / "clip.mp4"

    class _FakeYDL:
        def __init__(self, opts):
            captured.append(dict(opts))
            self.params = dict(opts)

        def add_progress_hook(self, hook):
            pass

        def add_postprocessor_hook(self, hook):
            pass

        def extract_info(self, url, download=False):
            return {
                "id": "123",
                "ext": "mp4",
                "protocol": "m3u8_native",
                "url": "https://cdn.example.com/stream.m3u8",
                "is_live": False,
            }

        def process_ie_result(self, info, download=True):
            out_file.write_bytes(b"ok")
            return {"filepath": str(out_file)}

        def close(self):
            pass

    import yt_dlp
    monkeypatch.setattr(yt_dlp, "YoutubeDL", _FakeYDL)

    files, _, _, _ = await _ytdlp_inproc(
        "https://vimeo.com/123456",
        tmp_path,
        "http://127.0.0.1:9999",
        pool=object(),
        progress=AsyncMock(),
    )
    assert files == [out_file]
    assert captured[0]["concurrent_fragment_downloads"] == 8
    assert captured[0]["skip_unavailable_fragments"] is True
    assert "extractor_args" not in captured[0]


@pytest.mark.asyncio
async def test_queued_download_cancellation_closes_ydl_once_off_event_loop(tmp_path, monkeypatch):
    """Regression test for Astra Findings #5 & #8: if a coroutine is cancelled while
    _do_download is queued behind an occupied _YTDLP_POOL, YoutubeDL must still be
    closed exactly once on a worker thread (never leaked and never blocking the loop)."""
    main_tid = threading.get_ident()
    closed_event = threading.Event()
    close_tids: list[int] = []
    process_calls = [0]
    release_blocker = threading.Event()
    blocker_started = threading.Event()
    extracted_event = threading.Event()

    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="test-ytdlp")
    monkeypatch.setattr(media, "_YTDLP_POOL", pool)

    class _FakeYDL:
        def __init__(self, opts):
            self.params = dict(opts)

        def add_progress_hook(self, hook):
            pass

        def add_postprocessor_hook(self, hook):
            pass

        def extract_info(self, url, download=False):
            extracted_event.set()
            return {
                "id": "nEjjXxtQ6wI",
                "ext": "mp4",
                "protocol": "m3u8_native",
                "url": "https://manifest.googlevideo.com/test.m3u8",
                "is_live": False,
            }

        def process_ie_result(self, info, download=True):
            process_calls[0] += 1
            return {}

        def close(self):
            close_tids.append(threading.get_ident())
            closed_event.set()

    import yt_dlp
    monkeypatch.setattr(yt_dlp, "YoutubeDL", _FakeYDL)

    # Intercept run_in_executor so right after Stage 1 completes, we occupy the single worker
    # before Stage 2 (_do_download) can start!
    loop = asyncio.get_running_loop()
    orig_run = loop.run_in_executor
    dl_queued = asyncio.Event()
    call_num = [0]

    def _wrapped_run(executor, fn, *args):
        if executor is pool:
            call_num[0] += 1
            if call_num[0] == 2:
                # Occupy the sole pool slot first so _do_download sits in the queue
                def _blocker():
                    blocker_started.set()
                    release_blocker.wait(timeout=5.0)
                pool.submit(_blocker)
                blocker_started.wait(timeout=2.0)
                fut = orig_run(executor, fn, *args)
                dl_queued.set()
                return fut
        return orig_run(executor, fn, *args)

    monkeypatch.setattr(loop, "run_in_executor", _wrapped_run)

    task = asyncio.create_task(_ytdlp_inproc(
        "https://www.youtube.com/watch?v=nEjjXxtQ6wI",
        tmp_path,
        "http://127.0.0.1:9999",
        pool=object(),
        progress=AsyncMock(),
        yt_clients=["web_embedded"],
    ))
    await asyncio.wait_for(dl_queued.wait(), timeout=2.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert closed_event.wait(timeout=2.0), "YoutubeDL must be closed even when _do_download was queued"
    release_blocker.set()
    pool.shutdown(wait=True)

    assert len(close_tids) == 1, f"Expected close() exactly once, got {len(close_tids)}"
    assert close_tids[0] != main_tid, "close() must not block the asyncio event loop thread"
    assert process_calls[0] == 0, "Cancelled queued download must not invoke process_ie_result"


@pytest.mark.asyncio
async def test_yt_plan_isolates_sibling_attempt_dirs_and_cascades_to_strict_http_progressive(tmp_path, monkeypatch):
    """When Tier 1 fails at stage='download' (including CDN fragment 404), yt_plan cascades to
    web_embedded progressive with strict HTTP-only format selector in a sibling temp directory
    outside `folder` (so job cleanup of `folder` cannot race with a timed-out worker), and
    promotes only the winning attempt's files into `folder`."""
    job_folder = tmp_path / "427"
    job_folder.mkdir()
    calls = []
    seen_dirs: list[Path] = []

    async def _fake_inproc(url, folder, proxy, pool, progress, cookies=None, **kw):
        calls.append((kw.get("yt_clients"), kw.get("format_override"), cookies))
        seen_dirs.append(folder)
        if len(calls) == 1:
            (folder / "broken.mp4.part").write_bytes(b"partial")
            (folder / "broken.mp4.ytdl").write_text("{}")
            raise DownloadError(
                "Материал удалён, закрыт или недоступен в регионе сервера.",
                reason="unavailable", stage="download",
            )
        assert not (folder / "broken.mp4.part").exists()
        out_file = folder / "prog18.mp4"
        out_file.write_bytes(b"clean-prog-mp4")
        (folder / "meta.info.json").write_text('{"id":"nEjjXxtQ6wI"}')
        return [out_file], None, 1.0, 0.5

    monkeypatch.setattr(media, "_ytdlp_inproc", _fake_inproc)

    res = await fetch_media_turbo(
        "https://www.youtube.com/watch?v=nEjjXxtQ6wI",
        job_folder, "http://127.0.0.1:9999", AsyncMock(),
    )
    assert res.engine == "ytdlp_web_embedded_prog"
    assert res.files == [job_folder / "prog18.mp4"]
    assert (job_folder / "prog18.mp4").read_bytes() == b"clean-prog-mp4"
    assert (job_folder / "meta.info.json").is_file()
    assert seen_dirs[0] != seen_dirs[1]
    assert seen_dirs[0].parent == tmp_path and seen_dirs[1].parent == tmp_path
    assert not seen_dirs[0].exists() and not seen_dirs[1].exists()
    assert calls[0] == (["web_embedded"], None, None)
    assert calls[1] == (["web_embedded"], _YT_PROG_FORMAT, None)


@pytest.mark.asyncio
async def test_yt_plan_skips_progressive_on_extract_failure_and_preserves_unavailable(tmp_path, monkeypatch):
    """When web_embedded fails at stage='extract' with unavailable, yt_plan must NOT retry
    web_embedded progressive and must preserve the accurate unavailable error over later auth errors."""
    calls = []

    async def _fake_inproc(url, folder, proxy, pool, progress, cookies=None, **kw):
        calls.append((kw.get("yt_clients"), kw.get("format_override")))
        if len(calls) == 1:
            raise DownloadError(
                "Материал удалён, закрыт или недоступен в регионе сервера.",
                reason="unavailable", stage="extract",
            )
        raise DownloadError(
            "Площадка запросила вход или проверку аккаунта. Попробуйте позже или пришлите другую публичную ссылку.",
            reason="auth", stage="extract",
        )

    monkeypatch.setattr(media, "_ytdlp_inproc", _fake_inproc)

    with pytest.raises(DownloadError) as excinfo:
        await fetch_media_turbo(
            "https://www.youtube.com/watch?v=nEjjXxtQ6wI",
            tmp_path, "http://127.0.0.1:9999", AsyncMock(),
        )
    assert excinfo.value.reason == "unavailable"
    assert calls == [
        (["web_embedded"], None),
        (None, None),
        (["android_vr"], None),
    ]


@pytest.mark.asyncio
async def test_yt_plan_aborts_immediately_on_rate_limit(tmp_path, monkeypatch):
    """HTTP 429 rate-limit must stop cascading immediately rather than amplifying traffic."""
    calls = []

    async def _fake_inproc(url, folder, proxy, pool, progress, cookies=None, **kw):
        calls.append(kw.get("yt_clients"))
        reason, msg = classify_error("HTTP Error 429: Too Many Requests")
        raise DownloadError(msg, reason=reason, stage="extract")

    monkeypatch.setattr(media, "_ytdlp_inproc", _fake_inproc)

    with pytest.raises(DownloadError) as excinfo:
        await fetch_media_turbo(
            "https://www.youtube.com/watch?v=nEjjXxtQ6wI",
            tmp_path, "http://127.0.0.1:9999", AsyncMock(),
        )
    assert excinfo.value.reason == "rate_limit"
    assert len(calls) == 1


def test_classify_error_structured_reasons():
    assert classify_error("Sign in to confirm you're not a bot")[0] == "auth"
    assert classify_error("HTTP Error 429: Too Many Requests")[0] == "rate_limit"
    assert classify_error("HTTP Error 429: Too Many Requests. Try cookies")[0] == "rate_limit"
    assert classify_error("HTTP Error 429: Service unavailable")[0] == "rate_limit"
    assert classify_error("Video unavailable")[0] == "unavailable"
    assert classify_error("File is larger than max-filesize")[0] == "too_large"
    assert classify_error("Unsupported URL")[0] == "unsupported"
    assert classify_error("something random")[0] == "generic"


def test_real_ytdlp_progressive_selector_rejects_hls_and_http_dash_segments():
    """Behavioral verification using yt-dlp's real build_format_selector():
    _YT_PROG_FORMAT must NEVER select m3u8_native or http_dash_segments, and MUST select
    genuine progressive https/http formats."""
    import yt_dlp

    with yt_dlp.YoutubeDL({"quiet": True, "ignoreconfig": True}) as ydl:
        selector = ydl.build_format_selector(_YT_PROG_FORMAT)

        # Only HLS + segmented DASH -> must pick nothing!
        segmented_only = [
            {"format_id": "96-3", "ext": "mp4", "protocol": "m3u8_native", "vcodec": "avc1", "acodec": "mp4a"},
            {"format_id": "137", "ext": "mp4", "protocol": "http_dash_segments", "vcodec": "avc1", "acodec": "mp4a"},
        ]
        assert list(selector({"formats": segmented_only, "incomplete_formats": False})) == []

        # Adding genuine progressive https mp4 -> must select only format 18!
        with_prog = segmented_only + [
            {"format_id": "18", "ext": "mp4", "protocol": "https", "vcodec": "avc1", "acodec": "mp4a"},
        ]
        chosen = list(selector({"formats": with_prog, "incomplete_formats": False}))
        assert len(chosen) == 1 and chosen[0]["format_id"] == "18"


def test_ydl_handle_rejects_double_acquisition():
    closed = [0]

    class _Dummy:
        def close(self):
            closed[0] += 1

    h = _YdlHandle(_Dummy())
    assert h.acquire_for_download() is not None
    assert h.acquire_for_download() is None, "Must enforce exclusive acquisition"
    h.close_if_idle()
    assert closed[0] == 0, "close_if_idle must be a no-op while acquired"
    h.finish_download_and_close()
    assert closed[0] == 1
    assert h.acquire_for_download() is None


@pytest.mark.asyncio
async def test_fast_dl_awaits_ydl_close_before_returning_and_enforces_deadline(tmp_path, monkeypatch):
    """Case A fast_dl must await off-loop YoutubeDL.close() BEFORE returning so subsequent
    attempt directory deletion never races with cookie serialization, and must honor `deadline`."""
    closed_before_return = [False]
    close_calls = [0]

    class _FakeYDL:
        def __init__(self, opts):
            self.params = dict(opts)

        def extract_info(self, url, download=False):
            return {
                "id": "jNQXAC9IVRw",
                "ext": "mp4",
                "protocol": "https",
                "url": "https://rr1---sn.googlevideo.com/videoplayback",
                "is_live": False,
            }

        def close(self):
            close_calls[0] += 1
            closed_before_return[0] = True

    import yt_dlp
    monkeypatch.setattr(yt_dlp, "YoutubeDL", _FakeYDL)

    async def _fake_dl(url, dest, **kw):
        Path(dest).write_bytes(b"progressive-bytes")
        return Path(dest)

    monkeypatch.setattr(media, "download_url_fast", _fake_dl)

    loop = asyncio.get_running_loop()
    files, _, _, _ = await _ytdlp_inproc(
        "https://www.youtube.com/watch?v=jNQXAC9IVRw",
        tmp_path, "http://127.0.0.1:9999", pool=object(), progress=AsyncMock(),
        deadline=loop.time() + 30.0,
    )
    assert len(files) == 1
    assert closed_before_return[0] is True and close_calls[0] == 1

    # Also verify Case A enforces an expired/tight deadline cleanly!
    async def _slow_dl(url, dest, **kw):
        await asyncio.sleep(5.0)
        return Path(dest)

    monkeypatch.setattr(media, "download_url_fast", _slow_dl)
    with pytest.raises(DownloadError) as excinfo:
        await _ytdlp_inproc(
            "https://www.youtube.com/watch?v=jNQXAC9IVRw",
            tmp_path, "http://127.0.0.1:9999", pool=object(), progress=AsyncMock(),
            deadline=loop.time() + 0.15,
        )
    assert excinfo.value.reason == "timeout"
    assert excinfo.value.stage == "download"
