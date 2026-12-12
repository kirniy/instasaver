"""Dynamic, studio-grade Russian subtitles for Instasaver videos.

Pipeline:
1. Fast mono 16 kHz Opus audio extract (<0.3s, tiny upload).
2. Word-level speech-to-text (Deepgram Nova-2 primary -> OpenAI Whisper fallback)
   with automatic language detection.
3. Natural colloquial Russian translation (OpenAI gpt-4o-mini -> Gemini Flash fallback)
   whenever the source speech is not already Russian, projecting phrase timing onto
   translated Russian words weighted by character length.
4. Styled libass (.ass) generation with word-by-word active highlight, pop-in micro-animation,
   adaptive safe zones for 9:16 / 1:1 / 16:9, and bundled Montserrat Cyrillic fonts.
5. Single-pass FFmpeg libass burn-in producing Telegram-native H.264/AAC +faststart MP4.
"""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import math
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional

import aiohttp

from .media import DownloadError, probe as probe_video

log = logging.getLogger(__name__)

ASSETS_FONTS_DIR = Path(__file__).resolve().parent.parent / "assets" / "fonts"
MAX_SUB_DURATION_S = float(os.getenv("SUBS_MAX_DURATION_S", "600"))
MAX_SUB_SIDE = int(os.getenv("SUBS_MAX_SIDE", "1920"))
_BURN_SEM = asyncio.Semaphore(max(1, int(os.getenv("SUBS_MAX_CONCURRENT", "1"))))

SUB_STYLES: dict[str, str] = {
    "dynamic": "⚡ Динамика",
    "pill": "💎 Неон-плашка",
    "cinema": "🎬 Кино",
}

# Short Russian prepositions/conjunctions that should not dangle alone at the end of a phrase
_DANGLING_RU = {
    "и", "а", "но", "в", "во", "на", "с", "со", "к", "ко", "у", "о", "об", "от",
    "до", "из", "за", "по", "под", "при", "про", "для", "без", "не", "ни", "же",
    "бы", "ли", "то", "да", "ну", "как", "что",
}


@dataclass
class WordTiming:
    text: str
    start: float
    end: float


@dataclass
class Phrase:
    words: list[WordTiming]

    @property
    def start(self) -> float:
        return self.words[0].start

    @property
    def end(self) -> float:
        return self.words[-1].end

    @property
    def text(self) -> str:
        return " ".join(w.text for w in self.words)


def _ass_time(sec: float) -> str:
    sec = max(0.0, float(sec))
    cs_total = int(round(sec * 100.0))
    cs = cs_total % 100
    s_total = cs_total // 100
    s = s_total % 60
    m_total = s_total // 60
    m = m_total % 60
    h = m_total // 60
    return f"{h}:{m:02d}:{s:02d}.{cs:02d}"


def _ass_escape(text: str) -> str:
    return (
        text.replace("\\", r"\\")
        .replace("{", r"\{")
        .replace("}", r"\}")
        .replace("\n", " ")
        .strip()
    )


def _escape_vf_path(path: Path) -> str:
    """Escape a filesystem path for FFmpeg filter option values."""
    s = str(path.resolve())
    return s.replace("\\", "\\\\").replace(":", "\\:").replace("'", "\\'").replace("[", "\\[").replace("]", "\\]")


def group_words(
    words: list[WordTiming],
    *,
    vertical: bool = True,
    max_words: Optional[int] = None,
    max_chars: Optional[int] = None,
) -> list[Phrase]:
    """Chunk timed words into crisp, punchy 2-4 word phrases for dynamic short-video captions."""
    if not words:
        return []
    lim_words = max_words or (3 if vertical else 5)
    lim_chars = max_chars or (22 if vertical else 38)
    phrases: list[Phrase] = []
    buf: list[WordTiming] = []

    def flush() -> None:
        nonlocal buf
        if buf:
            phrases.append(Phrase(words=buf))
            buf = []

    for w in words:
        txt = (w.text or "").strip()
        if not txt:
            continue
        cur = WordTiming(txt, max(0.0, float(w.start)), max(float(w.start) + 0.04, float(w.end)))
        if buf:
            gap = cur.start - buf[-1].end
            prev_text = buf[-1].text
            cur_chars = sum(len(x.text) for x in buf) + len(buf) + len(cur.text)
            hit_hard_punct = prev_text[-1:] in ".!?"
            hit_soft_punct = prev_text[-1:] in ",;:" and len(buf) >= 2
            if gap > 0.36 or hit_hard_punct or hit_soft_punct or len(buf) >= lim_words or cur_chars > lim_chars:
                # Avoid leaving a tiny dangling Russian preposition at the end of a 3+ word chunk
                if (
                    len(buf) >= 3
                    and gap <= 0.25
                    and not hit_hard_punct
                    and buf[-1].text.lower().strip(",;:") in _DANGLING_RU
                ):
                    moved = buf.pop()
                    flush()
                    buf = [moved, cur]
                else:
                    flush()
                    buf = [cur]
                continue
        buf.append(cur)
    flush()

    # Smooth micro-gaps between adjacent phrases so captions never blink/flicker
    for i in range(len(phrases) - 1):
        gap = phrases[i + 1].start - phrases[i].end
        if 0.0 < gap <= 0.16:
            phrases[i].words[-1].end = phrases[i + 1].start
    return phrases


def distribute_word_timings(text: str, start: float, end: float) -> list[WordTiming]:
    """Project a phrase's [start, end] interval across translated Russian words by visual/speech weight."""
    tokens = [t for t in re.split(r"\s+", (text or "").strip()) if t]
    if not tokens:
        return []
    dur = max(0.20, float(end) - float(start))
    weights = []
    for tok in tokens:
        clean = re.sub(r"[^\wа-яА-ЯёЁ]", "", tok)
        w = max(2.0, float(len(clean) or len(tok)))
        if tok[-1:] in ",;:":
            w += 1.4
        elif tok[-1:] in ".!?":
            w += 1.8
        weights.append(w)
    total_w = sum(weights) or 1.0
    out: list[WordTiming] = []
    cursor = float(start)
    for idx, (tok, w) in enumerate(zip(tokens, weights)):
        nxt = float(end) if idx == len(tokens) - 1 else cursor + dur * (w / total_w)
        out.append(WordTiming(tok, cursor, max(cursor + 0.04, nxt)))
        cursor = nxt
    return out


def build_ass(
    phrases: list[Phrase],
    *,
    width: int,
    height: int,
    style: str = "dynamic",
) -> str:
    """Generate a studio-grade .ass subtitle script with word-by-word dynamic highlighting."""
    w = max(320, int(width or 1080))
    h = max(320, int(height or 1920))
    vertical = h > w
    min_dim = min(w, h)
    style = style if style in SUB_STYLES else "dynamic"

    if style == "pill":
        font_name = "Montserrat"
        font_size = max(28, int(round(min_dim * (0.072 if vertical else 0.060))))
        bold = -1
        border_style = 3
        outline = max(10, int(round(font_size * 0.22)))
        shadow = 0
        primary = "&H00FAF8FF&"
        # Solid deep charcoal box avoids libass alpha-overlap seams between colored words
        outline_col = "&H00181110&"
        back_col = "&H00181110&"
        spacing = 0.4
    elif style == "cinema":
        font_name = "Montserrat SemiBold"
        font_size = max(26, int(round(min_dim * (0.062 if vertical else 0.054))))
        bold = 0
        border_style = 1
        outline = max(2.8, round(font_size * 0.065, 1))
        shadow = max(2.5, round(font_size * 0.08, 1))
        primary = "&H00F5FDFF&"
        outline_col = "&H18100C0A&"
        back_col = "&H78000000&"
        spacing = 0.8
    else:  # "dynamic" (Hormozi / CapCut Reels pop style)
        font_name = "Montserrat"
        font_size = max(32, int(round(min_dim * (0.088 if vertical else 0.068))))
        bold = -1
        border_style = 1
        outline = max(5, round(font_size * 0.115, 1))
        shadow = max(3, round(font_size * 0.065, 1))
        primary = "&H00F8FAFF&"       # warm crisp white
        outline_col = "&H00120D0E&"   # deep rich charcoal outline
        back_col = "&H68000000&"
        spacing = 0.5

    margin_v = int(round(h * (0.20 if vertical else (0.14 if h == w else 0.10))))
    margin_lr = int(round(w * 0.075))
    pos_x = w // 2
    pos_y = h - margin_v

    header = "\n".join([
        "[Script Info]",
        "ScriptType: v4.00+",
        f"PlayResX: {w}",
        f"PlayResY: {h}",
        "WrapStyle: 2",
        "ScaledBorderAndShadow: yes",
        "",
        "[V4+ Styles]",
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, "
        "Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, "
        "Alignment, MarginL, MarginR, MarginV, Encoding",
        f"Style: Main,{font_name},{font_size},{primary},{primary},{outline_col},{back_col},"
        f"{bold},0,0,0,100,100,{spacing},0,{border_style},{outline},{shadow},2,{margin_lr},{margin_lr},{margin_v},1",
        "",
        "[Events]",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text",
    ])

    events: list[str] = []
    for ph in phrases:
        n = len(ph.words)
        if n == 0:
            continue
        display_words = [
            _ass_escape(w_item.text.upper() if style == "dynamic" else w_item.text)
            for w_item in ph.words
        ]
        for active_idx, cur_w in enumerate(ph.words):
            seg_start = cur_w.start if active_idx > 0 else ph.start
            seg_end = ph.words[active_idx + 1].start if active_idx + 1 < n else ph.end
            if seg_end <= seg_start + 0.01:
                seg_end = seg_start + 0.04

            # Phrase-level anchor + snappy elastic pop-in on first word of phrase (0 deg straight!)
            if active_idx == 0:
                if style == "cinema":
                    prefix = f"{{\\an2\\pos({pos_x},{pos_y})\\blur1.2\\fad(90,0)}}"
                else:
                    prefix = (
                        f"{{\\an2\\pos({pos_x},{pos_y})"
                        "\\fscx92\\fscy92\\t(0,75,\\fscx103\\fscy103)\\t(75,140,\\fscx100\\fscy100)}"
                    )
            else:
                prefix = f"{{\\an2\\pos({pos_x},{pos_y})" + ("\\blur1.2}" if style == "cinema" else "}")

            rendered: list[str] = []
            for j, word_txt in enumerate(display_words):
                if style == "dynamic":
                    if j == active_idx:
                        # Vivid warm electric lime-yellow highlight + crisp micro-punch on spoken word
                        rendered.append(
                            "{\\c&H0047FFE8&\\fscx107\\fscy107\\t(0,85,\\fscx100\\fscy100)}"
                            f"{word_txt}"
                            "{\\c&H00F8FAFF&\\fscx100\\fscy100}"
                        )
                    elif j < active_idx:
                        rendered.append(f"{{\\c&H00F8FAFF&}}{word_txt}")
                    else:
                        rendered.append(f"{{\\c&H00DDDAD6&\\alpha&H20&}}{word_txt}{{\\alpha&H00&}}")
                elif style == "pill":
                    if j == active_idx:
                        rendered.append(f"{{\\c&H00FFF042&}}{word_txt}{{\\c&H00FAF8FF&}}")
                    elif j < active_idx:
                        rendered.append(f"{{\\c&H00FAF8FF&}}{word_txt}")
                    else:
                        rendered.append(f"{{\\c&H00D4D8E2&}}{word_txt}")
                else:  # cinema
                    if j <= active_idx:
                        rendered.append(f"{{\\c&H00F5FDFF&\\alpha&H00&}}{word_txt}")
                    else:
                        rendered.append(f"{{\\c&H00D8DFE6&\\alpha&H48&}}{word_txt}{{\\alpha&H00&}}")

            # Smart balanced line break for big bold vertical captions so edges never clip
            split_at = -1
            if vertical and n >= 2 and sum(len(x) for x in display_words) + n - 1 > (14 if style == "dynamic" else 18):
                # Split closest to midpoint by character length
                best_diff = 10**9
                for s_idx in range(1, n):
                    left_len = sum(len(x) for x in display_words[:s_idx]) + (s_idx - 1)
                    right_len = sum(len(x) for x in display_words[s_idx:]) + (n - s_idx - 1)
                    diff = abs(left_len - right_len)
                    if diff < best_diff:
                        best_diff = diff
                        split_at = s_idx

            if split_at > 0:
                line = prefix + " ".join(rendered[:split_at]) + r"\N" + " ".join(rendered[split_at:])
            else:
                line = prefix + " ".join(rendered)
            events.append(f"Dialogue: 0,{_ass_time(seg_start)},{_ass_time(seg_end)},Main,,0,0,0,,{line}")

    return header + "\n" + "\n".join(events) + "\n"


# ------------------------------------------------------------------ STT & Translation
def _target_dimensions(width: int, height: int, max_side: int = MAX_SUB_SIDE) -> tuple[int, int]:
    """Ensure even yuv420p dimensions and cap >1080p uploads to protect VPS CPU/RAM."""
    w = max(2, int(width or 1080))
    h = max(2, int(height or 1920))
    longest = max(w, h)
    if longest > max_side:
        scale = max_side / float(longest)
        w = max(2, int(round(w * scale)))
        h = max(2, int(round(h * scale)))
    # Round down to even integers required by libx264 yuv420p
    w = max(2, w - (w % 2))
    h = max(2, h - (h % 2))
    return w, h


def _ffmpeg_env() -> dict[str, str]:
    """Point fontconfig cache into writable DATA_DIR so ProtectHome/ProtectSystem never slows libass."""
    env = os.environ.copy()
    cache_dir = Path(os.getenv("DATA_DIR", "data")).resolve() / ".cache"
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
        env["XDG_CACHE_HOME"] = str(cache_dir)
    except OSError:
        pass
    return env


async def _await_cancellable(coro, cancel_event: Optional[asyncio.Event] = None):
    if cancel_event is None:
        return await coro
    if cancel_event.is_set():
        coro.close()
        raise asyncio.CancelledError
    work_task = asyncio.create_task(coro)
    cancel_task = asyncio.create_task(cancel_event.wait())
    try:
        done, _ = await asyncio.wait(
            {work_task, cancel_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if cancel_task in done and not work_task.done():
            work_task.cancel()
            try:
                await work_task
            except (asyncio.CancelledError, Exception):
                pass
            raise asyncio.CancelledError
        return await work_task
    finally:
        if not cancel_task.done():
            cancel_task.cancel()


async def _run_ffmpeg(
    cmd: list[str],
    *,
    cancel_event: Optional[asyncio.Event] = None,
    timeout_s: float = 300.0,
) -> tuple[int, str]:
    nice_bin = shutil.which("nice") if os.name == "posix" else None
    full_cmd = [nice_bin, "-n", "10", *cmd] if nice_bin else cmd
    proc = await asyncio.create_subprocess_exec(
        *full_cmd,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
        env=_ffmpeg_env(),
    )
    comm_task = asyncio.create_task(proc.communicate())
    cancel_task = asyncio.create_task(cancel_event.wait()) if cancel_event is not None else None
    wait_set = {comm_task, cancel_task} if cancel_task is not None else {comm_task}
    try:
        done, _ = await asyncio.wait(wait_set, timeout=timeout_s, return_when=asyncio.FIRST_COMPLETED)
        if comm_task in done:
            _, err_b = comm_task.result()
            return proc.returncode or 0, (err_b or b"").decode(errors="ignore")
        # Cancelled or timed out
        proc.kill()
        await proc.wait()
        comm_task.cancel()
        try:
            await comm_task
        except (asyncio.CancelledError, Exception):
            pass
        if cancel_task is not None and cancel_task in done:
            raise asyncio.CancelledError
        raise DownloadError("Обработка субтитров заняла слишком много времени.")
    finally:
        if cancel_task is not None and not cancel_task.done():
            cancel_task.cancel()
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


def _looks_russian(words: list[WordTiming]) -> bool:
    """Detect pure Russian Cyrillic transcript even if STT returned an empty/wrong lang tag."""
    txt = " ".join(w.text for w in words)
    if re.search(r"[іїєґўІЇЄҐЎ]", txt):
        return False
    letters = re.findall(r"[A-Za-zА-Яа-яЁё]", txt)
    if len(letters) < 6:
        return False
    ru = sum(1 for ch in letters if ("а" <= ch.lower() <= "я") or ch.lower() == "ё")
    return (ru / len(letters)) >= 0.75


async def extract_speech_audio(video_path: Path, out_ogg: Path, cancel_event: Optional[asyncio.Event] = None) -> Path:
    """Extract compact mono 16 kHz Opus audio for ultra-fast STT upload."""
    cmd = [
        "ffmpeg", "-v", "error", "-y",
        "-i", str(video_path),
        "-vn", "-ac", "1", "-ar", "16000",
        "-c:a", "libopus", "-b:a", "32k",
        str(out_ogg),
    ]
    rc, _ = await _run_ffmpeg(cmd, cancel_event=cancel_event, timeout_s=90.0)
    if rc != 0 or not out_ogg.is_file() or out_ogg.stat().st_size < 100:
        raise DownloadError("В этом видео нет звуковой дорожки для субтитров.")
    return out_ogg


async def _stt_deepgram(audio_path: Path, api_key: str) -> tuple[list[WordTiming], str]:
    url = (
        "https://api.deepgram.com/v1/listen"
        "?model=nova-2&detect_language=true&smart_format=true&punctuate=true"
    )
    headers = {
        "Authorization": f"Token {api_key}",
        "Content-Type": "audio/ogg",
    }
    data = audio_path.read_bytes()
    timeout = aiohttp.ClientTimeout(total=90, connect=15)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        async with http.post(url, headers=headers, data=data) as resp:
            if resp.status != 200:
                body = (await resp.text())[:200]
                raise RuntimeError(f"Deepgram HTTP {resp.status}: {body}")
            payload = await resp.json()
    ch = ((payload.get("results") or {}).get("channels") or [{}])[0]
    lang = (ch.get("detected_language") or "").lower().split("-")[0]
    alt = (ch.get("alternatives") or [{}])[0]
    raw_words = alt.get("words") or []
    words = [
        WordTiming(
            text=(w.get("punctuated_word") or w.get("word") or "").strip(),
            start=float(w.get("start") or 0.0),
            end=float(w.get("end") or 0.0),
        )
        for w in raw_words
        if (w.get("punctuated_word") or w.get("word") or "").strip()
    ]
    return words, lang


async def _stt_openai(audio_path: Path, api_key: str) -> tuple[list[WordTiming], str]:
    url = "https://api.openai.com/v1/audio/transcriptions"
    headers = {"Authorization": f"Bearer {api_key}"}
    form = aiohttp.FormData()
    form.add_field("file", audio_path.read_bytes(), filename="audio.ogg", content_type="audio/ogg")
    form.add_field("model", "whisper-1")
    form.add_field("response_format", "verbose_json")
    form.add_field("timestamp_granularities[]", "word")
    form.add_field("timestamp_granularities[]", "segment")
    timeout = aiohttp.ClientTimeout(total=120, connect=15)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        async with http.post(url, headers=headers, data=form) as resp:
            if resp.status != 200:
                body = (await resp.text())[:200]
                raise RuntimeError(f"OpenAI Whisper HTTP {resp.status}: {body}")
            payload = await resp.json()
    lang_raw = (payload.get("language") or "").lower()
    lang = "ru" if lang_raw in ("ru", "russian") else lang_raw[:2]
    raw_words = payload.get("words") or []
    words = [
        WordTiming(
            text=(w.get("word") or "").strip(),
            start=float(w.get("start") or 0.0),
            end=float(w.get("end") or 0.0),
        )
        for w in raw_words
        if (w.get("word") or "").strip()
    ]
    if not words:
        for seg in payload.get("segments") or []:
            txt = (seg.get("text") or "").strip()
            if txt:
                words.extend(distribute_word_timings(txt, float(seg.get("start") or 0.0), float(seg.get("end") or 0.5)))
    return words, lang


_OFFSET_RE = re.compile(r"^([0-9]+(?:\.[0-9]+)?)s$")


def _parse_offset_s(val) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return f if math.isfinite(f) and f >= 0 else None
    m = _OFFSET_RE.match(str(val).strip())
    if not m:
        return None
    f = float(m.group(1))
    return f if math.isfinite(f) and f >= 0 else None


def _parse_gemini_interaction(data: dict) -> tuple[list[WordTiming], str]:
    """Parse word_info annotations (exact word-level timestamps) from gemini-transcribe-1 Interactions JSON."""
    containers: list[dict] = []
    for step in data.get("steps") or []:
        if isinstance(step, dict) and isinstance(step.get("content"), list):
            containers.extend(item for item in step["content"] if isinstance(item, dict))
    if not containers:
        containers.extend(item for item in (data.get("outputs") or []) if isinstance(item, dict))

    words: list[WordTiming] = []
    lang = ""
    fallback_texts: list[str] = []
    for item in containers:
        if not lang and item.get("language_code"):
            lang = str(item["language_code"]).lower().split("-")[0]
        if isinstance(item.get("text"), str) and item["text"].strip():
            fallback_texts.append(item["text"].strip())
        for ann in item.get("annotations") or []:
            if not isinstance(ann, dict):
                continue
            if ann.get("type") and ann.get("type") != "word_info":
                continue
            txt = str(ann.get("text") or "").strip()
            if not txt:
                continue
            st = _parse_offset_s(ann.get("start_offset"))
            en = _parse_offset_s(ann.get("end_offset"))
            # Merge bare trailing punctuation token onto the previous word
            if words and re.fullmatch(r"[,.;:!?…]+", txt):
                words[-1].text += txt
                if en is not None and en > words[-1].end:
                    words[-1].end = en
                continue
            start_s = st if st is not None else (words[-1].end if words else 0.0)
            end_s = en if en is not None else (start_s + 0.18)
            words.append(WordTiming(txt, start_s, max(start_s + 0.04, end_s)))
    if not words and fallback_texts:
        words = distribute_word_timings(" ".join(fallback_texts), 0.0, max(1.0, len(" ".join(fallback_texts)) * 0.07))
    return words, lang


async def _stt_gemini_transcribe(audio_path: Path, api_key: str) -> tuple[list[WordTiming], str]:
    """Primary word-level STT via Gemini Transcribe 1 Interactions API (with 503 retry)."""
    model = os.getenv("SUBS_GEMINI_STT_MODEL", "gemini-transcribe-1")
    url = "https://generativelanguage.googleapis.com/v1beta/interactions"
    audio_bytes = await asyncio.to_thread(audio_path.read_bytes)
    b64 = await asyncio.to_thread(lambda b: base64.b64encode(b).decode("ascii"), audio_bytes)
    payload = {
        "model": model,
        "input": [{"type": "audio", "data": b64, "mime_type": "audio/ogg"}],
        "generation_config": {
            "transcription_config": {
                "mode": {
                    "type": "verbatim",
                    "timestamp_granularities": ["word"],
                }
            }
        },
    }
    headers = {"Content-Type": "application/json", "x-goog-api-key": api_key}
    timeout = aiohttp.ClientTimeout(total=120, connect=15)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        last_status = 0
        for attempt in range(2):
            async with http.post(url, headers=headers, json=payload) as resp:
                last_status = resp.status
                if resp.status == 200:
                    data = await resp.json()
                    words, lang = _parse_gemini_interaction(data)
                    if not lang and _looks_russian(words):
                        lang = "ru"
                    return words, lang
                if resp.status in (429, 500, 502, 503, 504) and attempt == 0:
                    await asyncio.sleep(1.5)
                    continue
                raise RuntimeError(f"Gemini Transcribe HTTP {resp.status}")
        raise RuntimeError(f"Gemini Transcribe HTTP {last_status}")


def _parse_sec(val) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return f if math.isfinite(f) and f >= 0 else None
    s = str(val).strip().rstrip("s")
    if ":" in s:
        parts = s.split(":")
        try:
            nums = [float(p) for p in parts]
            if len(nums) == 2:
                return nums[0] * 60.0 + nums[1]
            if len(nums) == 3:
                return nums[0] * 3600.0 + nums[1] * 60.0 + nums[2]
        except ValueError:
            return None
    try:
        f = float(s)
        return f if math.isfinite(f) and f >= 0 else None
    except ValueError:
        return None


def _parse_multimodal_stt_json(raw_text: str) -> tuple[list[WordTiming], str]:
    txt = (raw_text or "").strip()
    if txt.startswith("```"):
        txt = re.sub(r"^```(?:json)?\s*|\s*```$", "", txt, flags=re.S).strip()
    parsed = json.loads(txt)
    lang = ""
    items = []
    if isinstance(parsed, dict):
        lang = str(parsed.get("lang") or parsed.get("language") or "").lower().split("-")[0]
        for k in ("segments", "words", "phrases", "items"):
            if isinstance(parsed.get(k), list):
                items = parsed[k]
                break
    elif isinstance(parsed, list):
        items = parsed

    words: list[WordTiming] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        seg_txt = str(it.get("text") or it.get("word") or "").strip()
        if not seg_txt:
            continue
        st = _parse_sec(it.get("start"))
        en = _parse_sec(it.get("end"))
        if st is None:
            st = words[-1].end if words else 0.0
        if en is None or en <= st + 0.04:
            en = st + max(0.25, len(seg_txt) * 0.06)
        toks = [t for t in re.split(r"\s+", seg_txt) if t]
        if len(toks) == 1:
            words.append(WordTiming(toks[0], st, max(st + 0.04, en)))
        else:
            words.extend(distribute_word_timings(seg_txt, st, en))
    if not lang and _looks_russian(words):
        lang = "ru"
    return words, lang


async def _stt_gemini_multimodal(audio_path: Path, api_key: str) -> tuple[list[WordTiming], str]:
    """Resilient fallback STT using Gemini 3.5 Flash Lite / 3.8 Flash multimodal audio understanding."""
    models = [
        os.getenv("SUBS_GEMINI_MODEL", "gemini-3.5-flash-lite").strip(),
        "gemini-3.8-flash",
    ]
    audio_bytes = await asyncio.to_thread(audio_path.read_bytes)
    b64 = await asyncio.to_thread(lambda b: base64.b64encode(b).decode("ascii"), audio_bytes)
    prompt = (
        "Transcribe all spoken speech in this audio with accurate timestamps in seconds, "
        "broken into short 2 to 5 word phrases. Detect the spoken language ISO code (e.g. 'ru', 'en', 'es'). "
        "Return ONLY valid JSON: {\"lang\": \"en\", \"segments\": [{\"start\": 0.0, \"end\": 1.4, \"text\": \"...\"}]}. "
        "If there is no speech at all, return {\"lang\": \"\", \"segments\": []}."
    )
    body = {
        "contents": [{
            "parts": [
                {"inline_data": {"mime_type": "audio/ogg", "data": b64}},
                {"text": prompt},
            ]
        }],
        "generationConfig": {"temperature": 0.1, "responseMimeType": "application/json"},
    }
    timeout = aiohttp.ClientTimeout(total=120, connect=15)
    last_status = 0
    async with aiohttp.ClientSession(timeout=timeout) as http:
        for model in dict.fromkeys(m for m in models if m):
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
            async with http.post(url, headers={"x-goog-api-key": api_key}, json=body) as resp:
                last_status = resp.status
                if resp.status != 200:
                    continue
                data = await resp.json()
            parts = ((((data.get("candidates") or [{}])[0]).get("content") or {}).get("parts")) or []
            content = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
            try:
                words, lang = _parse_multimodal_stt_json(content)
                if words:
                    return words, lang
            except Exception:
                continue
    raise RuntimeError(f"Gemini multimodal STT failed (HTTP {last_status})")


async def transcribe_words(audio_path: Path) -> tuple[list[WordTiming], str]:
    """Transcribe audio into word-level timings + ISO language code."""
    gm_key = os.getenv("GEMINI_TRANSCRIBE_API_KEY", "").strip() or os.getenv("GEMINI_API_KEY", "").strip()
    dg_key = os.getenv("DEEPGRAM_API_KEY", "").strip()
    oa_key = os.getenv("OPENAI_API_KEY", "").strip()
    if not gm_key and not dg_key and not oa_key:
        raise DownloadError("Субтитры временно не настроены на сервере (нет ключа распознавания речи).")

    last_err: Optional[Exception] = None
    if gm_key:
        try:
            words, lang = await _stt_gemini_transcribe(audio_path, gm_key)
            if words:
                return words, lang
        except Exception as exc:
            log.warning("Gemini Transcribe STT failed (%s); trying multimodal fallback", exc)
            last_err = exc
        try:
            words, lang = await _stt_gemini_multimodal(audio_path, gm_key)
            if words:
                return words, lang
        except Exception as exc:
            log.warning("Gemini multimodal STT failed (%s); trying fallback", exc)
            last_err = exc
    if dg_key:
        try:
            words, lang = await _stt_deepgram(audio_path, dg_key)
            if words:
                return words, lang
        except Exception as exc:
            log.warning("Deepgram STT failed (%s); trying fallback", type(exc).__name__)
            last_err = exc
    if oa_key:
        try:
            words, lang = await _stt_openai(audio_path, oa_key)
            if words:
                return words, lang
        except Exception as exc:
            log.warning("OpenAI Whisper STT failed (%s)", type(exc).__name__)
            last_err = exc
    if last_err is not None:
        raise DownloadError("Не удалось распознать речь в видео. Попробуйте чуть позже.")
    raise DownloadError("В этом видео не удалось распознать речь.")


def _parse_translated_lines(raw_text: str, expected_len: int) -> Optional[list[str]]:
    txt = (raw_text or "").strip()
    if txt.startswith("```"):
        txt = re.sub(r"^```(?:json)?\s*|\s*```$", "", txt, flags=re.S).strip()
    try:
        parsed = json.loads(txt)
    except Exception:
        return None
    if isinstance(parsed, dict):
        for k in ("lines", "translations", "items", "phrases"):
            if isinstance(parsed.get(k), list):
                parsed = parsed[k]
                break
    if isinstance(parsed, list) and len(parsed) == expected_len:
        return [str(x).strip() for x in parsed]
    return None


async def _translate_openai(texts: list[str], api_key: str) -> Optional[list[str]]:
    prompt = (
        "Переведи каждую фразу из видео на живой, естественный, краткий разговорный русский для "
        "динамичных субтитров (Reels/TikTok). Сохраняй смысл, эмоции и краткость, без канцелярита "
        "и длинных тире. Верни строго JSON-объект {\"lines\": [...]} с массивом ровно из "
        f"{len(texts)} строк в том же порядке."
    )
    body = {
        "model": os.getenv("SUBS_TRANSLATE_MODEL", "gpt-4o-mini"),
        "temperature": 0.2,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": prompt},
            {"role": "user", "content": json.dumps({"lines": texts}, ensure_ascii=False)},
        ],
    }
    timeout = aiohttp.ClientTimeout(total=60, connect=15)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        async with http.post(
            "https://api.openai.com/v1/chat/completions",
            headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
            json=body,
        ) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()
    content = (((data.get("choices") or [{}])[0].get("message") or {}).get("content")) or ""
    return _parse_translated_lines(content, len(texts))


async def _translate_gemini(texts: list[str], api_key: str) -> Optional[list[str]]:
    models = [
        os.getenv("SUBS_GEMINI_MODEL", "gemini-3.5-flash-lite").strip(),
        "gemini-3.8-flash",
    ]
    prompt = (
        "Переведи каждую фразу из видео на живой, естественный, краткий разговорный русский для "
        "динамичных субтитров (Reels/TikTok). Без канцелярита и длинных тире. "
        f"Верни строго JSON {{\"lines\": [...]}} с массивом ровно из {len(texts)} строк:\n"
        + json.dumps({"lines": texts}, ensure_ascii=False)
    )
    body = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.2, "responseMimeType": "application/json"},
    }
    timeout = aiohttp.ClientTimeout(total=60, connect=15)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        for model in dict.fromkeys(m for m in models if m):
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
            async with http.post(url, headers={"x-goog-api-key": api_key}, json=body) as resp:
                if resp.status != 200:
                    continue
                data = await resp.json()
            parts = ((((data.get("candidates") or [{}])[0]).get("content") or {}).get("parts")) or []
            content = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
            parsed = _parse_translated_lines(content, len(texts))
            if parsed is not None:
                return parsed
    return None


async def translate_phrases_to_ru(phrases: list[Phrase], *, vertical: bool) -> list[Phrase]:
    """Translate non-Russian phrases to natural Russian and re-align word timings."""
    if not phrases:
        return []
    src_texts = [p.text for p in phrases]
    gm_key = os.getenv("GEMINI_TRANSCRIBE_API_KEY", "").strip() or os.getenv("GEMINI_API_KEY", "").strip()
    oa_key = os.getenv("OPENAI_API_KEY", "").strip()
    if not gm_key and not oa_key:
        raise DownloadError("Перевод субтитров временно не настроен на сервере.")

    # Translate in batches of 40 phrases max so JSON stays rock-solid
    all_out: list[str] = []
    for i in range(0, len(src_texts), 40):
        chunk = src_texts[i:i + 40]
        res = None
        if gm_key:
            try:
                res = await _translate_gemini(chunk, gm_key)
            except Exception as exc:
                log.warning("Gemini subtitle translate failed: %s", type(exc).__name__)
        if res is None and oa_key:
            try:
                res = await _translate_openai(chunk, oa_key)
            except Exception as exc:
                log.warning("OpenAI subtitle translate failed: %s", type(exc).__name__)
        if res is None:
            raise DownloadError("Не удалось перевести речь на русский. Попробуйте чуть позже.")
        all_out.extend(res)

    realigned_words: list[WordTiming] = []
    for ph, ru_txt in zip(phrases, all_out):
        clean = re.sub(r"\s*[—–]\s*", ", ", (ru_txt or ph.text)).strip()
        realigned_words.extend(distribute_word_timings(clean, ph.start, ph.end))
    return group_words(realigned_words, vertical=vertical)


async def burn_ass_subtitles(
    video_path: Path,
    ass_path: Path,
    out_path: Path,
    *,
    out_width: Optional[int] = None,
    out_height: Optional[int] = None,
    copy_audio: bool = False,
    fonts_dir: Path = ASSETS_FONTS_DIR,
    cancel_event: Optional[asyncio.Event] = None,
) -> Path:
    """Burn styled .ass subtitles onto video in one H.264/AAC +faststart pass."""
    sub_vf = f"subtitles='{_escape_vf_path(ass_path)}'"
    if fonts_dir.is_dir():
        sub_vf += f":fontsdir='{_escape_vf_path(fonts_dir)}'"
    if out_width and out_height:
        vf = f"scale={out_width}:{out_height},{sub_vf}"
    else:
        vf = f"scale=trunc(iw/2)*2:trunc(ih/2)*2,{sub_vf}"

    audio_args = (
        ["-c:a", "copy"]
        if copy_audio
        else ["-c:a", "aac", "-b:a", "192k", "-ar", "48000", "-ac", "2"]
    )
    threads = os.getenv("SUBS_THREADS", "2")
    cmd = [
        "ffmpeg", "-v", "error", "-y",
        "-i", str(video_path),
        "-map", "0:v:0", "-map", "0:a:0?",
        "-vf", vf,
        "-c:v", "libx264", "-preset", os.getenv("SUBS_PRESET", "veryfast"),
        "-crf", os.getenv("SUBS_CRF", "22"),
        "-maxrate", "4500k", "-bufsize", "9000k",
        "-threads", threads,
        "-pix_fmt", "yuv420p",
        *audio_args,
        "-movflags", "+faststart",
        str(out_path),
    ]
    async with _BURN_SEM:
        rc, err = await _run_ffmpeg(cmd, cancel_event=cancel_event, timeout_s=600.0)
    if rc != 0 or not out_path.is_file():
        log.warning("Subtitle burn failed (rc=%s): %s", rc, err[-400:])
        raise DownloadError("Не удалось наложить субтитры на это видео.")
    return out_path


async def add_russian_subtitles(
    video_path: Path,
    folder: Path,
    *,
    style: str = "dynamic",
    progress_cb: Optional[Callable[[str], object]] = None,
    cancel_event: Optional[asyncio.Event] = None,
) -> tuple[Path, dict]:
    """End-to-end: video -> speech STT -> RU translation (if foreign) -> dynamic ASS -> MP4."""
    vinfo = await probe_video(video_path)
    if not vinfo or not vinfo.get("width") or not vinfo.get("height"):
        raise DownloadError("Не удалось прочитать параметры видео.")
    audio_streams = vinfo.get("audio") or []
    if not audio_streams:
        raise DownloadError("В этом видео нет звуковой дорожки для субтитров.")
    dur = float(vinfo.get("duration") or 0.0)
    if dur > MAX_SUB_DURATION_S:
        raise DownloadError(f"Для субтитров поддерживаются видео до {int(MAX_SUB_DURATION_S // 60)} минут.")

    async def _prog(msg: str) -> None:
        if progress_cb is not None:
            res = progress_cb(msg)
            if asyncio.iscoroutine(res):
                await res

    await _prog("🎙 Распознаю речь…")
    audio_ogg = folder / "subs_audio.ogg"
    await extract_speech_audio(video_path, audio_ogg, cancel_event=cancel_event)
    words, lang = await _await_cancellable(transcribe_words(audio_ogg), cancel_event)

    out_w, out_h = _target_dimensions(int(vinfo["width"]), int(vinfo["height"]))
    vertical = out_h > out_w
    # If already Russian (by STT lang tag or Cyrillic heuristic), chunk tightly; else translate
    is_ru = (lang == "ru") or _looks_russian(words)
    if is_ru:
        phrases = group_words(words, vertical=vertical)
    else:
        await _prog("🌐 Перевожу субтитры на русский…")
        ctx_phrases = group_words(words, vertical=False, max_words=6, max_chars=46)
        phrases = await _await_cancellable(
            translate_phrases_to_ru(ctx_phrases, vertical=vertical), cancel_event
        )

    if not phrases:
        raise DownloadError("В этом видео не удалось распознать речь.")

    await _prog("✨ Рендерю динамические субтитры…")
    ass_path = folder / "subtitles.ass"
    ass_path.write_text(build_ass(phrases, width=out_w, height=out_h, style=style), encoding="utf-8")
    out_path = folder / f"{video_path.stem}_ru_subs.mp4"
    # Only stream-copy AAC audio so iOS Telegram never receives unplayable Opus-in-MP4
    audio_codec = str((audio_streams[0] or {}).get("codec_name") or "").lower()
    await burn_ass_subtitles(
        video_path, ass_path, out_path,
        out_width=out_w, out_height=out_h,
        copy_audio=(audio_codec == "aac"),
        cancel_event=cancel_event,
    )
    out_info = await probe_video(out_path) or vinfo
    return out_path, {
        "width": int(out_info.get("width") or out_w),
        "height": int(out_info.get("height") or out_h),
        "duration": int(round(float(out_info.get("duration") or dur or 1))),
        "lang": "ru" if is_ru else (lang or "auto"),
        "translated": not is_ru,
        "phrases": len(phrases),
        "style": style,
    }
