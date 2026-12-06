# Verification — 2026-09-14

- 36 automated tests pass: private-IP/DNS restrictions, video rotation/sample-aspect handling, MP4 faststart, process cancellation, durable update/job deduplication, upload checkpoints, 429 backoff, ambiguous upload handling, rich HTML paragraphs, caption metadata, and orphan cleanup.
- Created and configured the bot, description, about text, avatar and settings through Telegram MCP, using the verified owner account and BotFather.
- Instagram Reel: 22,472,748-byte original. Telegram preview is 720×1280, 158 seconds, with `supports_streaming=True`; original delivered separately. Success reaction verified.
- YouTube: “Me at the zoo” downloaded and delivered as preview/original; separate ZIP mode passed.
- TikTok short link: downloaded and delivered as document.
- Instagram photo post: photo preview, original, and separate caption delivered. Downloaded returned ZIP via Telegram MCP and verified it contains the photo and `caption.txt` (558 characters including source URL); ZIP CRC test passes.
- Native document upload: 64,657,225-byte ZIP, original filename and application/zip MIME preserved.
- Large document upload: 928,670,970-byte ZIP successfully delivered through the local Bot API.
- Cancellation: pressed the inline cancel button during a large download; job entered `cancelled`, temporary directory removed, later jobs completed.
- Restart recovery: an interrupted pending Instagram task resumed after a service restart and completed.
- Live rich-message readback confirmed native `RichMessage` paragraphs and the Instagram caption heading, using a read-only Telegram MCP inspection tool.
- Test media directories removed from VPS. Worker and API remain running, poll health fresh, no queued/running jobs at final audit. `/opt/instasaver` approximately 52 MiB including its venv; Telegram API image approximately 46 MB. No retained media in the downloads directory.

Historical test failures are retained briefly in the job database: an obsolete Google sample URL returned HTTP 403; a large archive initially timed out connecting to its source. DNS address failover and bounded HTTP retries were added, and the large-archive test subsequently succeeded. These are not represented as permanently reliable source URLs.

No guarantee is made that every website, private post, DRM stream, or future expired cookie remains downloadable. The tested workflows above passed on Frankfurt2.

# Verification — 2026-10-14 (clean delivery update)

- 46 automated tests pass (new: creator/title naming for Instagram, X, YouTube and gallery-dl metadata, unsafe-name sanitizing, numbered carousels, URL cache keys, card escaping/splitting, private cache isolation).
- Live on Frankfurt2: Instagram Reel delivered as captionless video + original `atlanta.night — HORRORLAND ATLANTA x BUSHIDO ZHO🎃.mp4` + separate card; expired owner cookies fell back to anonymous automatically.
- Same reel via a different share link (`/reels/…?igsh=`) replayed instantly from cache with no download.
- Audio mode delivered `atlanta.night — HORRORLAND ATLANTA x BUSHIDO ZHO🎃.mp3` with card.
- Local Bot API accepted a mixed photo/video `sendMediaGroup` with `file://` paths (test messages deleted).

# Verification — 2026-12-06 (Turbo v2 architecture & reliability upgrade)

- Upgraded dependencies: `yt-dlp 2026.12.6`, `yt-dlp-ejs 0.9.0`, `gallery-dl 1.32.22`, `curl-cffi 0.17.0`, `aiohttp 3.14.5`, `pillow 13.0.0`.
- 62 automated tests pass locally (Python 3.14.9) and on `frankfurt2` (Python 3.13.5), covering strict SSRF/NAT64/multicast/redirect blocks, `curl_cffi` fail-closed proxy & `trust_env=False`, `DummyCookieJar`, single-line `yt-dlp` per-cookie domain scoping, `mp4fast` ISO-BMFF zero-copy & `.mov`/multi-track/HDR rejection, `fast_dl` parallel Range `os.pwrite` + safe `fd` draining + fallbacks + shared carousel budget, chunked Pillow thumbnails, Instagram Polaris/Embed race & merge, FxTwitter/VxTwitter/TikWM extractors, `CookieHealth` circuit breaker, canonical `url_key`, concurrent 3-worker execution, and private cache isolation.
- Independent adversarial code audit passed (**Approved**) after resolving all Critical, High, Medium, and Low findings.
- Live paired before-vs-after benchmark on `frankfurt2` (every output verified with `ffmpeg -v error -xerror -f null -` or Pillow `Image.verify()`):
  - Instagram 18-photo carousel (`DgfmtkziCwe`, 2.46 MB): OLD failed -> NEW **0.97 s** (`ig_polaris`, 18/18 photos downloaded in 0.047 s).
  - Instagram `/p/` video (`Df-WTs-soJE`, 2.44 MB): OLD failed -> NEW **0.48 s** (`ig_polaris`, zero-copy faststart).
  - Instagram Reel (`DgbJ9v7ocVO`, 4.85 MB): OLD failed -> NEW **0.55 s** (`ig_polaris`, zero-copy faststart).
  - Instagram 18+ club reel (`DgKdTbSIdUK`, 10.44 MB): OLD failed -> NEW **0.48 s** (`ig_polaris`, zero-copy faststart).
  - TikTok 1080p HEVC (`ZSs7vJaLS`, 3.62 MB): OLD 15.45 s (12.57 s CPU encode) -> NEW **1.31 s** (`ytdlp_inproc`, 0.103 s zero-copy `hvc1` faststart, **11.8x faster**).
  - X/Twitter 1080p video (61.53 MB): OLD 1.36 s -> NEW **0.37 s** (`fxtwitter` + 6-connection Range at ~366 MB/s, zero-copy faststart, **3.7x faster**).
  - YouTube anonymous & owner cookies (`SE1B3N_a7fE`): both **100% pass**, zero-copy faststart.
  - 4-link concurrent burst (18-photo IG + IG video + 1080p TikTok + 61.53 MB X video): OLD **2/4 in 17.02 s** -> NEW **4/4 in 1.15 s** (**14.8x faster** wall-clock with 2x more delivered posts).
