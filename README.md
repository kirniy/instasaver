# Instasaver

Russian Telegram downloader, deployed at [@instasaver_tg_bot](https://t.me/instasaver_tg_bot).

Send a link. Media arrives **clean, with no caption**, so it forwards without junk:

- **Video** (default): streamable MP4, then the unchanged original as a document. Carousels arrive as native Telegram albums (up to 10 per album; oversized items as documents).
- **Оригинал**: original file(s) as documents; several files are zipped.
- **ZIP**: everything in one archive plus `caption.txt`.
- **Звук**: mp3 extracted from the video, with title/performer tags.

Files are named after the creator and post: `atlanta.night — HORRORLAND ATLANTA x BUSHIDO ZHO🎃.mp4` (handle for Instagram/TikTok/X, channel for YouTube; first caption line when the site title is generic; Unicode-safe, ≤160 bytes).

After the media comes a separate **post card**: creator (linked to their profile), display name, title, the full caption in an expandable quote (long captions continue in follow-ups), views/likes/comments/duration/date, plus «Открыть пост» and «Звук mp3» buttons.

Repeat links are **instant**: successful deliveries are cached by normalized URL (share junk like `igsh`, `vrfl`, `si`, `utm_*` stripped; youtu.be ≡ youtube.com) for 7 days and resent by Telegram `file_id`. Results fetched with the owner's cookies are cached privately for the owner only.

If owner cookies are expired, the worker retries anonymously (and vice versa), so a dead session never blocks public posts. `/cancel` and the cancel button terminate the current subprocess group. `/status` shows your queue.

Inspired by [Pablo Stanley's Yoinks](https://github.com/pablostanley/yoinks), using its yt-dlp + FFmpeg architecture and format preference approach. This is a separate Python Telegram service, not a wrapper around Yoinks' interactive terminal UI. Yoinks' MIT notice is retained in `LICENSE.yoinks`.

## Running deployment

- VPS: SSH alias `frankfurt2`, `/opt/instasaver`.
- Worker: `instasaver.service`, unprivileged `instasaver` user.
- Telegram: `instasaver-api` Docker container, Bot API **10.3**, pinned image digest.
- API is bound only to `127.0.0.1:8091`; no public webhook or inbound bot port.
- SQLite queue, update offsets and per-file delivery checkpoints: `/opt/instasaver/data/state.sqlite3`.
- Bot token: `/opt/instasaver/secrets/bot.env` (mode 600).
- Telegram application ID/hash: `/opt/instasaver/secrets/api.env` (mode 600).
- Site-specific cookies: `/opt/instasaver/secrets/cookies/` (mode 700 directory, 600 files).

```sh
ssh frankfurt2 'systemctl status instasaver --no-pager'
ssh frankfurt2 'journalctl -u instasaver -n 30 --no-pager'
ssh frankfurt2 'python3 /opt/instasaver/scripts/healthcheck.py'
ssh frankfurt2 'systemctl restart instasaver'
```

Both worker and API restart automatically on failure/reboot. A worker restart resumes queued/running jobs and skips files whose successful Telegram delivery was checkpointed. An upload with an ambiguous network result is not blindly retried: the bot asks the user to check the chat first. There is still a small unavoidable crash window between Telegram accepting a send and SQLite recording it; exactly-once delivery across the two services is not claimed.

## Yandex Music

Native engine (`instasaver/yamusic.py`), no yt-dlp: parse track/album/playlist links, `/music <запрос>` search, HMAC-signed `get-file-info`, then the signed CDN stream (works from any region).

- Sign: `base64(HMAC-SHA256(player.secretKey.web, ts+trackId+quality+codecs_joined+transport))[:-1]`; secret extracted from the music.yandex.ru web bundle (`7tvSmFbyf5hJnIHhCimDDD`, v4.1808).
- The API host `api.music.yandex.ru` is geo-restricted (403/451 from DE): all API calls go through `YANDEX_MUSIC_PROXY` (RU exit). The old `p93jhgh689SBReK6ghtw62` key used by many third-party downloaders is dead (403).
- Anonymous sessions only get a ~30 s `smart_preview`; a logged-in Yandex cookie (no Plus required) yields the full 192 kbps mp3. Cookie file: `secrets/cookies/yandex.txt` (owner-only, same flow as other sites). Without cookies the bot explains this instead of sending a fragment.
- Tracks are tagged with ID3v2 (title/artist/album/year/number/cover). Albums and playlists deliver up to 10 tracks; unavailable tracks are skipped and reported in the card metadata.
- Tunnels on frankfurt2: `ymusic-tunnel.service` (SSH `-L 18091` to Selectel Moscow) → `ya-connect-proxy.service` (CONNECT-only proxy, port 18090, RU exit).

## Local development

Requires Python 3.12+, FFmpeg/ffprobe, Node 20+ (YouTube JS challenge solver), and uv.

```sh
uv sync --frozen
uv run pytest -q
```

The production worker requires a **local-mode** Bot API server with the same absolute data path mounted. It passes `file://` paths for uploads; the hosted cloud Bot API is not a drop-in substitute.

Environment variables:

| Variable | Purpose |
|---|---|
| `BOT_TOKEN` | BotFather token, never committed |
| `OWNER_ID` | Telegram user ID allowed to use personal cookies |
| `BOT_API_URL` | Local API URL (production: `http://127.0.0.1:8091`) |
| `DATA_DIR` | Writable persistent queue and job directory |
| `SECRETS_DIR` | Read-only site cookie directory |
| `ALLOWED_USER_IDS` | Optional comma-separated allowlist; empty permits public downloads for everyone |
| `MAX_CONCURRENT_JOBS` | Concurrent download workers (default `3`, range `1–6`) |
| `PREVIEW_ALLOW_HEVC` | Set `1` (default) to stream-copy 8-bit `yuv420p` SDR HEVC (`hvc1`) without CPU re-encoding; set `0` to force H.264 transcode |
| `YANDEX_MUSIC_PROXY` | HTTP CONNECT proxy with a **Russian exit** for Yandex Music API calls (signed `get-file-info` is RU-geo-restricted; CDN stream URLs work from any region). On frankfurt2: `http://127.0.0.1:18091`, an SSH tunnel (`ymusic-tunnel.service`) to `ya-connect-proxy.service` on the Selectel Moscow box (`185.31.167.201:18090`) |
| `LADDER_URL` | Self-hosted [ladder](https://github.com/everywall/ladder) paywall proxy (12ft.io-style rules). On frankfurt2: `ladder.service` on `http://127.0.0.1:18092` with `/opt/ladder/rules` + custom `rules/custom/instasaver.yaml` (`useFlareSolverr: true` for JS-challenge domains) |
| `FLARESOLVERR_URL` | FlareSolverr (`/v1`) browser API for Cloudflare-fronted pages. On frankfurt2: docker container `flaresolverr` on `http://127.0.0.1:18093` |

## Article text (paywall)

When no media engine can play a link and the URL looks like an article, the bot resolves
readable text through a cascade: ladder -> FlareSolverr -> r.jina.ai, then sends it as
chunked messages (`instasaver/paywall.py`). Cloudflare sites work via FlareSolverr cookies;
DataDome sites (e.g. economist.com) escalate to image captchas for datacenter IPs and are
reported honestly as unsupported.

Only the owner can use the imported Chrome cookies. Other users always download anonymously. Public Instagram, X/Twitter, Threads, and TikTok photo posts use fast zero-cookie native extractors first; other sites use in-process `yt-dlp` (with a per-cookie-file circuit breaker that skips expired cookies automatically and recovers as soon as a fresh file is uploaded) and `gallery-dl` fallback.

## Cookie refresh

The owner authorized importing media-platform cookies from this Mac's Chrome session. Cookie values are never printed. To refresh locally:

```sh
uv run scripts/export_cookies.py work/cookies Default
scp work/cookies/*.txt frankfurt2:/opt/instasaver/secrets/cookies/
ssh frankfurt2 'chown instasaver:instasaver /opt/instasaver/secrets/cookies/*.txt; chmod 600 /opt/instasaver/secrets/cookies/*.txt'
```

No restart is required. Cookies expire and sites may require a fresh login or challenge; no downloader can guarantee permanent access to every link. The bot reports those failures in Russian rather than hanging indefinitely. Private/unavailable/DRM content and site/IP blocks are not guaranteed to download.

## Deployment and updates

Use system Python on the server; do not create a service venv pointing into `/root/.local/share/uv`, because the service cannot traverse root's home.

1. Create the `instasaver` system user and `/opt/instasaver/{data,api,api/tmp,secrets,secrets/cookies}` with service ownership; secrets directories mode 700.
2. Sync source, `pyproject.toml`, `uv.lock`, scripts, and deployment files. Exclude `work`, `.venv`, `.git`, `data`, and `secrets`.
3. Install secrets out of band. `bot.env` needs `BOT_TOKEN` and `OWNER_ID`; `api.env` needs `TELEGRAM_API_ID` and `TELEGRAM_API_HASH`.
4. Run `uv sync --frozen --no-dev --python /usr/bin/python3` inside `/opt/instasaver`.
5. Run `sh deploy/start-api.sh`. This works without Docker Compose; `deploy/compose.yaml` is an alternative for systems with the Compose plugin.
6. Install `deploy/instasaver.service` to `/etc/systemd/system/`, then `systemctl daemon-reload && systemctl enable --now instasaver`.
7. Run the health check and send a real link through the bot.

For extractor updates, update yt-dlp/gallery-dl in a checkout, run tests and real YouTube/Instagram smoke downloads, then deploy the updated lockfile. Production does not self-install untested updates.

## Boundaries and resource limits

- Up to 3 concurrent downloads per VPS (`MAX_CONCURRENT_JOBS`); up to 8 queued links per user, 40 globally, 60 links/user/hour; in-flight deduplication coalesces identical URLs and cache hits replay on a separate fast lane.
- Maximum delivered file/ZIP: 1.95 GB, below Telegram local API's 2 GB limit, with a shared collective byte budget across concurrent carousel slides.
- Up to 20 files per post. Full profiles, live streams, and entire YouTube playlists are intentionally not bulk-downloaded.
- Six GB free-disk reserve before new work; per-process disk guards and a process-wide concurrency cap of 2 on `libx264` transcodes keep memory within systemd's `MemoryMax=1500M`. Files are not kept as a permanent archive.
- All HTTP/1.1 (`aiohttp` with `SafeResolver` and `DummyCookieJar`), HTTP/2 (`curl_cffi` with `trust_env=False` and `discard_cookies=True`), `yt-dlp`, and `gallery-dl` traffic enforces a strict public-address-only boundary (ports 80 and 443 only; loopback, private, link-local, multicast, and reserved/NAT64 ranges are blocked, including on every redirect hop). Cross-origin redirects strip `Cookie` and `Authorization` headers.
- A pure-Python ISO-BMFF prober (`mp4fast.py`) validates MP4 layout, codecs, bit depth, rotation, pixel aspect ratio, and SDR color transfer in ~0.1 ms to allow zero-copy delivery when the source is already streamable. FFmpeg always runs with `-protocol_whitelist file,pipe -format_whitelist SAFE_FORMATS`, respects rotation and sample aspect ratio, and writes `+faststart`.
- Originals are never transcoded. Preview conversion is separate.
- Temporary downloads are deleted after success/failure/cancel, including terminal paths where notification delivery fails. A janitor runs at startup and every five minutes: it deletes terminal job artifacts and hour-old orphan folders, preserves active/resumable work, and expires abandoned jobs after 24 hours. SQLite WAL is checkpointed. Queue history is retained for 24 hours; processed incoming message bodies are discarded.
- Shared VPS services are untouched. Worker/API have CPU and memory limits.

## API references

[Official Bot API](https://core.telegram.org/bots/api): `sendVideo`, `sendDocument`, `setMessageReaction`, `sendRichMessage`, `sendRichMessageDraft`, `getUpdates`. Rich HTML uses explicit paragraphs/line breaks. Draft IDs are stable and stop-generation updates cancel their corresponding job. Durable status messages remain available while transient drafts expire. HTTP 429 honors `retry_after`; HTML fallback is available if rich messages are unsupported.

The avatar was generated with the built-in imagegen tool. Its prompt is saved in `assets/avatar-prompt.txt`; it and the Russian profile text were installed through Telegram MCP/BotFather.
