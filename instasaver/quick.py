"""Embedded Quick-Share HTTP server for Instasaver:
- Apple iOS / iPadOS / macOS signed Shortcut download + 1-tap `shortcuts://` pairing
- Android native PWA Web Share Target (`manifest.webmanifest`, `sw.js`, `/share/{token}`)
- Desktop CSP-proof Bookmarklet + instant `/api/ingest` JSON endpoint
"""
from __future__ import annotations

import html
import json
import logging
import os
from pathlib import Path
from typing import Optional
from urllib.parse import quote

from aiohttp import web

log = logging.getLogger('instasaver.quick')

ASSETS_DIR = Path(__file__).resolve().parent.parent / 'assets'
ICONS_DIR = ASSETS_DIR / 'icons'
SHORTCUT_FILE = ASSETS_DIR / 'Instasaver.shortcut'
DEFAULT_ICLOUD_SHORTCUT_URL = 'https://www.icloud.com/shortcuts/a4ccafc4737946a0b4c7027f8d3feb5c'

_ALLOWED_ICONS = {
    'favicon.png',
    'icon-180.png',
    'icon-192.png',
    'icon-512.png',
    'icon-maskable-512.png',
}

_SEC_HEADERS = {
    'Referrer-Policy': 'no-referrer',
    'X-Content-Type-Options': 'nosniff',
    'X-Frame-Options': 'DENY',
    'Cache-Control': 'no-store',
}

_SW_JS = """self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (e) => e.waitUntil(self.clients.claim()));
self.addEventListener('fetch', () => {});
"""


def _js_safe(val: object) -> str:
    """Serialize JSON safely for embedding inside HTML <script> blocks (blocks </script> XSS)."""
    return (
        json.dumps(val, ensure_ascii=False)
        .replace('<', '\\u003c')
        .replace('>', '\\u003e')
        .replace('&', '\\u0026')
        .replace('\u2028', '\\u2028')
        .replace('\u2029', '\\u2029')
    )


def _setup_html(token: str, base_url: str, bot_username: str) -> str:
    tok_js = _js_safe(token)
    bot_user = bot_username.lstrip('@') or 'instasaver_kirniy_bot'
    bot_link = f'https://t.me/{html.escape(bot_user)}'
    pair_url = f'shortcuts://run-shortcut?name=Instasaver&input=text&text={quote("PAIR:" + token, safe="")}'
    import_url = os.getenv('SHORTCUT_ICLOUD_URL', DEFAULT_ICLOUD_SHORTCUT_URL).strip() or DEFAULT_ICLOUD_SHORTCUT_URL
    bookmarklet_href = (
        "javascript:(()=>{const u=encodeURIComponent(location.href);"
        f"window.open({json.dumps(base_url.rstrip('/') + '/share/' + token + '?popup=1&url=')}+u,"
        "'instasaver','width=380,height=260,noopener');})();"
    )

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
  <meta name="theme-color" content="#0127E2">
  <meta name="referrer" content="no-referrer">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-title" content="Instasaver">
  <title>Instasaver: Быстрая отправка</title>
  <link rel="icon" type="image/png" href="/assets/favicon.png">
  <link rel="apple-touch-icon" sizes="180x180" href="/assets/icon-180.png">
  <link rel="manifest" href="/manifest/{html.escape(token)}.webmanifest">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {{
      --bg: #F5F7FB;
      --surface: #FFFFFF;
      --surface-soft: #EEF2FA;
      --ink: #0B0F1A;
      --muted: #566076;
      --line: #E2E7F2;
      --brand: #0127E2;
      --brand-hover: #0020C2;
      --brand-soft: #E9EEFF;
      --ok: #088F4E;
      --ok-soft: #E7F7EE;
      --err: #C92A2A;
      --err-soft: #FDECEC;
      --radius: 20px;
      --text-lg: 1.125rem;
      --text-md: 1rem;
      --text-sm: 0.875rem;
    }}
    * {{ box-sizing: border-box; }}
    html, body {{
      margin: 0;
      padding: 0;
      background: var(--bg);
      color: var(--ink);
      font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'SF Pro Display', system-ui, sans-serif;
      font-variant-numeric: tabular-nums;
      -webkit-font-smoothing: antialiased;
    }}
    .wrap {{
      max-width: 560px;
      margin: 0 auto;
      padding: 28px 20px 56px;
    }}
    .brand-bar {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 28px;
    }}
    .brand-id {{
      display: flex;
      align-items: center;
      gap: 14px;
      text-decoration: none;
      color: var(--ink);
    }}
    .emblem {{
      width: 52px;
      height: 52px;
      border-radius: 14px;
      box-shadow: 0 10px 24px rgba(1, 39, 226, 0.22);
      flex-shrink: 0;
    }}
    .brand-name {{
      font-size: 1.25rem;
      font-weight: 800;
      letter-spacing: -0.03em;
      line-height: 1.1;
    }}
    .brand-bot {{
      font-size: var(--text-sm);
      color: var(--muted);
      margin-top: 2px;
    }}
    .bot-link {{
      font-size: var(--text-sm);
      font-weight: 600;
      color: var(--brand);
      text-decoration: none;
      padding: 8px 12px;
      border-radius: 10px;
      transition: background-color 160ms cubic-bezier(0.22, 1, 0.36, 1);
    }}
    .bot-link:hover {{ background: var(--brand-soft); }}
    h1 {{
      font-size: clamp(2rem, 6.5vw, 2.75rem);
      font-weight: 800;
      letter-spacing: -0.035em;
      line-height: 1.06;
      margin: 0 0 12px;
    }}
    .subtitle {{
      font-size: var(--text-md);
      line-height: 1.5;
      color: var(--muted);
      margin: 0 0 24px;
      max-width: 48ch;
    }}
    .seg {{
      display: grid;
      grid-template-columns: repeat(3, 1fr);
      gap: 4px;
      padding: 4px;
      background: var(--surface-soft);
      border-radius: 14px;
      margin-bottom: 20px;
    }}
    .seg button {{
      border: 0;
      background: transparent;
      color: var(--muted);
      font: inherit;
      font-size: var(--text-sm);
      font-weight: 600;
      padding: 10px 8px;
      border-radius: 10px;
      cursor: pointer;
      transition: background-color 180ms cubic-bezier(0.22, 1, 0.36, 1), color 180ms cubic-bezier(0.22, 1, 0.36, 1), box-shadow 180ms cubic-bezier(0.22, 1, 0.36, 1);
    }}
    .seg button[aria-selected="true"] {{
      background: var(--surface);
      color: var(--ink);
      box-shadow: 0 2px 8px rgba(11, 15, 26, 0.08);
    }}
    .sheet {{
      background: var(--surface);
      border: 1px solid var(--line);
      border-radius: var(--radius);
      padding: 24px;
      box-shadow: 0 12px 32px rgba(11, 15, 26, 0.04);
    }}
    .panel {{ display: none; }}
    .panel.active {{ display: block; }}
    .step-list {{
      list-style: none;
      margin: 0;
      padding: 0;
      display: grid;
      gap: 20px;
    }}
    .step {{
      display: grid;
      grid-template-columns: 32px 1fr;
      gap: 14px;
      align-items: start;
    }}
    .step-num {{
      width: 32px;
      height: 32px;
      border-radius: 10px;
      background: var(--brand-soft);
      color: var(--brand);
      font-weight: 700;
      font-size: var(--text-sm);
      display: flex;
      align-items: center;
      justify-content: center;
      margin-top: 2px;
    }}
    .step h2 {{
      font-size: var(--text-lg);
      font-weight: 700;
      letter-spacing: -0.02em;
      margin: 0 0 6px;
      line-height: 1.25;
    }}
    .step p {{
      font-size: var(--text-md);
      line-height: 1.5;
      color: var(--muted);
      margin: 0 0 14px;
    }}
    .btn-primary {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 8px;
      width: 100%;
      padding: 14px 18px;
      border-radius: 13px;
      border: 0;
      background: var(--brand);
      color: #FFFFFF;
      font: inherit;
      font-size: var(--text-md);
      font-weight: 600;
      text-decoration: none;
      cursor: pointer;
      transition: background-color 160ms cubic-bezier(0.22, 1, 0.36, 1), transform 140ms cubic-bezier(0.22, 1, 0.36, 1);
    }}
    .btn-primary:hover {{ background: var(--brand-hover); }}
    .btn-primary:active {{ transform: scale(0.985); }}
    .btn-secondary {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 8px;
      width: 100%;
      padding: 13px 18px;
      border-radius: 13px;
      border: 1px solid var(--line);
      background: var(--surface);
      color: var(--ink);
      font: inherit;
      font-size: var(--text-md);
      font-weight: 600;
      text-decoration: none;
      cursor: pointer;
      transition: background-color 160ms cubic-bezier(0.22, 1, 0.36, 1);
    }}
    .btn-secondary:hover {{ background: var(--surface-soft); }}
    .divider {{
      height: 1px;
      background: var(--line);
      margin: 22px 0;
    }}
    .note {{
      font-size: var(--text-sm);
      line-height: 1.5;
      color: var(--muted);
      margin: 14px 0 0;
    }}
    .note strong {{ color: var(--ink); font-weight: 600; }}
    .howto-title {{
      font-size: var(--text-sm);
      font-weight: 700;
      color: var(--ink);
      margin: 0 0 12px;
    }}
    .howto-list {{
      margin: 0;
      display: grid;
      gap: 10px;
    }}
    .howto-row {{
      display: grid;
      gap: 2px;
    }}
    .howto-list dt {{
      font-size: var(--text-sm);
      font-weight: 600;
      color: var(--ink);
    }}
    .howto-list dd {{
      margin: 0;
      font-size: var(--text-sm);
      line-height: 1.48;
      color: var(--muted);
    }}
    .howto-list dd strong {{ color: var(--ink); font-weight: 600; }}
    .bookmarklet {{
      display: inline-flex;
      align-items: center;
      gap: 10px;
      padding: 13px 20px;
      border-radius: 13px;
      background: var(--brand);
      color: #FFFFFF;
      font-weight: 600;
      font-size: var(--text-md);
      text-decoration: none;
      cursor: grab;
      box-shadow: 0 8px 20px rgba(1, 39, 226, 0.22);
    }}
    .bookmarklet img {{
      width: 22px;
      height: 22px;
      border-radius: 6px;
    }}
    .quick-form {{
      display: flex;
      gap: 8px;
      margin-top: 12px;
    }}
    .quick-form input {{
      flex: 1;
      min-width: 0;
      padding: 12px 14px;
      border-radius: 12px;
      border: 1px solid var(--line);
      background: var(--bg);
      color: var(--ink);
      font: inherit;
      font-size: var(--text-md);
    }}
    .quick-form input:focus {{
      outline: 2px solid var(--brand);
      outline-offset: -1px;
      background: var(--surface);
    }}
    .quick-form button {{
      padding: 12px 18px;
      border-radius: 12px;
      border: 0;
      background: var(--ink);
      color: #FFFFFF;
      font: inherit;
      font-size: var(--text-sm);
      font-weight: 600;
      cursor: pointer;
      white-space: nowrap;
      transition: opacity 150ms ease;
    }}
    .quick-form button:hover {{ opacity: 0.88; }}
    .status-line {{
      margin-top: 12px;
      padding: 11px 14px;
      border-radius: 12px;
      font-size: var(--text-sm);
      font-weight: 500;
      display: none;
    }}
    .status-line.ok {{ display: block; background: var(--ok-soft); color: var(--ok); }}
    .status-line.err {{ display: block; background: var(--err-soft); color: var(--err); }}
    .browser-hint {{
      margin-bottom: 18px;
      padding: 12px 14px;
      border-radius: 12px;
      background: var(--brand-soft);
      color: var(--brand);
      font-size: var(--text-sm);
      line-height: 1.45;
      display: none;
    }}
    @media (prefers-reduced-motion: reduce) {{
      *, *::before, *::after {{ transition: none !important; }}
    }}
  </style>
</head>
<body>
  <main class="wrap">
    <header class="brand-bar">
      <a class="brand-id" href="{bot_link}">
        <img class="emblem" src="/assets/icon-192.png" alt="Instasaver">
        <div>
          <div class="brand-name">Instasaver</div>
          <div class="brand-bot">@{html.escape(bot_user)}</div>
        </div>
      </a>
      <a class="bot-link" href="{bot_link}">Открыть бот</a>
    </header>

    <h1>Отправляйте видео прямо из меню «Поделиться»</h1>
    <p class="subtitle">Настройте один раз. Потом просто нажимайте «Поделиться» в Instagram, TikTok, YouTube или X, и файл сразу прилетит в ваш Telegram.</p>

    <div id="webviewHint" class="browser-hint">
      Откройте эту страницу в <strong>Safari</strong> (iPhone) или <strong>Chrome</strong> (Android), чтобы система разрешила установку кнопки.
    </div>

    <div class="seg" role="tablist" aria-label="Устройство">
      <button role="tab" id="tab-apple" aria-controls="panel-apple" aria-selected="true">iPhone / Mac</button>
      <button role="tab" id="tab-android" aria-controls="panel-android" aria-selected="false">Android</button>
      <button role="tab" id="tab-desktop" aria-controls="panel-desktop" aria-selected="false">Браузер</button>
    </div>

    <section class="sheet">
      <div id="panel-apple" class="panel active" role="tabpanel">
        <ol class="step-list">
          <li class="step">
            <div class="step-num">1</div>
            <div>
              <h2>Скопируйте ваш личный ключ</h2>
              <p>Одно нажатие. Он понадобится один раз при установке команды, после чего команда синхронизируется на iPhone, iPad и Mac.</p>
              <button type="button" id="copyTokenBtn" class="btn-primary">Скопировать личный ключ</button>
            </div>
          </li>
          <li class="step">
            <div class="step-num">2</div>
            <div>
              <h2>Добавьте команду Instasaver</h2>
              <p>Откроется Apple «Команды»: нажмите «Настроить команду», вставьте ключ и нажмите «Добавить».</p>
              <a class="btn-secondary" href="{html.escape(import_url)}">Добавить в «Команды»</a>
            </div>
          </li>
        </ol>
        <div class="divider"></div>
        <div class="howto">
          <div class="howto-title">Как отправлять с iPhone</div>
          <dl class="howto-list">
            <div class="howto-row">
              <dt>TikTok</dt>
              <dd>Нажмите <strong>Поделиться</strong> (стрелка справа) → пролистайте ряд вправо до <strong>Ещё (⋯)</strong> → выберите <strong>Instasaver</strong>.</dd>
            </div>
            <div class="howto-row">
              <dt>Instagram (Reels и посты)</dt>
              <dd>Нажмите <strong>Поделиться</strong> (самолётик) → внизу выберите <strong>Поделиться</strong> (иконка со стрелкой вверх) → выберите <strong>Instasaver</strong>.</dd>
            </div>
            <div class="howto-row">
              <dt>Закрепить наверху меню</dt>
              <dd>В системном окне «Поделиться» пролистайте вниз → <strong>Изменить действия</strong> (Edit Actions) → нажмите <strong>+</strong> рядом с <strong>Instasaver</strong>.</dd>
            </div>
            <div class="howto-row">
              <dt>Первый запуск</dt>
              <dd>iOS один раз спросит разрешение на отправку: нажмите <strong>Всегда разрешать</strong> (Always Allow).</dd>
            </div>
          </dl>
        </div>
        <p class="note"><strong>Лайфхак:</strong> команду Instasaver можно повесить на <strong>Action Button</strong> или двойное касание задней панели (Настройки / Универсальный доступ / Касание). Тогда достаточно скопировать ссылку и нажать кнопку.</p>
      </div>

      <div id="panel-android" class="panel" role="tabpanel">
        <ol class="step-list">
          <li class="step">
            <div class="step-num">1</div>
            <div>
              <h2>Установите кнопку в меню «Поделиться»</h2>
              <p>Устанавливается за 2 секунды прямо из Chrome без Google Play и APK. В меню «Поделиться» появится фирменная синяя иконка Instasaver.</p>
              <button type="button" id="installPwaBtn" class="btn-primary">Установить на Android</button>
            </div>
          </li>
          <li class="step">
            <div class="step-num">2</div>
            <div>
              <h2>Делитесь любым постом</h2>
              <p>В Instagram, TikTok, YouTube или X нажмите «Поделиться» и выберите Instasaver. Ссылка улетит в бот, а окно само закроется.</p>
            </div>
          </li>
        </ol>
        <p id="pwaFallback" class="note" style="display:none">Если кнопка не открыла окно установки, нажмите <strong>⋮</strong> в правом верхнем углу Chrome и выберите <strong>«Установить приложение»</strong> или <strong>«Добавить на главный экран»</strong>.</p>
      </div>

      <div id="panel-desktop" class="panel" role="tabpanel">
        <ol class="step-list">
          <li class="step">
            <div class="step-num">1</div>
            <div>
              <h2>Перетащите кнопку на панель закладок</h2>
              <p>Нажмите её на любой странице YouTube, Instagram, TikTok или X, чтобы сразу отправить ссылку в Telegram.</p>
              <a class="bookmarklet" href="{html.escape(bookmarklet_href)}" onclick="return false;" title="Перетащите на панель закладок">
                <img src="/assets/favicon.png" alt="">
                <span>В Instasaver</span>
              </a>
            </div>
          </li>
        </ol>
      </div>

      <div class="divider"></div>
      <div>
        <div style="font-size: var(--text-sm); font-weight: 600; color: var(--ink);">Быстрая проверка</div>
        <form id="testForm" class="quick-form">
          <input id="testUrl" type="url" placeholder="Вставьте любую ссылку для проверки" required>
          <button type="submit">Отправить</button>
        </form>
        <div id="statusBox" class="status-line" role="status"></div>
      </div>
    </section>

    <p class="note" style="margin-top: 18px; text-align: center;">
      Чтобы отозвать доступ с утерянного устройства, отправьте <strong>/quick</strong> в бот и сбросьте личную ссылку.
    </p>
  </main>

  <script>
    const TOKEN = {tok_js};

    // Tabs + auto-detect device platform
    const tabs = ['apple', 'android', 'desktop'];
    function selectTab(id) {{
      for (const t of tabs) {{
        document.getElementById('tab-' + t).setAttribute('aria-selected', String(t === id));
        document.getElementById('panel-' + t).classList.toggle('active', t === id);
      }}
    }}
    for (const t of tabs) {{
      document.getElementById('tab-' + t).addEventListener('click', () => selectTab(t));
    }}
    const ua = navigator.userAgent || '';
    if (/Android/i.test(ua)) selectTab('android');
    else if (/iPhone|iPad|iPod|Macintosh/i.test(ua)) selectTab('apple');
    else selectTab('desktop');

    if (/Telegram/i.test(ua)) {{
      document.getElementById('webviewHint').style.display = 'block';
    }}

    // 1-tap personal token copy for Apple Shortcut install question
    const copyBtn = document.getElementById('copyTokenBtn');
    if (copyBtn) {{
      copyBtn.addEventListener('click', async () => {{
        try {{
          await navigator.clipboard.writeText(TOKEN);
        }} catch (_) {{
          const ta = document.createElement('textarea');
          ta.value = TOKEN;
          ta.style.position = 'fixed';
          ta.style.opacity = '0';
          document.body.appendChild(ta);
          ta.select();
          document.execCommand('copy');
          ta.remove();
        }}
        copyBtn.textContent = 'Ключ скопирован ✓ Теперь шаг 2';
        copyBtn.style.background = 'var(--ok)';
      }});
    }}

    // Android PWA install registration
    if ('serviceWorker' in navigator) {{
      navigator.serviceWorker.register('/sw.js', {{ scope: '/' }}).catch(() => {{}});
    }}
    let deferredPrompt = null;
    const installBtn = document.getElementById('installPwaBtn');
    const pwaFallback = document.getElementById('pwaFallback');
    window.addEventListener('beforeinstallprompt', (e) => {{
      e.preventDefault();
      deferredPrompt = e;
    }});
    installBtn.addEventListener('click', async () => {{
      if (deferredPrompt) {{
        deferredPrompt.prompt();
        await deferredPrompt.userChoice;
        deferredPrompt = null;
      }} else {{
        pwaFallback.style.display = 'block';
      }}
    }});

    // Live test send
    const form = document.getElementById('testForm');
    const input = document.getElementById('testUrl');
    const box = document.getElementById('statusBox');
    form.addEventListener('submit', async (e) => {{
      e.preventDefault();
      box.className = 'status-line';
      box.textContent = '';
      try {{
        const res = await fetch('/api/ingest', {{
          method: 'POST',
          headers: {{
            'Authorization': 'Bearer ' + TOKEN,
            'Content-Type': 'application/json',
          }},
          body: JSON.stringify({{ url: input.value.trim(), source: 'setup_test' }}),
        }});
        const data = await res.json();
        box.textContent = data.message || (data.ok ? 'Отправлено в Telegram ✓' : 'Ошибка отправки');
        box.className = 'status-line ' + (data.ok ? 'ok' : 'err');
        if (data.ok) input.value = '';
      }} catch (_) {{
        box.textContent = 'Не удалось связаться с сервером. Попробуйте ещё раз.';
        box.className = 'status-line err';
      }}
    }});
  </script>
</body>
</html>"""


def _share_html(token: str, raw_shared: str, popup: bool, bot_username: str) -> str:
    tok_js = _js_safe(token)
    raw_js = _js_safe(raw_shared)
    popup_js = 'true' if popup else 'false'
    bot_user = bot_username.lstrip('@') or 'instasaver_kirniy_bot'
    bot_link = f'https://t.me/{html.escape(bot_user)}'
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
  <meta name="theme-color" content="#0127E2">
  <meta name="referrer" content="no-referrer">
  <title>Instasaver</title>
  <link rel="icon" type="image/png" href="/assets/favicon.png">
  <style>
    :root {{
      --bg: #F5F7FB;
      --surface: #FFFFFF;
      --ink: #0B0F1A;
      --muted: #566076;
      --brand: #0127E2;
      --ok: #088F4E;
      --err: #C92A2A;
    }}
    * {{ box-sizing: border-box; }}
    html, body {{
      margin: 0;
      height: 100%;
      background: var(--bg);
      color: var(--ink);
      font-family: -apple-system, BlinkMacSystemFont, 'Inter', system-ui, sans-serif;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 20px;
    }}
    .card {{
      width: 100%;
      max-width: 340px;
      background: var(--surface);
      border-radius: 22px;
      padding: 28px 24px;
      text-align: center;
      box-shadow: 0 16px 40px rgba(11, 15, 26, 0.08);
    }}
    .emblem {{
      width: 60px;
      height: 60px;
      border-radius: 16px;
      margin: 0 auto 16px;
      display: block;
      box-shadow: 0 10px 24px rgba(1, 39, 226, 0.24);
    }}
    h1 {{
      font-size: 1.2rem;
      font-weight: 700;
      margin: 0 0 8px;
      letter-spacing: -0.02em;
    }}
    p {{
      font-size: 0.95rem;
      color: var(--muted);
      margin: 0 0 20px;
      line-height: 1.45;
    }}
    .ok {{ color: var(--ok); }}
    .err {{ color: var(--err); }}
    .btn {{
      display: inline-block;
      padding: 12px 18px;
      border-radius: 12px;
      background: var(--brand);
      color: #FFFFFF;
      font-weight: 600;
      font-size: 0.95rem;
      text-decoration: none;
    }}
  </style>
</head>
<body>
  <div class="card">
    <img class="emblem" src="/assets/icon-192.png" alt="Instasaver">
    <h1 id="title">Отправляю в Telegram…</h1>
    <p id="desc">Секунду, передаю ссылку в бот.</p>
    <a class="btn" href="{bot_link}">Открыть Instasaver</a>
  </div>
  <script>
    (async () => {{
      const title = document.getElementById('title');
      const desc = document.getElementById('desc');
      const raw = {raw_js};
      if (!raw) {{
        title.textContent = 'Ссылка не найдена';
        title.className = 'err';
        desc.textContent = 'Поделитесь постом со ссылкой ещё раз.';
        return;
      }}
      try {{
        const res = await fetch('/api/ingest', {{
          method: 'POST',
          headers: {{
            'Authorization': 'Bearer ' + {tok_js},
            'Content-Type': 'application/json',
          }},
          body: JSON.stringify({{ text: raw, source: {popup_js} ? 'bookmarklet' : 'android_pwa' }}),
        }});
        const data = await res.json();
        if (data.ok) {{
          title.textContent = data.message || 'Отправлено в Telegram ✓';
          title.className = 'ok';
          desc.textContent = 'Видео уже скачивается и скоро появится в чате.';
          if ({popup_js}) {{
            setTimeout(() => window.close(), 1300);
          }}
        }} else {{
          title.textContent = 'Не получилось отправить';
          title.className = 'err';
          desc.textContent = data.message || 'Проверьте ссылку и попробуйте ещё раз.';
        }}
      }} catch (_) {{
        title.textContent = 'Нет связи с сервером';
        title.className = 'err';
        desc.textContent = 'Попробуйте отправить ещё раз.';
      }}
    }})();
  </script>
</body>
</html>"""


class QuickServer:
    """Lightweight aiohttp.web server embedded in the Instasaver event loop."""

    def __init__(self, app_instance, *, host: str = '127.0.0.1', port: int = 8093,
                 base_url: str = '', bot_username: str = 'instasaver_kirniy_bot') -> None:
        self.bot = app_instance
        self.host = host
        self.port = port
        self.base_url = (base_url or f'http://{host}:{port}').rstrip('/')
        self.bot_username = bot_username
        self._web = web.Application(client_max_size=32 * 1024)
        self._web.router.add_get('/health', self.handle_health)
        self._web.router.add_get('/sw.js', self.handle_sw)
        self._web.router.add_get('/assets/{name}', self.handle_asset)
        self._web.router.add_get('/download/Instasaver.shortcut', self.handle_shortcut)
        self._web.router.add_get('/s/{token}', self.handle_setup)
        self._web.router.add_get('/manifest/{token}.webmanifest', self.handle_manifest)
        self._web.router.add_get('/share/{token}', self.handle_share)
        self._web.router.add_get('/api/ping', self.handle_ping)
        self._web.router.add_post('/api/ingest', self.handle_ingest)
        self._runner: Optional[web.AppRunner] = None
        self._site: Optional[web.TCPSite] = None

    async def start(self) -> None:
        self._runner = web.AppRunner(self._web, access_log=None)
        try:
            await self._runner.setup()
            self._site = web.TCPSite(self._runner, self.host, self.port)
            await self._site.start()
        except BaseException:
            await self.close()
            raise
        log.info('Quick-Share server listening on http://%s:%d (%s)', self.host, self.port, self.base_url)

    async def close(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None
            self._site = None

    def _bearer_token(self, req: web.Request, body_token: str = '') -> str:
        auth = req.headers.get('Authorization', '').strip()
        if auth.lower().startswith('bearer '):
            return auth[7:].strip()
        return (body_token or '').strip()

    async def handle_health(self, req: web.Request) -> web.Response:
        return web.json_response({'ok': True})

    async def handle_sw(self, req: web.Request) -> web.Response:
        return web.Response(
            text=_SW_JS,
            content_type='application/javascript',
            headers={'Service-Worker-Allowed': '/', 'Cache-Control': 'no-cache'},
        )

    async def handle_asset(self, req: web.Request) -> web.StreamResponse:
        name = req.match_info['name']
        if name not in _ALLOWED_ICONS:
            raise web.HTTPNotFound()
        path = ICONS_DIR / name
        if not path.is_file():
            raise web.HTTPNotFound()
        return web.FileResponse(path, headers={'Cache-Control': 'public, max-age=86400'})

    async def handle_shortcut(self, req: web.Request) -> web.StreamResponse:
        if not SHORTCUT_FILE.is_file():
            raise web.HTTPNotFound()
        return web.FileResponse(
            SHORTCUT_FILE,
            headers={
                'Content-Type': 'application/x-apple-shortcut',
                'Content-Disposition': 'attachment; filename="Instasaver.shortcut"',
                'Cache-Control': 'public, max-age=300',
            },
        )

    async def handle_setup(self, req: web.Request) -> web.Response:
        token = req.match_info['token']
        if not self.bot.store.resolve_token(token):
            return web.Response(
                text='Ссылка устарела. Отправьте /quick в бот, чтобы получить новую.',
                status=404,
                content_type='text/plain',
                charset='utf-8',
                headers=_SEC_HEADERS,
            )
        return web.Response(
            text=_setup_html(token, self.base_url, self.bot_username),
            content_type='text/html',
            charset='utf-8',
            headers=_SEC_HEADERS,
        )

    async def handle_manifest(self, req: web.Request) -> web.Response:
        token = req.match_info['token']
        if not self.bot.store.resolve_token(token):
            raise web.HTTPNotFound()
        manifest = {
            'name': 'Instasaver',
            'short_name': 'Instasaver',
            'description': 'Сохраняйте видео и фото в Telegram прямо из меню «Поделиться».',
            'start_url': f'/s/{token}',
            'scope': '/',
            'display': 'standalone',
            'background_color': '#0127E2',
            'theme_color': '#0127E2',
            'icons': [
                {'src': '/assets/icon-192.png', 'sizes': '192x192', 'type': 'image/png', 'purpose': 'any'},
                {'src': '/assets/icon-512.png', 'sizes': '512x512', 'type': 'image/png', 'purpose': 'any'},
                {'src': '/assets/icon-maskable-512.png', 'sizes': '512x512', 'type': 'image/png', 'purpose': 'maskable'},
            ],
            'share_target': {
                'action': f'/share/{token}',
                'method': 'GET',
                'params': {
                    'title': 'title',
                    'text': 'text',
                    'url': 'url',
                },
            },
        }
        return web.Response(
            text=json.dumps(manifest, ensure_ascii=False),
            content_type='application/manifest+json',
            charset='utf-8',
            headers=_SEC_HEADERS,
        )

    async def handle_share(self, req: web.Request) -> web.Response:
        token = req.match_info['token']
        if not self.bot.store.resolve_token(token):
            return web.Response(
                text='Ссылка устарела. Отправьте /quick в бот, чтобы получить новую.',
                status=404,
                content_type='text/plain',
                charset='utf-8',
                headers=_SEC_HEADERS,
            )
        raw_parts = [
            req.query.get('url', ''),
            req.query.get('text', ''),
            req.query.get('title', ''),
        ]
        combined = ' '.join(p.strip() for p in raw_parts if p and p.strip())
        popup = req.query.get('popup') == '1'
        return web.Response(
            text=_share_html(token, combined, popup, self.bot_username),
            content_type='text/html',
            charset='utf-8',
            headers=_SEC_HEADERS,
        )

    async def handle_ping(self, req: web.Request) -> web.Response:
        token = self._bearer_token(req)
        if not self.bot.store.resolve_token(token):
            return web.json_response({'ok': False, 'message': 'Неверный или сброшенный ключ.'}, status=401, headers=_SEC_HEADERS)
        return web.json_response({'ok': True, 'bot': '@' + self.bot_username}, headers=_SEC_HEADERS)

    async def handle_ingest(self, req: web.Request) -> web.Response:
        try:
            body = await req.json()
            if not isinstance(body, dict):
                body = {}
        except Exception:
            body = {}
        token = self._bearer_token(req, str(body.get('token') or ''))
        ident = self.bot.store.resolve_token(token)
        if not ident:
            return web.json_response(
                {'ok': False, 'message': 'Ключ недействителен. Откройте /quick в боте и переподключитесь.'},
                status=401,
                headers=_SEC_HEADERS,
            )
        raw = str(body.get('url') or body.get('text') or '').strip()
        mode = body.get('mode')
        source = str(body.get('source') or 'quick')[:32]
        status_code, payload = await self.bot.enqueue_external(
            ident['user'], ident['chat'], raw, mode=mode, source=source,
        )
        return web.json_response(payload, status=status_code, headers=_SEC_HEADERS)
