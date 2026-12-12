import asyncio
import logging
import random
import aiohttp

log = logging.getLogger(__name__)

_UPLOAD_METHODS = ('sendVideo', 'sendDocument', 'sendPhoto', 'sendAudio', 'sendMediaGroup')


def rich_html(text):
    return ''.join('<p>' + block.replace('\n', '<br>') + '</p>' for block in text.split('\n\n'))


class TelegramError(Exception):
    def __init__(self, code, description):
        self.code = code
        super().__init__(description)


class Telegram:
    def __init__(self, token, base):
        self.url = base.rstrip('/') + '/bot' + token + '/'
        connector = aiohttp.TCPConnector(limit=32, keepalive_timeout=60)
        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=1800, connect=20),
        )
        self.rich = True
        self.drafts = True

    async def close(self):
        await self.session.close()

    async def call(self, method, **params):
        for attempt in range(5):
            try:
                timeout = aiohttp.ClientTimeout(
                    total=1800 if method in _UPLOAD_METHODS else 75,
                    connect=20,
                )
                async with self.session.post(self.url + method, json=params, timeout=timeout) as r:
                    data = await r.json(content_type=None)
                if data.get('ok'):
                    return data['result']
                code = data.get('error_code', r.status)
                if code == 429:
                    await asyncio.sleep(data.get('parameters', {}).get('retry_after', 2) + random.random())
                    continue
                if code >= 500:
                    await asyncio.sleep(min(2 ** attempt, 15) + random.random())
                    continue
                raise TelegramError(code, data.get('description', 'Telegram error'))
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                # A send may have reached Telegram: never blindly duplicate a media upload.
                if method.startswith('send') and method not in ('sendChatAction', 'sendMessageDraft', 'sendRichMessageDraft'):
                    raise TelegramError(0, 'Не удалось подтвердить отправку. Проверьте сообщения перед повтором.') from None
                await asyncio.sleep(min(2 ** attempt, 15) + random.random())
        raise TelegramError(503, 'Telegram временно недоступен. Попробуйте чуть позже.')

    async def quiet(self, method, **params):
        try:
            return await self.call(method, **params)
        except TelegramError as e:
            log.info('Optional Telegram method %s failed: %s', method, e.code)

    async def message(self, chat, text, **params):
        if self.rich:
            try:
                return await self.call('sendRichMessage', chat_id=chat, rich_message={'html': rich_html(text)}, **params)
            except TelegramError as e:
                if e.code not in (400, 404):
                    raise
                self.rich = False
                log.warning('Rich messages unavailable; using HTML fallback')
        return await self.call('sendMessage', chat_id=chat, text=text, parse_mode='HTML', **params)

    async def reaction(self, chat, message, emoji):
        await self.quiet('setMessageReaction', chat_id=chat, message_id=message, reaction=[{'type': 'emoji', 'emoji': emoji}])

    async def draft(self, chat, job, text):
        if not self.drafts:
            return
        try:
            await self.call('sendRichMessageDraft', chat_id=chat, draft_id=job, rich_message={'html': rich_html(text)}, can_stop=True)
        except TelegramError as e:
            if e.code in (400, 404):
                self.drafts = False

    async def send_video_multipart(self, chat, path, filename='video.mp4', **params):
        """Upload a local video via multipart/form-data (for standard Cloud Bot API)."""
        form = aiohttp.FormData()
        form.add_field('chat_id', str(chat))
        for k, v in params.items():
            if v is None:
                continue
            if isinstance(v, bool):
                form.add_field(k, 'true' if v else 'false')
            else:
                form.add_field(k, str(v))
        with open(path, 'rb') as fh:
            form.add_field('video', fh, filename=filename, content_type='video/mp4')
            timeout = aiohttp.ClientTimeout(total=1800, connect=20)
            async with self.session.post(self.url + 'sendVideo', data=form, timeout=timeout) as r:
                try:
                    data = await r.json(content_type=None)
                except (aiohttp.ContentTypeError, ValueError):
                    raise TelegramError(r.status, f'Non-JSON Telegram response (HTTP {r.status})') from None
        if isinstance(data, dict) and data.get('ok'):
            return data['result']
        code = data.get('error_code', r.status) if isinstance(data, dict) else r.status
        desc = data.get('description', 'Telegram error') if isinstance(data, dict) else 'Telegram error'
        raise TelegramError(code, desc)
