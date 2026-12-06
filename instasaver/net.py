"""Public-only, DNS-pinned, high-throughput HTTP networking & SSRF-safe proxy."""
from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import socket
import time
from typing import Optional
from urllib.parse import urljoin, urlsplit

import aiohttp
from aiohttp.abc import AbstractResolver

_DNS_TTL = 60.0
_DNS_MAX_ENTRIES = 512
_DNS_CACHE: dict[tuple[str, int], tuple[float, list[str]]] = {}
_PIPE_CHUNK = 262144  # 256 KiB


def clear_dns_cache() -> None:
    _DNS_CACHE.clear()


def _is_public_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return _is_public_ip(ip.ipv4_mapped)
    return bool(
        ip.is_global
        and not (
            ip.is_multicast
            or ip.is_reserved
            or ip.is_private
            or ip.is_loopback
            or ip.is_link_local
            or ip.is_unspecified
        )
    )


def validate_url(url: str) -> str:
    u = urlsplit(url)
    if u.scheme not in ('http', 'https') or not u.hostname or u.username or u.password:
        raise ValueError('Нужна обычная ссылка http:// или https://.')
    if u.port not in (None, 80, 443) or any(ord(c) < 33 for c in url):
        raise ValueError('Эту ссылку нельзя открыть.')
    host = u.hostname.lower().rstrip('.')
    if host == 'localhost' or host.endswith(('.local', '.internal', '.localhost')):
        raise ValueError('Локальные адреса не поддерживаются.')
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        if not _is_public_ip(ip):
            raise ValueError('Локальные адреса не поддерживаются.')
    return url


async def public_addresses(host: str, port: int) -> list[str]:
    if port not in (80, 443):
        raise ValueError('Port blocked')
    key = (host.lower().rstrip('.'), int(port))
    now = time.monotonic()
    cached = _DNS_CACHE.get(key)
    if cached is not None and cached[0] > now:
        return cached[1]
    addresses = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    if not addresses or any(not _is_public_ip(ipaddress.ip_address(x[4][0])) for x in addresses):
        raise ValueError('Non-public destination blocked')
    resolved = sorted(set(x[4][0] for x in addresses), key=lambda value: ipaddress.ip_address(value).version)
    if len(_DNS_CACHE) >= _DNS_MAX_ENTRIES:
        _DNS_CACHE.pop(next(iter(_DNS_CACHE)))
    _DNS_CACHE[key] = (now + _DNS_TTL, resolved)
    return resolved


async def public_address(host: str, port: int) -> str:
    return (await public_addresses(host, port))[0]


class SafeResolver(AbstractResolver):
    """In-process aiohttp DNS resolver that enforces the exact public-IP/port SSRF boundary
    with 60 s caching and zero localhost proxy hop."""

    async def resolve(self, host: str, port: int = 0, family: int = socket.AF_UNSPEC) -> list[dict]:
        p = int(port or 443)
        addrs = await public_addresses(host, p)
        results = []
        for addr in addrs:
            ip = ipaddress.ip_address(addr)
            fam = socket.AF_INET6 if ip.version == 6 else socket.AF_INET
            if family not in (socket.AF_UNSPEC, fam):
                continue
            results.append({
                'hostname': host,
                'host': addr,
                'port': p,
                'family': fam,
                'proto': socket.IPPROTO_TCP,
                'flags': socket.AI_NUMERICHOST,
            })
        if not results:
            raise ValueError('Non-public destination blocked')
        return results

    async def close(self) -> None:
        pass


def _tune_socket(writer: asyncio.StreamWriter) -> None:
    try:
        sock = writer.get_extra_info('socket')
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        transport = writer.transport
        if transport is not None and hasattr(transport, 'set_write_buffer_limits'):
            transport.set_write_buffer_limits(high=512 * 1024, low=128 * 1024)
    except OSError:
        pass


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    while data := await reader.read(_PIPE_CHUNK):
        writer.write(data)
        await writer.drain()


async def proxy_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    remote: Optional[asyncio.StreamWriter] = None
    try:
        _tune_socket(writer)
        header = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), 20)
        lines = header.decode('latin1').split('\r\n')
        method, target, version = lines[0].split(' ', 2)
        if method == 'CONNECT':
            u = urlsplit('https://' + target)
            host, port = u.hostname, u.port or 443
        else:
            validate_url(target)
            u = urlsplit(target)
            if u.scheme != 'http':
                raise ValueError('TLS must use CONNECT')
            host, port = u.hostname, u.port or 80
        if not host:
            raise ValueError('Missing host')
        rr = None
        for address in await public_addresses(host, port):
            try:
                rr, remote = await asyncio.wait_for(
                    asyncio.open_connection(address, port, limit=_PIPE_CHUNK), 6
                )
                break
            except (OSError, asyncio.TimeoutError):
                continue
        if remote is None or rr is None:
            raise OSError('Destination unavailable')
        _tune_socket(remote)
        if method == 'CONNECT':
            writer.write(b'HTTP/1.1 200 Connection established\r\n\r\n')
        else:
            path = (u.path or '/') + ('?' + u.query if u.query else '')
            headers = [l for l in lines[1:] if l and not l.lower().startswith(('proxy-', 'connection:', 'host:'))]
            request = (
                f'{method} {path} {version}\r\nHost: {u.netloc}\r\n'
                + '\r\n'.join(headers)
                + '\r\nConnection: close\r\n\r\n'
            )
            remote.write(request.encode('latin1'))
            await remote.drain()
        await writer.drain()
        tasks = [asyncio.create_task(pipe(reader, remote)), asyncio.create_task(pipe(rr, writer))]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED, timeout=1800)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    except (Exception, asyncio.CancelledError):
        pass
    finally:
        writer.close()
        if remote is not None:
            remote.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        if remote is not None:
            with contextlib.suppress(Exception):
                await remote.wait_closed()


async def start_proxy():
    server = await asyncio.start_server(proxy_client, '127.0.0.1', 0, limit=_PIPE_CHUNK)
    return server, f'http://127.0.0.1:{server.sockets[0].getsockname()[1]}'


class HttpPool:
    """Process-wide warm HTTP/1.1 (aiohttp + SafeResolver + DummyCookieJar) and
    HTTP/2 (curl_cffi + mandatory SSRF proxy + trust_env=False) pools."""

    def __init__(self, proxy: Optional[str] = None) -> None:
        self.proxy = proxy
        self._aio: Optional[aiohttp.ClientSession] = None
        self._curl = None

    @property
    def aio(self) -> aiohttp.ClientSession:
        if self._aio is None or self._aio.closed:
            connector = aiohttp.TCPConnector(
                resolver=SafeResolver(),
                limit=64,
                limit_per_host=16,
                keepalive_timeout=60,
                ttl_dns_cache=60,
            )
            self._aio = aiohttp.ClientSession(
                connector=connector,
                cookie_jar=aiohttp.DummyCookieJar(),
                timeout=aiohttp.ClientTimeout(total=900, connect=15, sock_read=45),
                headers={
                    'User-Agent': (
                        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                        'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36'
                    ),
                },
            )
        return self._aio

    @property
    def curl(self):
        if not self.proxy:
            raise RuntimeError('SSRF proxy required for curl_cffi')
        if self._curl is None:
            from curl_cffi import CurlOpt
            from curl_cffi.requests import AsyncSession
            self._curl = AsyncSession(
                impersonate='chrome',
                proxies={'http': self.proxy, 'https': self.proxy},
                trust_env=False,
                curl_options={CurlOpt.REDIR_PROTOCOLS_STR: b'http,https'},
                timeout=15,
                max_clients=32,
            )
        return self._curl

    async def safe_get(self, url: str, *, headers: Optional[dict] = None, max_redirects: int = 8,
                       timeout: Optional[aiohttp.ClientTimeout] = None):
        """Follow redirects manually, validating every hop with validate_url + SafeResolver.
        Strips sensitive Cookie/Authorization headers on cross-origin redirects."""
        cur = validate_url(url)
        cur_headers = dict(headers) if headers else None
        for _ in range(max_redirects + 1):
            resp = await self.aio.get(cur, headers=cur_headers, allow_redirects=False, timeout=timeout)
            if resp.status in (301, 302, 303, 307, 308):
                loc = resp.headers.get('Location')
                resp.release()
                if not loc:
                    raise aiohttp.ClientError('Redirect missing Location')
                nxt = validate_url(urljoin(cur, loc))
                if cur_headers:
                    u1, u2 = urlsplit(cur), urlsplit(nxt)
                    if (u1.scheme, u1.hostname, u1.port) != (u2.scheme, u2.hostname, u2.port):
                        cur_headers = {
                            k: v for k, v in cur_headers.items()
                            if k.lower() not in ('cookie', 'authorization')
                        }
                cur = nxt
                continue
            return resp
        raise aiohttp.ClientError('Too many redirects')

    async def resolve_redirect(self, url: str, *, max_hops: int = 8) -> str:
        """Resolve short links (instagram.com/share, vt.tiktok.com, pin.it, t.co, etc.)
        with full SSRF validation on every hop."""
        cur = validate_url(url)
        start_url = cur
        for _ in range(max_hops):
            try:
                async with self.aio.head(
                    cur, allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=8, connect=5),
                ) as r:
                    if r.status in (301, 302, 303, 307, 308) and r.headers.get('Location'):
                        cur = validate_url(urljoin(cur, r.headers['Location']))
                        continue
                    if r.status in (400, 403, 405, 501):
                        async with self.aio.get(
                            cur, allow_redirects=False,
                            timeout=aiohttp.ClientTimeout(total=8, connect=5),
                        ) as r2:
                            if r2.status in (301, 302, 303, 307, 308) and r2.headers.get('Location'):
                                cur = validate_url(urljoin(cur, r2.headers['Location']))
                                continue
                    break
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                break
        # Some share gateways (e.g. instagram.com/share/...) require Chrome TLS for 302 Location
        if cur == start_url and self.proxy:
            for _ in range(max_hops):
                try:
                    rc = await self.curl.get(cur, allow_redirects=False, discard_cookies=True, timeout=8)
                    loc = rc.headers.get('location') or rc.headers.get('Location')
                    if rc.status_code in (301, 302, 303, 307, 308) and loc:
                        cur = validate_url(urljoin(cur, loc))
                        continue
                    break
                except Exception:
                    break
        return cur

    async def close(self) -> None:
        if self._aio is not None and not self._aio.closed:
            await self._aio.close()
        self._aio = None
        if self._curl is not None:
            with contextlib.suppress(Exception):
                await self._curl.close()
            self._curl = None
