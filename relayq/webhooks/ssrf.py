"""Keeps users from aiming this server at itself or at its private network.

Users choose the URLs. Without these checks one of them could register
http://169.254.169.254/ and have our cloud credentials delivered to them.
"""

import asyncio
import ipaddress
import socket
from collections.abc import Awaitable, Callable

import httpx

Resolver = Callable[[str, int], Awaitable[list[str]]]

MAX_URL_LENGTH = 2048
PUBLIC_IPV6 = ipaddress.ip_network("2000::/3")


class UnsafeTarget(Exception):
    """The URL may not be used. The message is safe to show to the user."""


def is_public(address: str) -> bool:
    ip = ipaddress.ip_address(address)
    ip = getattr(ip, "ipv4_mapped", None) or ip
    # All public IPv6 addresses are in this one range. Outside of it are ways to
    # write private IPv4 addresses that is_global calls global, such as
    # 64:ff9b::a9fe:a9fe for 169.254.169.254.
    if ip.version == 6 and ip not in PUBLIC_IPV6:
        return False
    return ip.is_global and not ip.is_multicast


def parse_target(url: str, *, allow_insecure: bool) -> httpx.URL:
    """Check everything about the URL that can be checked without DNS.

    Delivery uses the returned object and never parses the text again. Two parsers
    that disagree about which part is the host are a classic way around such checks.
    """
    if len(url) > MAX_URL_LENGTH:
        raise UnsafeTarget(f"the URL is longer than {MAX_URL_LENGTH} characters")
    if not url.isprintable() or " " in url:
        raise UnsafeTarget("the URL contains spaces or control characters")
    try:
        parsed = httpx.URL(url)
    except httpx.InvalidURL as e:
        raise UnsafeTarget(f"not a valid URL: {e}") from e
    if not parsed.host:
        raise UnsafeTarget("the URL has no host")
    if parsed.userinfo:
        raise UnsafeTarget("the URL must not contain a user name or password")
    if allow_insecure:
        if parsed.scheme not in ("http", "https"):
            raise UnsafeTarget("the URL must start with http:// or https://")
    elif parsed.scheme != "https" or parsed.port not in (None, 443):
        raise UnsafeTarget("the URL must use https on port 443")
    return parsed


def host_of(url: httpx.URL) -> str:
    """The host as DNS and TLS need it: ASCII, and IPv6 without brackets."""
    return url.raw_host.decode("ascii")


async def resolve_host(host: str, port: int) -> list[str]:
    """Every address of the host, in the order in which to try them."""
    loop = asyncio.get_running_loop()
    found = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(address[0] for *_, address in found))


async def find_addresses(
    url: httpx.URL, *, allow_insecure: bool, resolve: Resolver = resolve_host
) -> list[str]:
    """Look up the host and refuse it if any of its addresses is not public.

    Connect to one of the returned addresses and not to the name: a second lookup
    could give a different answer.
    """
    host = host_of(url)
    try:
        addresses = await resolve(host, url.port or (443 if url.scheme == "https" else 80))
    except (OSError, UnicodeError) as e:
        raise UnsafeTarget(f"cannot find the host {host}") from e
    if not addresses:
        raise UnsafeTarget(f"cannot find the host {host}")
    if not allow_insecure and not all(map(is_public, addresses)):
        raise UnsafeTarget(f"{host} has an address that is not public")
    return addresses
