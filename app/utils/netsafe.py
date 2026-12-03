"""SSRF protection: never fetch private/loopback/link-local/metadata destinations, including via redirects."""
import asyncio
import ipaddress
import re
import socket
from urllib.parse import urlsplit

_BAD_SUFFIXES = (".local", ".localhost", ".internal", ".lan", ".home", ".corp", ".intranet")
_BAD_HOSTS = {"localhost", "metadata.google.internal", "metadata"}
# Only adult (18+) sites are refused; every other site may be crawled. Names are matched on host labels, not blindly
# as substrings, so "essex.ac.uk" or "sussex.com" are not caught.
_ADULT_SUBSTRINGS = ("porn", "xxx", "hentai", "xvideos", "xnxx", "xhamster", "redtube", "youporn", "pornhub", "brazzers",
                     "onlyfans", "fansly", "camgirl", "livejasmin", "chaturbate", "stripchat", "bongacams", "erotic", "nsfw",
                     "fetish", "escort")
_ADULT_TOKENS = {"sex", "adult", "nude", "nudes", "naked", "milf", "cams", "hookup", "hookups", "playboy", "xxx", "porno", "fuck"}
BLOCKED_CRAWL_DOMAINS: set[str] = set()  # nothing is blocked by name any more


def is_adult_host(host: str | None) -> bool:
    h = (host or "").lower().rstrip(".")
    if not h:
        return False
    if any(w in h for w in _ADULT_SUBSTRINGS):
        return True
    return any(t in _ADULT_TOKENS for t in re.split(r"[^a-z0-9]+", h))


SKIP_EXTENSIONS = (".pdf", ".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp", ".ico", ".zip", ".gz", ".rar", ".mp3", ".mp4",
                   ".avi", ".mov", ".css", ".js", ".json", ".xml", ".rss", ".doc", ".docx", ".xls", ".xlsx", ".ppt",
                   ".pptx", ".exe", ".dmg", ".apk", ".woff", ".woff2", ".ttf")


def ip_is_public(ip: str) -> bool:
    try:
        return ipaddress.ip_address(ip).is_global
    except ValueError:
        return False


def host_is_syntactically_safe(host: str | None) -> bool:
    """Cheap check (no DNS): rejects IP literals that are not public, localhost and internal-looking names."""
    if not host:
        return False
    h = host.lower().rstrip(".")
    if h in _BAD_HOSTS or h.endswith(_BAD_SUFFIXES) or "." not in h and ":" not in h:
        return False
    try:
        return ipaddress.ip_address(h.strip("[]")).is_global
    except ValueError:
        return True  # a name: resolved at fetch time


async def host_resolves_public(host: str) -> bool:
    """Resolves the name and requires EVERY address to be public (defeats DNS names that point inside)."""
    if not host_is_syntactically_safe(host):
        return False
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except OSError:
        return False
    return bool(infos) and all(ip_is_public(i[4][0]) for i in infos)


def crawlable_url(url: str) -> bool:
    """Syntactic gate for URLs we are willing to enqueue."""
    try:
        p = urlsplit(url)
    except ValueError:
        return False
    return (p.scheme in ("http", "https") and host_is_syntactically_safe(p.hostname) and not is_adult_host(p.hostname)
            and not p.path.lower().endswith(SKIP_EXTENSIONS) and len(url) <= 2000)
