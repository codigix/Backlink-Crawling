"""The one place that decides whether a destination URL belongs to a business. Pure and network-free.

A target is a hostname (the business domain, or an owner-declared alias / explicit subdomain). A URL matches when its hostname
IS the target or a subdomain of it, compared label by label, so `codigix.co.example.com`, `notcodigix.co` and
`example.com/?ref=codigix.co` never match `codigix.co`."""
import ipaddress
from collections.abc import Iterable
from urllib.parse import urlsplit

WEB_SCHEMES = ("http", "https")


def normalize_host(value: str | None) -> str | None:
    """Hostname of a bare host or URL: lower-case, no port, no trailing dot, IDNA (punycode), no leading www. None if unusable."""
    v = (value or "").strip().lower()
    if not v or len(v) > 2048 or any(c.isspace() for c in v):
        return None
    try:
        host = urlsplit(v if "://" in v else "//" + v).hostname
    except ValueError:
        return None
    if not host:
        return None
    host = host.rstrip(".")
    try:
        ipaddress.ip_address(host)
        return None  # an IP address is never a business domain
    except ValueError:
        pass
    try:
        host = host.encode("idna").decode("ascii")
    except UnicodeError:
        return None
    return host.removeprefix("www.") or None


def normalize_targets(values: Iterable[str]) -> frozenset[str]:
    return frozenset(h for v in values if (h := normalize_host(v)))


def is_target_business_link(destination_url: str | None, target_domains: frozenset[str] | set[str]) -> bool:
    """True when `destination_url` is an http(s) URL whose host is one of `target_domains` (normalized hostnames) or a subdomain of one."""
    if not destination_url or not target_domains:
        return False
    try:
        p = urlsplit(destination_url.strip())
        if p.scheme.lower() not in WEB_SCHEMES:  # mailto:, tel:, javascript:, relative paths ...
            return False
        port = p.port  # noqa: F841 - raises ValueError on a malformed port
    except ValueError:
        return False
    host = normalize_host(destination_url)
    if host is None:
        return False
    labels = host.split(".")
    return any(".".join(labels[i:]) in target_domains for i in range(len(labels)))
