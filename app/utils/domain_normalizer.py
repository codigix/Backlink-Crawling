import ipaddress
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

import tldextract

# Bundled public-suffix snapshot (no network). Private suffixes included so that
# user.github.io is its own site, not part of github.io.
_extract = tldextract.TLDExtract(suffix_list_urls=(), cache_dir=None, include_psl_private_domains=True)
_LABEL = re.compile(r"^[a-z0-9_]([a-z0-9_-]{0,61}[a-z0-9_])?$")


class InvalidDomainError(ValueError):
    pass


@dataclass(frozen=True)
class NormalizedDomain:
    host: str  # hostname without leading "www."
    registered_domain: str  # public-suffix aware, e.g. example.co.uk


def normalize_domain(value: str) -> NormalizedDomain:
    v = (value or "").strip()
    if not v or len(v) > 2048 or re.search(r"\s", v):
        raise InvalidDomainError("empty or malformed value")
    if "://" in v:
        if urlsplit(v).scheme.lower() not in ("http", "https"):
            raise InvalidDomainError("only http/https URLs are accepted")
    else:
        v = "//" + v
    try:
        parts = urlsplit(v)
        host = parts.hostname
        if parts.username is not None:
            raise InvalidDomainError("credentials in URL are not accepted")
        parts.port  # noqa: B018 - raises ValueError on a malformed port
    except ValueError as e:
        raise InvalidDomainError(str(e)) from e
    if not host:
        raise InvalidDomainError("no hostname found")
    host = host.rstrip(".").lower()
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        raise InvalidDomainError("IP addresses are not supported")
    try:
        host = host.encode("idna").decode("ascii")
    except UnicodeError as e:
        raise InvalidDomainError("invalid internationalized hostname") from e
    if len(host) > 253 or not all(_LABEL.match(p) for p in host.split(".")):
        raise InvalidDomainError("invalid hostname")
    registered = _extract(host).top_domain_under_public_suffix
    if not registered:
        raise InvalidDomainError("hostname has no valid public suffix")
    return NormalizedDomain(host=host.removeprefix("www."), registered_domain=registered)


def registered_domain_of(url_or_host: str) -> str | None:
    try:
        return normalize_domain(url_or_host).registered_domain
    except InvalidDomainError:
        return None
