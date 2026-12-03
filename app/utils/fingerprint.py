import hashlib
from urllib.parse import parse_qsl, urlencode, urlsplit

_TRACKING = {"gclid", "fbclid", "msclkid", "mc_cid", "mc_eid", "ref", "igshid"}


def clean_url(url: str) -> str | None:
    """URL as stored: trimmed, fragment removed. None if not a usable http(s) URL."""
    url = (url or "").strip()
    if not url:
        return None
    if "://" not in url:
        url = "https://" + url
    try:
        p = urlsplit(url)
        if p.scheme.lower() not in ("http", "https") or not p.hostname:
            return None
    except ValueError:
        return None
    return p._replace(fragment="").geturl()


def url_key(url: str) -> str:
    """Canonical form for identity: scheme-, www-, fragment-, trailing-slash-,
    query-order- and tracking-param-insensitive."""
    p = urlsplit(url if "://" in url else "https://" + url)
    host = (p.hostname or "").lower().removeprefix("www.")
    default = {"http": 80, "https": 443}.get(p.scheme.lower())
    if p.port and p.port != default:
        host += f":{p.port}"
    path = p.path.rstrip("/")
    q = sorted((k, v) for k, v in parse_qsl(p.query, keep_blank_values=True)
               if not k.lower().startswith("utm_") and k.lower() not in _TRACKING)
    return f"{host}{path}" + (f"?{urlencode(q)}" if q else "")


def backlink_fingerprint(source_url: str, destination_url: str, link_type: str = "href") -> str:
    """Stable identity of a link. Follow/nofollow and anchor are deliberately NOT part of it:
    they change over time or differ between providers and are tracked as observations."""
    lt = (link_type or "a").lower()
    lt = "a" if lt in ("href", "anchor", "link", "text") else lt  # providers name an ordinary <a> link in different ways
    raw = "\n".join((url_key(source_url), url_key(destination_url), lt))
    return hashlib.sha256(raw.encode()).hexdigest()


def normalize_anchor(text: str | None) -> str | None:
    """Whitespace-collapsed, lower-cased anchor text (None when empty)."""
    t = " ".join((text or "").split()).lower()
    return t or None


def occurrence_key(anchor_norm: str | None, link_kind: str, rel_tokens: list[str], image_url: str | None, placement: str) -> str:
    """Stable discriminator for one of several distinct links from the same page to the same destination.
    Built from what the DOM shows (anchor, kind, rel, image, placement), never from random values."""
    raw = "\n".join((anchor_norm or "", link_kind, ",".join(sorted(rel_tokens)), url_key(image_url) if image_url else "", placement))
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def occurrence_fingerprint(base_fingerprint: str, occ_key: str) -> str:
    return hashlib.sha256(f"{base_fingerprint}\n{occ_key}".encode()).hexdigest()


def anchor_key(text: str | None) -> str:
    """Fixed-length key of the normalized anchor ('' for no anchor). Part of a competitor backlink's identity: the provider returns
    several coexisting links with different anchors from one page to one destination, and they are distinct backlinks."""
    n = normalize_anchor(text)
    return hashlib.sha256(n.encode()).hexdigest()[:16] if n else ""
