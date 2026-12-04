"""Reads a business's own website (httpx + BeautifulSoup) into compact, clean, bounded page summaries.
Website text is UNTRUSTED data: it is only ever passed on inside delimited data blocks."""
import asyncio
import json
import logging
import re
from dataclasses import asdict, dataclass, field
from urllib.parse import urljoin, urlsplit

import httpx
from bs4 import BeautifulSoup

from app.core.config import Settings
from app.core.logging import log
from app.crawler.extractor import reg_domain_of_url
from app.utils.fingerprint import clean_url, url_key
from app.utils.netsafe import host_resolves_public

logger = logging.getLogger(__name__)

# path/anchor hint -> weight. Highest-scoring pages are inspected first.
PAGE_HINTS = {"about": 10, "service": 10, "what-we-do": 8, "solution": 9, "product": 9, "industr": 8, "sector": 6,
              "case-stud": 7, "case_stud": 7, "portfolio": 5, "work": 4, "expertise": 6, "capabilit": 6, "offering": 6,
              "company": 4, "who-we-are": 6, "team": 4, "leadership": 4, "technolog": 4, "pricing": 2,
              "blog": 6, "news": 4, "article": 4, "insight": 4, "contact": 5}
_SCHEMA_TYPES = {"organization", "localbusiness", "corporation", "service", "product", "website", "professionalservice",
                 "softwareapplication", "offer", "itemlist"}
SOCIAL_HOSTS = ("linkedin.com", "twitter.com", "x.com", "facebook.com", "instagram.com", "youtube.com", "medium.com",
                "github.com", "tumblr.com", "pinterest.com", "reddit.com", "quora.com", "crunchbase.com")
_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_NOISE = ("script", "style", "noscript", "nav", "footer", "header", "aside", "form", "iframe", "svg", "template")


@dataclass
class PageInfo:
    url: str
    title: str | None = None
    meta_description: str | None = None
    og_site_name: str | None = None
    language: str | None = None
    h1: list[str] = field(default_factory=list)
    h2: list[str] = field(default_factory=list)
    h3: list[str] = field(default_factory=list)
    text: str = ""
    schema_org: list[dict] = field(default_factory=list)
    social_links: list[str] = field(default_factory=list)  # profile URLs the page itself links to
    emails: list[str] = field(default_factory=list)
    phones: list[str] = field(default_factory=list)


class SiteUnreachable(Exception):
    pass


def _clip(t: str | None, n: int) -> str | None:
    t = " ".join((t or "").split())
    return t[:n] or None


def _schema_compact(obj: dict) -> dict:
    out: dict = {"type": obj.get("@type")}
    for k in ("name", "description", "serviceType", "areaServed", "category", "slogan", "legalName", "alternateName", "telephone", "email"):
        v = obj.get(k)
        if isinstance(v, (str, int)):
            out[k] = str(v)[:300]
        elif isinstance(v, list):
            out[k] = [str(i.get("name") if isinstance(i, dict) else i)[:100] for i in v[:10]]
        elif isinstance(v, dict) and v.get("name"):
            out[k] = str(v["name"])[:100]
    addr = obj.get("address")
    if isinstance(addr, dict):
        out["address"] = {k: str(addr[k])[:80] for k in ("streetAddress", "addressLocality", "addressRegion", "postalCode", "addressCountry") if addr.get(k)}
    return {k: v for k, v in out.items() if v}


def _walk(node):
    if isinstance(node, dict):
        yield node
        for v in node.values():
            yield from _walk(v)
    elif isinstance(node, list):
        for v in node:
            yield from _walk(v)


def parse_page(html: str, url: str, max_text: int = 3500) -> PageInfo:
    soup = BeautifulSoup(html, "lxml")
    info = PageInfo(url=url, title=_clip(soup.title.string if soup.title else None, 200))
    md = soup.find("meta", attrs={"name": re.compile("^description$", re.I)})
    info.meta_description = _clip(md.get("content") if md else None, 400)
    og = soup.find("meta", attrs={"property": "og:site_name"})
    info.og_site_name = _clip(og.get("content") if og else None, 100)
    info.language = _clip(soup.html.get("lang") if soup.html else None, 16)
    for tag in soup.find_all("script", attrs={"type": lambda t: t and "ld+json" in t.lower()}):
        try:
            data = json.loads(tag.string or tag.get_text() or "")
        except ValueError:
            continue
        for obj in _walk(data):
            t = obj.get("@type")
            ts = {str(x).lower() for x in (t if isinstance(t, list) else [t])}
            if ts & _SCHEMA_TYPES and len(info.schema_org) < 8:
                info.schema_org.append(_schema_compact(obj))
    for a in soup.find_all("a", href=True):  # before the noise strip: contact details and social links live in header/footer
        href = a["href"].strip()
        low = href.lower()
        if low.startswith("mailto:") and len(info.emails) < 5:
            if (m := _EMAIL.search(href[7:])) and m.group(0).lower() not in info.emails:
                info.emails.append(m.group(0).lower())
        elif low.startswith("tel:") and len(info.phones) < 5:
            if (t := href[4:].strip()[:30]) and t not in info.phones:
                info.phones.append(t)
        elif low.startswith("http") and len(info.social_links) < 12:
            host = (urlsplit(href).hostname or "").removeprefix("www.")
            if any(host == h or host.endswith("." + h) for h in SOCIAL_HOSTS) and href not in info.social_links:
                info.social_links.append(href[:200])
    for name, n, cap in (("h1", 5, 150), ("h2", 12, 150), ("h3", 15, 120)):
        seen = []
        for h in soup.find_all(name):
            t = _clip(h.get_text(" ", strip=True), cap)
            if t and t not in seen:
                seen.append(t)
            if len(seen) >= n:
                break
        setattr(info, name, seen)
    for t in soup(_NOISE):
        t.decompose()
    root = soup.find("main") or soup.find("article") or soup.body or soup
    lines, seen_lines = [], set()
    for el in root.find_all(["p", "li", "h1", "h2", "h3", "h4", "td", "blockquote"]):
        line = " ".join(el.get_text(" ", strip=True).split())
        if len(line) >= 25 and line not in seen_lines:
            seen_lines.add(line)
            lines.append(line)
    info.text = " ".join(lines)[:max_text]
    return info


async def _guard(host: str, settings: Settings) -> None:
    if not settings.crawlee_allow_private_hosts and not await host_resolves_public(host):
        raise SiteUnreachable(f"blocked non-public host: {host}")


async def fetch_html(client: httpx.AsyncClient, url: str, settings: Settings, accept_xml: bool = False) -> tuple[str, str]:
    """GET with manual redirects (each hop re-validated), a size cap and a content-type check -> (final_url, body)."""
    for _ in range(5):
        await _guard(urlsplit(url).hostname or "", settings)
        async with client.stream("GET", url, timeout=settings.discovery_fetch_timeout_seconds, follow_redirects=False,
                                 headers={"User-Agent": "BacklinkFinderBot/1.0 (+business profiling)"}) as r:
            if 300 <= r.status_code < 400 and r.headers.get("location"):
                url = urljoin(url, r.headers["location"])
                if urlsplit(url).scheme not in ("http", "https"):
                    raise SiteUnreachable("redirect to non-http scheme")
                continue
            if r.status_code >= 400:
                raise SiteUnreachable(f"HTTP {r.status_code} for {url}")
            ctype = r.headers.get("content-type", "").lower()
            if not accept_xml and "html" not in ctype and ctype:
                raise SiteUnreachable(f"not HTML: {ctype}")
            body = bytearray()
            async for chunk in r.aiter_bytes():
                body += chunk
                if len(body) > settings.discovery_max_page_bytes:
                    break
            return url, bytes(body).decode(r.encoding or "utf-8", errors="replace")
    raise SiteUnreachable("too many redirects")


def _score(url: str, anchor: str = "") -> int:
    hay = (urlsplit(url).path + " " + anchor).lower()
    return max([w for k, w in PAGE_HINTS.items() if k in hay] or [0])


async def sitemap_urls(client: httpx.AsyncClient, base: str, settings: Settings, limit: int = 1500) -> list[str]:
    """URLs from robots.txt-declared sitemaps and /sitemap.xml, following sitemap indexes (bounded)."""
    roots: list[str] = []
    try:
        _, robots = await fetch_html(client, urljoin(base, "/robots.txt"), settings, accept_xml=True)
        roots += [m.strip() for m in re.findall(r"(?im)^\s*sitemap:\s*(\S+)", robots)]
    except (httpx.HTTPError, SiteUnreachable):
        pass
    roots += [urljoin(base, "/sitemap.xml"), urljoin(base, "/sitemap_index.xml")]
    out, queue, seen = [], list(dict.fromkeys(roots))[:6], set()
    while queue and len(out) < limit and len(seen) < 8:
        sm = queue.pop(0)
        if sm in seen:
            continue
        seen.add(sm)
        try:
            _, xml = await fetch_html(client, sm, settings, accept_xml=True)
        except (httpx.HTTPError, SiteUnreachable):
            continue
        locs = re.findall(r"<loc>\s*(?:<!\[CDATA\[)?\s*([^<\s\]]+)", xml[:1_500_000])
        if "<sitemapindex" in xml[:2000].lower():
            queue += locs[:5]
        else:
            out += locs
    return out[:limit]


async def extract_site(domain: str, settings: Settings, client: httpx.AsyncClient | None = None) -> list[PageInfo]:
    """Homepage + the most relevant internal pages (about/services/products/solutions/industries/case studies),
    discovered from navigation links and sitemaps. Never crawls the whole site."""
    own = client is None
    client = client or httpx.AsyncClient()
    try:
        home_html = home_url = None
        for cand in (f"https://{domain}/", f"https://www.{domain}/", f"http://{domain}/"):
            try:
                home_url, home_html = await fetch_html(client, cand, settings)
                break
            except (httpx.HTTPError, SiteUnreachable) as e:
                log(logger, "homepage fetch failed", level=logging.INFO, candidate=cand, error=str(e)[:120])
        if not home_html:
            raise SiteUnreachable(f"could not read the homepage of {domain}")
        site_dom = reg_domain_of_url(home_url)
        soup = BeautifulSoup(home_html, "lxml")
        cands: dict[str, int] = {}
        for a in soup.find_all("a", href=True):
            u = clean_url(urljoin(home_url, a["href"]))
            if u and reg_domain_of_url(u) == site_dom and (sc := _score(u, a.get_text(" ", strip=True))):
                cands[u] = max(cands.get(u, 0), sc + 3)  # navigation links outrank sitemap-only hits
        for u in await sitemap_urls(client, home_url, settings):
            cu = clean_url(u)
            if cu and reg_domain_of_url(cu) == site_dom and (sc := _score(cu)):
                cands.setdefault(cu, sc)
        chosen, keys = [], {url_key(home_url)}
        for u, _ in sorted(cands.items(), key=lambda kv: (-kv[1], len(kv[0]))):
            if url_key(u) not in keys:
                keys.add(url_key(u))
                chosen.append(u)
            if len(chosen) >= max(settings.discovery_max_pages_to_extract - 1, 0):
                break
        sem = asyncio.Semaphore(4)

        async def grab(u: str) -> PageInfo | None:
            async with sem:
                try:
                    final, html = await fetch_html(client, u, settings)
                    return parse_page(html, final)
                except (httpx.HTTPError, SiteUnreachable) as e:
                    log(logger, "page fetch failed", level=logging.INFO, url=u, error=str(e)[:120])
                    return None

        pages = [parse_page(home_html, home_url)] + [p for p in await asyncio.gather(*(grab(u) for u in chosen)) if p]
        return pages
    finally:
        if own:
            await client.aclose()


def render_for_llm(pages: list[PageInfo], max_chars: int) -> str:
    """Compact, delimited text. Each page gets an equal share of the budget; the whole thing is hard-capped."""
    share = max(max_chars // max(len(pages), 1), 800)
    blocks = []
    for p in pages:
        d = asdict(p)
        d["text"] = p.text[:max(share - 600, 300)]
        blocks.append(f'<website_page url="{p.url}">\n{json.dumps({k: v for k, v in d.items() if v and k != "url"}, ensure_ascii=False)}\n</website_page>')
    return "\n".join(blocks)[:max_chars]
