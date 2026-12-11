"""Pure HTML -> backlink facts. No network, no database: easy to test, safe to run in any worker."""
import re
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from urllib.parse import unquote, urljoin, urlsplit

from bs4 import BeautifulSoup, Tag

from app.crawler.page_quality import is_js_shell
from app.crawler.pubdate import PublishedDate, extract_published
from app.utils.domain_normalizer import registered_domain_of
from app.utils.fingerprint import clean_url, normalize_anchor, occurrence_key, url_key
from app.utils.target_match import is_target_business_link, normalize_targets

_TOKEN_SPLIT = re.compile(r"[-_\s:]+")
_TAG_PLACEMENT = {"header": "HEADER", "footer": "FOOTER", "nav": "NAVIGATION", "aside": "SIDEBAR",
                  "article": "CONTENT", "main": "CONTENT"}
_ROLE_PLACEMENT = {"banner": "HEADER", "contentinfo": "FOOTER", "navigation": "NAVIGATION",
                   "complementary": "SIDEBAR", "main": "CONTENT", "article": "CONTENT"}
_CLASS_PLACEMENT = {"header": "HEADER", "masthead": "HEADER", "topbar": "HEADER", "footer": "FOOTER", "colophon": "FOOTER",
                    "nav": "NAVIGATION", "navbar": "NAVIGATION", "navigation": "NAVIGATION", "menu": "NAVIGATION",
                    "breadcrumb": "NAVIGATION", "breadcrumbs": "NAVIGATION", "sidebar": "SIDEBAR", "widget": "SIDEBAR",
                    "aside": "SIDEBAR", "content": "CONTENT", "article": "CONTENT", "entry": "CONTENT", "post": "CONTENT",
                    "prose": "CONTENT"}
_SITEWIDE_PLACEMENTS = ("HEADER", "FOOTER", "NAVIGATION", "SIDEBAR")
_SKIP_SCHEMES = ("javascript:", "mailto:", "tel:", "data:", "sms:", "#")


@lru_cache(maxsize=20000)
def _reg_domain(host: str) -> str | None:
    return registered_domain_of(host)


def reg_domain_of_url(url: str) -> str | None:
    host = urlsplit(url).hostname
    return _reg_domain(host.lower()) if host else None


@dataclass
class ExtractedLink:
    target_url: str
    tag: str  # a | form | iframe | frame
    link_kind: str  # TEXT | IMAGE | FORM | FRAME
    anchor_text: str | None
    anchor_norm: str | None
    rel_tokens: list[str]
    is_nofollow: bool
    is_sponsored: bool
    is_ugc: bool
    is_dofollow: bool
    placement: str
    image_url: str | None = None
    image_alt: str | None = None
    image_title: str | None = None
    context: str | None = None
    occ_key: str = ""
    occurrences_on_page: int = 1  # identical copies collapsed into this one
    siblings: int = 1  # distinct occurrences from this page to this same destination
    redirect_chain: list[dict] | None = None  # [{"url", "status"}...] when target_url is where a redirect ended


@dataclass
class OutLink:
    url: str
    anchor: str


@dataclass
class PageExtract:
    source_url: str
    title: str | None = None
    meta_description: str | None = None
    language: str | None = None
    canonical_url: str | None = None
    published: PublishedDate | None = None
    backlinks: list[ExtractedLink] = field(default_factory=list)
    redirect_candidates: list[ExtractedLink] = field(default_factory=list)  # shortener/tracking links: resolve, then maybe a backlink
    anchors_total: int = 0  # every <a>/<area> href seen (the audit trail's "anchors extracted")
    outlinks: list[OutLink] = field(default_factory=list)
    text_length: int = 0
    needs_js: bool = False
    redirect_candidates_truncated: bool = False  # more shortener/wrapper links than MAX_REDIRECT_CANDIDATES: the rest were not resolved


def classify_rel(rel) -> tuple[list[str], bool, bool, bool, bool]:
    """-> (tokens, nofollow, sponsored, ugc, dofollow). The three flags are independent of each other."""
    if isinstance(rel, str):
        rel = rel.split()
    tokens = sorted({t.lower() for t in (rel or []) if t})
    nf, sp, ugc = "nofollow" in tokens, "sponsored" in tokens, "ugc" in tokens
    return tokens, nf, sp, ugc, not (nf or sp or ugc)


def placement_of(el: Tag) -> str:
    """Nearest ancestor with a usable signal wins, so a <nav> inside <header> is NAVIGATION and an <article>
    inside a footer-less page is CONTENT. A page merely *having* a footer does not make everything FOOTER."""
    for anc in el.parents:
        name = getattr(anc, "name", None)
        if name in (None, "[document]", "html", "body"):
            continue
        if name in _TAG_PLACEMENT:
            return _TAG_PLACEMENT[name]
        if role := _ROLE_PLACEMENT.get((anc.get("role") or "").lower()):
            return role
        ident = " ".join([*(anc.get("class") or []), anc.get("id") or ""]).lower()
        toks = _TOKEN_SPLIT.split(ident)
        for tok in toks:
            if tok == "widget" and "elementor" in toks:  # Elementor wraps every block in "elementor-widget-*": a page-builder block, not a sidebar widget
                continue
            if tok in _CLASS_PLACEMENT:
                return _CLASS_PLACEMENT[tok]
    return "UNKNOWN"


_ROBOTS_BOTS = {"robots", "googlebot", "*"}  # directives addressed to other crawlers do not bind us


def page_nofollow(soup: BeautifulSoup, x_robots: str | None = None) -> bool:
    """True when the page itself says nofollow (meta robots/googlebot, or X-Robots-Tag). 'none' = noindex+nofollow; noindex alone is not."""
    values = [m.get("content") or "" for m in soup.find_all("meta", attrs={"name": re.compile(r"^(robots|googlebot)$", re.I)})]
    for v in values:
        if any(d.strip().lower() in ("nofollow", "none") for d in v.split(",")):
            return True
    bot = None  # X-Robots-Tag may start with a user-agent token ("googlebot: nofollow"); it applies to the entries that follow
    for tok in (x_robots or "").lower().split(","):
        m = re.match(r"\s*([a-z0-9_*-]+)\s*:\s*(.*)$", tok)
        if m and m.group(1) not in ("unavailable_after", "max-snippet", "max-image-preview", "max-video-preview"):
            bot, tok = m.group(1), m.group(2)
        if (bot is None or bot in _ROBOTS_BOTS) and tok.strip() in ("nofollow", "none"):
            return True
    return False


def _context(a: Tag, anchor: str | None) -> str | None:
    block = a.find_parent(["p", "li", "td", "blockquote", "div", "section"]) or a.parent
    if block is None:
        return None
    text = " ".join(block.get_text(" ", strip=True).split())
    if not text:
        return None
    i = text.find(anchor) if anchor else -1
    start = max(0, i - 120) if i >= 0 else 0
    return text[start:start + 300] or None


# Link shorteners and redirect wrappers whose destination only a fetch reveals.
SHORTENER_HOSTS = {"bit.ly", "t.co", "tinyurl.com", "goo.gl", "ow.ly", "buff.ly", "lnkd.in", "rebrand.ly", "is.gd", "cutt.ly",
                   "shorturl.at", "tiny.cc", "t.ly", "rb.gy", "s.id", "bl.ink", "short.io", "fb.me", "youtu.be", "amzn.to", "wp.me"}
MAX_REDIRECT_CANDIDATES = 10


def is_redirect_candidate(url: str, targets: "set[str] | frozenset[str]") -> bool:
    p = urlsplit(url)
    host = (p.hostname or "").lower().removeprefix("www.")
    if host in SHORTENER_HOSTS:
        return True
    q = unquote(p.query).lower()  # publisher wrappers: example.com/out?url=https://target/...
    return any(t in q for t in targets)


def _abs(base: str, href: str | None) -> str | None:
    href = (href or "").strip()
    if not href or href.lower().startswith(_SKIP_SCHEMES):
        return None
    return clean_url(urljoin(base, href))


def extract_page(soup: BeautifulSoup, page_url: str, target_domain: "str | set[str] | frozenset[str]", now: datetime | None = None,
                 html: str | None = None, use_htmldate: bool = True, skip_published: bool = False, x_robots: str | None = None) -> PageExtract:
    """target_domain: the business's domain, or the set of all its target hostnames (aliases). A link is kept as a backlink only
    when its hostname is a target or a subdomain of one (central matcher); every other link is only an outlink (never stored as a
    backlink). skip_published: another business's pass over the same soup (the caller copies the date)."""
    targets = normalize_targets([target_domain] if isinstance(target_domain, str) else target_domain)
    out = PageExtract(source_url=page_url)
    base_tag = soup.find("base", href=True)
    base = urljoin(page_url, base_tag["href"]) if base_tag else page_url
    if soup.title and soup.title.string:
        out.title = " ".join(soup.title.string.split())[:500] or None
    md = soup.find("meta", attrs={"name": re.compile("^description$", re.I)})
    out.meta_description = (md.get("content") or "").strip()[:1000] or None if md else None
    if soup.html and soup.html.get("lang"):
        out.language = str(soup.html["lang"])[:16]
    canon = soup.find("link", rel=lambda r: r and "canonical" in r)
    if canon and canon.get("href"):
        out.canonical_url = _abs(base, canon["href"])
    out.text_length = len(soup.get_text(" ", strip=True))
    out.published = None if skip_published else extract_published(soup, now, html, use_htmldate)
    self_is_target = is_target_business_link(page_url, targets)  # the business's own pages never count as backlink sources
    nofollow_page = page_nofollow(soup, x_robots)  # page-level nofollow: links are still recorded, flagged nofollow, and never followed

    found: dict[tuple[str, str], dict[str, ExtractedLink]] = {}

    def add(link: ExtractedLink) -> None:
        group = found.setdefault((url_key(link.target_url), link.tag), {})
        if link.occ_key in group:
            group[link.occ_key].occurrences_on_page += 1
        else:
            group[link.occ_key] = link

    seen_out: set[str] = set()
    for a in soup.find_all(["a", "area"], href=True):  # every clickable anchor, whatever section it sits in
        target = _abs(base, a["href"])
        if not target:
            continue
        out.anchors_total += 1
        anchor = " ".join(a.get_text(" ", strip=True).split()) or (a.get("alt") or "").strip() or None
        is_target = is_target_business_link(target, targets)
        candidate = not is_target and not self_is_target and is_redirect_candidate(target, targets)
        if candidate and len(out.redirect_candidates) >= MAX_REDIRECT_CANDIDATES:  # cap reached: not resolved, and the page is flagged so nothing is read as absent
            out.redirect_candidates_truncated, candidate = True, False
        if not is_target and not candidate:
            key = url_key(target)
            if key not in seen_out and not nofollow_page:
                seen_out.add(key)
                out.outlinks.append(OutLink(target, anchor or ""))
            continue
        if self_is_target:  # the business linking to itself is not a backlink
            continue
        img = a.find("img")
        tokens, nf, sp, ugc, dof = classify_rel(a.get("rel"))
        if nofollow_page:
            nf, dof = True, False
        kind = "IMAGE" if img is not None and not anchor else "TEXT"
        image_url = _abs(base, img.get("src") or img.get("data-src")) if img is not None else None
        place = placement_of(a)
        link = ExtractedLink(
            target_url=target, tag=a.name, link_kind=kind, anchor_text=anchor, anchor_norm=normalize_anchor(anchor),
            rel_tokens=tokens, is_nofollow=nf, is_sponsored=sp, is_ugc=ugc, is_dofollow=dof, placement=place,
            image_url=image_url, image_alt=(img.get("alt") or "").strip() or None if img is not None else None,
            image_title=(img.get("title") or "").strip() or None if img is not None else None,
            context=_context(a, anchor))
        link.occ_key = occurrence_key(link.anchor_norm, kind, tokens, image_url, place)
        if candidate:
            out.redirect_candidates.append(link)
        else:
            add(link)

    for el, attr, tag, kind in [(f, "action", "form", "FORM") for f in soup.find_all("form", action=True)] + \
            [(f, "src", f.name, "FRAME") for f in soup.find_all(["iframe", "frame"], src=True)]:
        target = _abs(base, el.get(attr))
        if not target or not is_target_business_link(target, targets) or self_is_target:
            continue
        place = placement_of(el)
        link = ExtractedLink(target_url=target, tag=tag, link_kind=kind, anchor_text=None, anchor_norm=None, rel_tokens=[],
                             is_nofollow=False, is_sponsored=False, is_ugc=False, is_dofollow=True, placement=place)
        link.occ_key = occurrence_key(None, kind, [], None, place)
        add(link)

    for group in found.values():
        for link in group.values():
            link.siblings = len(group)
            out.backlinks.append(link)

    out.needs_js = is_js_shell(soup, out.text_length, len(out.outlinks) + len(out.backlinks))
    return out


def sitewide_placements() -> tuple[str, ...]:
    return _SITEWIDE_PLACEMENTS


def add_resolved_redirect(ex: PageExtract, link: ExtractedLink, final_url: str, chain: list[dict]) -> None:
    """A shortener/wrapper link whose chain ended on a target domain is a backlink to the final URL; the first hop is kept."""
    link.target_url, link.redirect_chain = final_url, chain
    link.occ_key = occurrence_key(link.anchor_norm, link.link_kind, link.rel_tokens, link.image_url, link.placement)
    same = [b for b in ex.backlinks if url_key(b.target_url) == url_key(final_url) and b.tag == link.tag]
    if any(b.occ_key == link.occ_key for b in same):
        next(b for b in same if b.occ_key == link.occ_key).occurrences_on_page += 1
        return
    ex.backlinks.append(link)
    for b in (*same, link):
        b.siblings = len(same) + 1
