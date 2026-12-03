"""Publication date of a web page (the article's date, never the crawl date). Returns None when unknown."""
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from bs4 import BeautifulSoup
from dateutil import parser as dateparser

_META_NAMES = ("date", "pubdate", "publishdate", "publish_date", "dc.date", "dc.date.issued", "dc.date.created",
               "sailthru.date", "parsely-pub-date", "article.published", "datepublished", "article:published")


@dataclass
class PublishedDate:
    value: datetime
    source: str
    confidence: float
    raw: str


def parse_date(raw: str | None, now: datetime) -> datetime | None:
    """Tolerant parse; rejects impossible values (future dates, pre-1995, bare numbers)."""
    raw = (raw or "").strip()
    if not raw or raw.isdigit() or len(raw) > 64:
        return None
    try:
        dt = dateparser.parse(raw)
    except (ValueError, OverflowError, TypeError):
        return None
    if dt is None:
        return None
    dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    if dt.year < 1995 or dt > now + timedelta(days=1):
        return None
    return dt


def _walk(node: Any):
    if isinstance(node, dict):
        yield node
        for v in node.values():
            yield from _walk(v)
    elif isinstance(node, list):
        for v in node:
            yield from _walk(v)


def _jsonld_dates(soup: BeautifulSoup):
    for tag in soup.find_all("script", attrs={"type": lambda t: t and "ld+json" in t.lower()}):
        try:
            data = json.loads(tag.string or tag.get_text() or "")
        except (ValueError, TypeError):
            continue
        for obj in _walk(data):
            if isinstance(obj.get("datePublished"), str):
                yield obj["datePublished"]


def extract_published(soup: BeautifulSoup, now: datetime | None = None, html: str | None = None,
                      use_htmldate: bool = True) -> PublishedDate | None:
    now = now or datetime.now(UTC)

    def hit(raw, source, conf):
        dt = parse_date(raw, now)
        return PublishedDate(dt, source, conf, raw.strip()) if dt else None

    for raw in _jsonld_dates(soup):
        if r := hit(raw, "json_ld", 0.95):
            return r

    def meta(**attrs):
        m = soup.find("meta", attrs=attrs)
        return m.get("content") if m else None

    for attr, value, source, conf in (("property", "article:published_time", "article_published_time", 0.9),
                                      ("property", "og:article:published_time", "og_published_time", 0.85),
                                      ("property", "og:published_time", "og_published_time", 0.85),
                                      ("itemprop", "datePublished", "microdata", 0.9)):
        if raw := meta(**{attr: value}):
            if r := hit(raw, source, conf):
                return r
    t = soup.find(attrs={"itemprop": "datePublished"})  # <time itemprop="datePublished" datetime="...">
    if t and (raw := t.get("datetime") or t.get("content") or t.get_text()):
        if r := hit(raw, "microdata", 0.9):
            return r
    for name in _META_NAMES:
        m = soup.find("meta", attrs={"name": lambda n, name=name: n and n.lower() == name})
        if m and m.get("content") and (r := hit(m["content"], "meta_date", 0.7)):
            return r
    for t in soup.find_all("time", attrs={"datetime": True}, limit=6):
        classes = " ".join(t.get("class") or []).lower()
        if t.get("pubdate") is not None or "publish" in classes or "entry-date" in classes or t.find_parent(["article", "header"]):
            if r := hit(t["datetime"], "time_element", 0.7):
                return r
    if use_htmldate and html:
        try:
            from htmldate import find_date

            raw = find_date(html, extensive_search=False, original_date=True, outputformat="%Y-%m-%d")
        except Exception:  # noqa: BLE001 - optional estimator must never break a crawl
            raw = None
        if raw and (r := hit(raw, "htmldate", 0.4)):
            return r
    return None
