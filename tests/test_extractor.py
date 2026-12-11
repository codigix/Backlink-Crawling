from datetime import UTC, datetime

import pytest
from bs4 import BeautifulSoup

from app.crawler.extractor import classify_rel, extract_page
from app.crawler.pubdate import extract_published

NOW = datetime(2026, 12, 2, tzinfo=UTC)
SRC = "https://blog.example.org/post/1"


def ex(html: str, src: str = SRC, target: str = "codigix.co"):
    return extract_page(BeautifulSoup(html, "lxml"), src, target, NOW, use_htmldate=False)


def one(html: str):
    r = ex(html)
    assert len(r.backlinks) == 1, r.backlinks
    return r.backlinks[0]


@pytest.mark.parametrize("rel,nf,sp,ugc,dof", [
    ("", False, False, False, True),
    ("nofollow", True, False, False, False),
    ("sponsored", False, True, False, False),
    ("ugc", False, False, True, False),
    ("nofollow sponsored", True, True, False, False),
    ("nofollow ugc", True, False, True, False),
    ("noopener noreferrer", False, False, False, True),  # non-restrictive tokens do not remove dofollow
    ("NoFollow  UGC", True, False, True, False),
])
def test_rel_classification(rel, nf, sp, ugc, dof):
    tokens, a, b, c, d = classify_rel(rel.split())
    assert (a, b, c, d) == (nf, sp, ugc, dof)
    link = one(f'<a href="https://codigix.co/" rel="{rel}">Codigix</a>')
    assert (link.is_nofollow, link.is_sponsored, link.is_ugc, link.is_dofollow) == (nf, sp, ugc, dof)
    assert link.rel_tokens == sorted(set(rel.lower().split()))  # raw tokens kept


def test_ordinary_text_link_and_anchor():
    link = one('<p>Great agency: <a href="https://www.codigix.co/seo?utm_source=x">  Codigix   SEO </a> works.</p>')
    assert (link.tag, link.link_kind, link.anchor_text, link.anchor_norm) == ("a", "TEXT", "Codigix SEO", "codigix seo")
    assert link.is_dofollow and "Great agency" in link.context


def test_image_link_extracts_image_fields():
    link = one('<a href="https://codigix.co"><img src="/logo.png" alt="Codigix logo" title="Home"></a>')
    assert link.link_kind == "IMAGE" and link.anchor_text is None
    assert (link.image_url, link.image_alt, link.image_title) == ("https://blog.example.org/logo.png", "Codigix logo", "Home")


def test_form_and_frame_links():
    r = ex('<form action="https://codigix.co/search"></form><iframe src="https://codigix.co/embed"></iframe>')
    assert {(l.tag, l.link_kind) for l in r.backlinks} == {("form", "FORM"), ("iframe", "FRAME")}


def test_multiple_different_anchors_same_destination_are_distinct_occurrences():
    r = ex('<p><a href="https://codigix.co/">Codigix</a> and <a href="https://codigix.co/">best SEO agency</a></p>')
    assert len(r.backlinks) == 2 and {l.siblings for l in r.backlinks} == {2}
    assert len({l.occ_key for l in r.backlinks}) == 2


def test_identical_repeated_links_collapse_into_one_occurrence():
    r = ex('<a href="https://codigix.co/">Codigix</a><a href="https://codigix.co">Codigix</a>')
    assert len(r.backlinks) == 1 and r.backlinks[0].occurrences_on_page == 2 and r.backlinks[0].siblings == 1


def test_internal_links_and_other_domains_are_not_backlinks():
    assert ex('<a href="https://codigix.co/x">x</a>', src="https://www.codigix.co/about").backlinks == []  # own site
    r = ex('<a href="https://other.com/">o</a><a href="mailto:a@codigix.co">m</a><a href="javascript:void(0)">j</a><a href="#top">t</a>')
    assert r.backlinks == [] and [o.url for o in r.outlinks] == ["https://other.com/"]


def test_relative_links_use_base_href():
    # <base> changes what a relative href means: here it resolves to codigix.co, so it IS a backlink
    r = ex('<base href="https://codigix.co/"><a href="/about">About</a>', src="https://other.org/p")
    assert r.backlinks[0].target_url == "https://codigix.co/about"
    assert ex('<a href="/about">About</a>', src="https://other.org/p").backlinks == []  # without <base>: other.org/about


@pytest.mark.parametrize("html,expected", [
    ('<header><a href="https://codigix.co/">c</a></header>', "HEADER"),
    ('<footer><a href="https://codigix.co/">c</a></footer>', "FOOTER"),
    ('<nav><a href="https://codigix.co/">c</a></nav>', "NAVIGATION"),
    ('<aside><a href="https://codigix.co/">c</a></aside>', "SIDEBAR"),
    ('<article><p><a href="https://codigix.co/">c</a></p></article>', "CONTENT"),
    ('<div class="site-footer"><a href="https://codigix.co/">c</a></div>', "FOOTER"),
    ('<div role="contentinfo"><a href="https://codigix.co/">c</a></div>', "FOOTER"),
    ('<header><nav><a href="https://codigix.co/">c</a></nav></header>', "NAVIGATION"),  # nearest signal wins
    ('<div><a href="https://codigix.co/">c</a></div>', "UNKNOWN"),
])
def test_placement(html, expected):
    assert one(html).placement == expected


def test_page_with_a_footer_does_not_make_content_links_footer():
    r = ex('<article><p><a href="https://codigix.co/a">in text</a></p></article><footer><a href="https://x.com/">x</a></footer>')
    assert r.backlinks[0].placement == "CONTENT"


# ---- publication date ----

def pub(head: str, body: str = ""):
    return extract_published(BeautifulSoup(f"<html><head>{head}</head><body>{body}</body></html>", "lxml"), NOW, use_htmldate=False)


def test_pubdate_sources_in_priority_order():
    d = pub('<script type="application/ld+json">{"@graph":[{"@type":"Article","datePublished":"2024-03-05T10:00:00+02:00"}]}</script>'
            '<meta property="article:published_time" content="2023-01-01">')
    assert (d.source, d.value) == ("json_ld", datetime(2024, 3, 5, 8, 0, tzinfo=UTC)) and d.confidence > 0.9
    d = pub('<meta property="article:published_time" content="2023-01-02T00:00:00Z">')
    assert d.source == "article_published_time" and d.value.year == 2023
    assert pub('<meta property="og:article:published_time" content="2022-05-05">').source == "og_published_time"
    assert pub("", '<time itemprop="datePublished" datetime="2021-02-03">x</time>').source == "microdata"
    assert pub('<meta name="date" content="2020-07-08">').source == "meta_date"
    assert pub("", '<article><time datetime="2019-09-09">x</time></article>').source == "time_element"


def test_missing_or_implausible_publication_date_is_none_never_today():
    assert pub("") is None
    assert pub('<meta property="article:published_time" content="not a date">') is None
    assert pub('<meta property="article:published_time" content="2031-01-01">') is None  # future
    assert pub('<meta property="article:published_time" content="1970-01-01">') is None  # epoch placeholder


def test_page_extract_reports_published_and_source_facts():
    r = ex('<html lang="en"><head><title> My   Post </title><meta name="description" content="d">'
           '<meta property="article:published_time" content="2024-06-01"><link rel="canonical" href="/post/1"></head>'
           '<body><a href="https://codigix.co/">x</a></body></html>')
    assert (r.title, r.language, r.meta_description) == ("My Post", "en", "d")
    assert r.canonical_url == "https://blog.example.org/post/1" and r.published.value.year == 2024


def test_js_shell_detection():
    shell = '<html><body><div id="root"></div><script src="a.js"></script><script src="b.js"></script><script src="c.js"></script></body></html>'
    assert ex(shell).needs_js is True
    assert ex("<html><body><p>" + "word " * 200 + '</p><a href="https://codigix.co/">x</a></body></html>').needs_js is False


# ---------------- page-level nofollow (meta robots / googlebot / X-Robots-Tag) ----------------

LINK = '<a href="https://codigix.co/">Codigix</a><a href="https://other.org/x">other</a>'


def ex_rb(meta: str = "", header: str | None = None):
    html = f"<html><head>{meta}</head><body><article>{LINK}</article></body></html>"
    return extract_page(BeautifulSoup(html, "lxml"), SRC, "codigix.co", NOW, use_htmldate=False, x_robots=header)


@pytest.mark.parametrize("meta,header,nofollow", [
    ('<meta name="robots" content="nofollow">', None, True),
    ('<meta name="ROBOTS" content="NoIndex, NoFollow">', None, True),
    ('<meta name="googlebot" content="nofollow">', None, True),
    ('<meta name="robots" content="none">', None, True),
    ('<meta name="robots" content="noindex">', None, False),  # noindex alone is not nofollow
    ('<meta name="robots" content="index, follow">', None, False),
    ('<meta name="bingbot" content="nofollow">', None, False),  # not addressed to us
    ("", "nofollow", True),
    ("", "NoIndex, NoFollow", True),
    ("", "googlebot: nofollow", True),
    ("", "noindex", False),
    ("", "otherbot: nofollow", False),
    ("", "otherbot: noindex, googlebot: nofollow", True),
    ("", "unavailable_after: 25 Jun 2030 15:00:00 PST", False),
    ('<meta name="robots" content="noindex">', "nofollow", True),  # combination: either source is enough
])
def test_page_level_nofollow(meta, header, nofollow):
    r = ex_rb(meta, header)
    assert len(r.backlinks) == 1  # the observation is always kept
    b = r.backlinks[0]
    assert b.is_nofollow is nofollow and b.is_dofollow is (not nofollow)
    assert ("https://other.org/x" in [o.url for o in r.outlinks]) is (not nofollow)  # page nofollow: nothing is followed
    assert b.rel_tokens == []  # the original rel attribute is preserved untouched


def test_page_nofollow_keeps_link_level_rel():
    html = '<meta name="robots" content="nofollow"><article><a rel="sponsored" href="https://codigix.co/">x</a></article>'
    b = extract_page(BeautifulSoup(html, "lxml"), SRC, "codigix.co", NOW, use_htmldate=False).backlinks[0]
    assert b.is_nofollow and b.is_sponsored and b.rel_tokens == ["sponsored"]


# ---------------- Elementor placement ----------------

def _place(wrapper: str) -> str:
    return one(f'{wrapper.replace("@", "<a href=https://codigix.co/>Codigix</a>")}').placement


def test_elementor_widget_is_not_a_sidebar():
    assert _place('<div class="elementor-widget-container">@</div>') == "UNKNOWN"
    assert _place('<div class="elementor-element elementor-widget elementor-widget-text-editor"><div class="elementor-widget-container">@</div></div>') == "UNKNOWN"
    assert _place('<div class="entry-content"><div class="elementor-widget-container">@</div></div>') == "CONTENT"


def test_elementor_does_not_hide_real_template_regions():
    assert _place('<div class="elementor-location-footer"><div class="elementor-widget-container">@</div></div>') == "FOOTER"
    assert _place('<footer><div class="elementor-widget-container">@</div></footer>') == "FOOTER"
    assert _place('<div class="elementor-widget-nav-menu"><div class="elementor-widget-container">@</div></div>') == "NAVIGATION"
    assert _place('<div class="elementor-widget-sidebar">@</div>') == "SIDEBAR"


def test_non_elementor_widgets_stay_sidebar():
    assert _place('<div class="widget widget_text">@</div>') == "SIDEBAR"
    assert _place('<div id="sidebar-widget">@</div>') == "SIDEBAR"
