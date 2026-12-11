"""url_rejection: search / maps / login / social-action / utility URLs never enter the crawl queue; profile and company pages do."""
import pytest

from app.services import crawl_service as svc


@pytest.mark.parametrize("url,why", [
    ("https://www.bing.com/maps?q=codigix", "excluded_maps_page"),
    ("https://www.bing.com/search?q=codigix", "excluded_search_page"),
    ("https://www.google.com/search?q=codigix", "excluded_search_page"),
    ("https://www.google.co.in/url?q=https://x.org", "excluded_search_page"),
    ("https://duckduckgo.com/?q=codigix", "excluded_search_page"),
    ("https://api.whatsapp.com/send?text=hello", "excluded_social_action"),
    ("https://wa.me/911234567890", "excluded_social_action"),
    ("https://www.whatsapp.com/send?phone=1", "excluded_social_action"),
    ("https://www.linkedin.com/login", "excluded_login_page"),
    ("https://www.linkedin.com/signup?trk=x", "excluded_login_page"),
    ("https://www.linkedin.com/uas/login?session_redirect=x", "excluded_login_page"),
    ("https://www.linkedin.com/shareArticle?url=https://x.org", "excluded_login_page"),
    ("https://www.facebook.com/sharer/sharer.php?u=https://x.org", "excluded_social_action"),
    ("https://www.facebook.com/sharer.php?u=https://x.org", "excluded_social_action"),
    ("https://www.facebook.com/login.php", "excluded_login_page"),
    ("https://twitter.com/intent/tweet?url=https://x.org", "excluded_social_action"),
    ("https://x.com/intent/post?text=hi", "excluded_social_action"),
    ("https://x.com/i/flow/login", "excluded_social_action"),
    ("https://www.pinterest.com/pin/create/button/?url=x", "excluded_social_action"),
    ("https://t.me/share/url?url=x", "excluded_social_action"),
    ("https://accounts.google.com/signin", "excluded_login_page"),
    ("https://example.org/wp-login.php", "excluded_login_page"),
    ("https://example.org/Login/", "excluded_login_page"),
    ("https://example.org/post?share=facebook", "excluded_utility_page"),
    ("https://example.org/cdn-cgi/l/email-protection", "excluded_utility_page"),
])
def test_junk_is_rejected(url, why):
    assert svc.url_rejection(url) == why
    assert svc.make_item(url, provider="keenable", priority=1, depth=0, source_ref="q") is None


@pytest.mark.parametrize("url", [
    "https://www.linkedin.com/company/codigix",
    "https://www.linkedin.com/in/someone",
    "https://www.linkedin.com/pulse/great-article",
    "https://www.facebook.com/codigix",
    "https://www.facebook.com/pages/codigix/123",
    "https://twitter.com/codigix",
    "https://x.com/codigix/status/1",
    "https://www.instagram.com/codigix/",
    "https://www.reddit.com/r/seo/comments/abc/post",
    "https://www.google.com/maps-guide-article",  # a path that merely starts with the same letters
    "https://sites.google.com/view/codigix",
    "https://www.bing.com/webmasters/about",
    "https://blog.example.org/post/login-page-design-tips",
    "https://blog.example.org/search-engine-optimisation",
    "https://blog.example.org/best-agencies?utm_source=x",
    "https://wa.example.org/x",
])
def test_legitimate_pages_are_accepted(url):
    assert svc.url_rejection(url) is None


def test_owner_submitted_seed_is_taken_as_given_but_outlinks_are_filtered():
    u = "https://www.google.com/search?q=codigix"
    assert svc.url_rejection(u) == "excluded_search_page" and svc.url_rejection(u, junk=False) is None
    assert svc.make_item(u, provider="seed", priority=1, depth=0, source_ref="seed", junk=False) is not None
    assert svc.make_item(u, provider="seed", priority=1, depth=1, source_ref="page:1") is None  # expansion of a seed page stays filtered
