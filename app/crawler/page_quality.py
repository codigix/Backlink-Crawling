"""Is this fetched page the real source page? Only a validated page may count as a clean 'link is missing' observation.
Conservative on purpose: every marker needs a small page (or an exact title), so legitimate pages that merely mention a
cookie banner, a captcha form or a 404 article are not flagged. Wrongly flagging a page only delays a removal; it never causes one."""
import re

from bs4 import BeautifulSoup

SMALL = 1500  # visible characters: challenge / login / consent walls are tiny pages, real articles are not

_CHALLENGE_TITLE = re.compile(r"^(just a moment|attention required|access denied|checking your browser|verify you are human|are you a robot|"
                              r"security check|one more step|ddos-guard|please wait while)", re.I)
_CHALLENGE_BODY = ("captcha", "verify you are human", "checking your browser", "unusual traffic", "cf-chl", "challenge-platform",
                   "enable javascript and cookies to continue", "ddos protection by")
_LOGIN_TITLE = re.compile(r"\b(log ?in|sign ?in)\b", re.I)
_SOFT404 = re.compile(r"^\W*(?:error\s*)?(?:404\b|(?:page\s+)?not found\b|oops\b.{0,30}not found|(?:this|the) page (?:is (?:not|no longer) (?:found|available)|does(?:n'?t| not) exist|can(?:no|')t be found|was not found))", re.I)  # anchored at the start: an article titled "How to fix a 404" is not a soft-404
_SHELL_ROOT = re.compile("^(root|app|__next|__nuxt)$")


def is_js_shell(soup: BeautifulSoup, text_length: int, links: int) -> bool:
    """A page whose real content only exists after JavaScript runs. Needs POSITIVE shell evidence (an empty app root, a
    'enable JavaScript' noscript notice, or scripts and essentially no text), so a short static page with several script tags is not a shell."""
    if text_length >= 300 or links >= 5:
        return False
    root = soup.find(id=_SHELL_ROOT)
    if root is not None and len(root.get_text(" ", strip=True)) < 50:
        return True
    if any("javascript" in n.get_text(" ").lower() for n in soup.find_all("noscript")):
        return True
    return text_length < 100 and len(soup.find_all("script")) >= 3


def validate_page(soup: BeautifulSoup, *, text_length: int, anchors: int, needs_js: bool,
                  declared_length: int | None = None, body_length: int | None = None) -> str | None:
    """-> None when the page is a usable observation, else the page_state that explains why it is not."""
    title = " ".join((soup.title.get_text(" ") if soup.title else "").split())
    small = text_length < SMALL
    low = soup.get_text(" ", strip=True)[:SMALL * 2].lower() if small else ""
    if _CHALLENGE_TITLE.match(title) or (small and any(m in low for m in _CHALLENGE_BODY)) or \
            soup.find(id=re.compile("^(challenge-(form|running|error)|cf-challenge)")) is not None:
        return "CHALLENGE_PAGE"
    h1 = soup.find("h1")
    head = f"{title} {h1.get_text(' ', strip=True) if h1 else ''}"
    if small and soup.find("input", attrs={"type": "password"}) is not None and _LOGIN_TITLE.search(head):
        return "LOGIN_REQUIRED"
    if small and anchors < 15 and "cookie" in low and ("accept" in low or "consent" in low):
        return "CONSENT_REQUIRED"
    if len(title) <= 80 and text_length < 3000 and (_SOFT404.match(title) or (h1 and _SOFT404.match(h1.get_text(" ", strip=True)))):
        return "SOFT_404"
    if declared_length is not None and body_length is not None and body_length < declared_length:
        return "CONTENT_TRUNCATED"
    if anchors == 0 and not needs_js and not (soup.body.get_text(strip=True) if soup.body else ""):
        return "CONTENT_TRUNCATED"  # nothing at all: an empty / cut-off response, never evidence of absence
    if needs_js:
        return "JS_RENDER_REQUIRED"
    return None
