"""Source-platform classification (stored for analysis, never used to skip a URL) and the adapter hook.
Everything goes through the generic extractor first. An adapter is added only when a platform's real, publicly accessible HTML
shows something the generic extractor cannot see; none is needed yet. Each future adapter needs fixture tests."""
from dataclasses import dataclass, field
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Platform:
    name: str
    hosts: tuple[str, ...]
    page_types: dict[str, str] = field(default_factory=dict)  # path fragment -> page type


PLATFORMS = (
    Platform("glassdoor", ("glassdoor.com", "glassdoor.co.in", "glassdoor.co.uk"), {"/job-listing": "job", "/Overview": "company", "/Reviews": "reviews"}),
    Platform("linkedin", ("linkedin.com",), {"/company": "company", "/in/": "profile", "/jobs": "job", "/posts": "post"}),
    Platform("instagram", ("instagram.com",)), Platform("facebook", ("facebook.com", "fb.com")),
    Platform("clutch", ("clutch.co",), {"/profile": "company"}), Platform("internshala", ("internshala.com",), {"/job": "job"}),
    Platform("naukri", ("naukri.com",), {"/job-listings": "job"}), Platform("tumblr", ("tumblr.com",)),
    Platform("companies_house", ("company-information.service.gov.uk",), {"/company": "company"}),
)


def classify_platform(url: str) -> tuple[str, str | None]:
    """-> (platform name or 'web', page type or None)"""
    p = urlsplit(url)
    host = (p.hostname or "").lower()
    for pl in PLATFORMS:
        if any(host == h or host.endswith("." + h) for h in pl.hosts):
            return pl.name, next((t for frag, t in pl.page_types.items() if frag in p.path), None)
    return "web", None
