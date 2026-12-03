"""The one place that decides whether a URL path is excluded from crawling. Pure and network-free.

Exclusions are path rules, matched on whole path SEGMENTS (never substrings) at any position, together with everything below them:
`/tags` excludes `/tags`, `/tags/seo`, `/page/tags/seo`, but not `/notags`, `/tagstory` or `/blog/comments-policy`.
Query strings, fragments and the host are never inspected. A rule may span several segments (`/user/settings`).
Matching is case-insensitive and ignores trailing/duplicate slashes.

The four defaults are always active; CRAWLER_ADDITIONAL_EXCLUDED_PATHS (comma separated) only adds to them.
These rules decide which URLs are VISITED as pages. They never decide whether an anchor is a backlink to a tracked business."""
from collections.abc import Iterable
from dataclasses import dataclass
from urllib.parse import unquote, urlsplit

DEFAULT_EXCLUDED_PATHS: tuple[str, ...] = ("/tags", "/tagged", "/likes", "/comments")
SKIP_PREFIX = "URL_SKIPPED_PATH_RULE"
_BAD_CHARS = set("?#*\\ \t\r\n")


class ExcludedPathConfigError(ValueError):
    """An exclusion rule is not a plain path such as `/tags`."""


@dataclass(frozen=True)
class ExclusionResult:
    excluded: bool
    reason: str | None = None  # e.g. "URL_SKIPPED_PATH_RULE: /tags"

    def __bool__(self) -> bool:
        return self.excluded


def _segments(path: str) -> tuple[str, ...]:
    return tuple(s for s in unquote(path).lower().split("/") if s)


def normalize_excluded_paths(paths: Iterable[str]) -> tuple[str, ...]:
    """Validate + normalise rules ('/Tags/' -> '/tags'), drop duplicates, keep first-seen order. Raises ExcludedPathConfigError."""
    out: dict[str, None] = {}
    for raw in paths:
        p = (raw or "").strip()
        if not p:
            continue
        if not p.startswith("/") or "://" in p or _BAD_CHARS & set(p) or ".." in p.split("/"):
            raise ExcludedPathConfigError(f"invalid excluded path {raw!r}: must be a plain path starting with '/', e.g. '/tags'")
        segs = _segments(p)
        if not segs:
            raise ExcludedPathConfigError(f"invalid excluded path {raw!r}: '/' alone would exclude every page")
        out["/" + "/".join(segs)] = None
    return tuple(out)


def parse_additional_paths(value: str | None) -> tuple[str, ...]:
    """CRAWLER_ADDITIONAL_EXCLUDED_PATHS: '/activity,/dashboard' -> ('/activity', '/dashboard'). Empty is fine."""
    return normalize_excluded_paths((value or "").split(","))


def effective_excluded_paths(additional: Iterable[str] = ()) -> tuple[str, ...]:
    """Defaults first (always present), then the additions, de-duplicated."""
    return normalize_excluded_paths([*DEFAULT_EXCLUDED_PATHS, *additional])


def is_excluded_url(url: str | None, excluded_paths: Iterable[str] = DEFAULT_EXCLUDED_PATHS) -> ExclusionResult:
    """Excluded when any rule's segments appear contiguously in the URL path. A malformed URL is excluded (never crawled)."""
    try:
        p = urlsplit((url or "").strip())
        _ = p.port  # raises ValueError on a malformed port
    except ValueError:
        return ExclusionResult(True, f"{SKIP_PREFIX}: malformed URL")
    if not (url or "").strip():
        return ExclusionResult(True, f"{SKIP_PREFIX}: malformed URL")
    segs = _segments(p.path)
    for rule in excluded_paths:
        want = _segments(rule)
        n = len(want)
        if n and any(segs[i:i + n] == want for i in range(len(segs) - n + 1)):
            return ExclusionResult(True, f"{SKIP_PREFIX}: {rule}")
    return ExclusionResult(False)
