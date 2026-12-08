"""Narrow Google Business Profile (GMB) detection for seed URLs. Deliberately not a Google blocklist: matching is explicit
host + path, never a substring. A bare `share.google` link is only a *candidate*; it is excluded when its redirect
destination is confirmed to be a GMB page."""
import re
from urllib.parse import unquote, urlsplit

EXCLUDED_GMB = "excluded_gmb_link"
UNSAFE_REDIRECT = "unsafe_redirect"
_SHARE_HOSTS = {"share.google"}
_MAPS_SHORT_HOSTS = {"maps.app.goo.gl"}  # Maps share links: may be a place or a route, so resolved and classified (narrowly)
_MAPS_HOSTS = {"maps.google.com", "maps.app.goo.gl", "goo.gl", "g.page", "business.google.com"}
_GOOGLE_HOSTS = {"google.com"}  # "www." is stripped before comparing
# business.google.com is the account-management console, not a public profile host. Google does not document its profile routes, so
# only the two listing-id-carrying route families seen in practice are matched (numeric id required, optional /u/<n> account prefix):
#   /n/<id>[/...]            e.g. /n/1234567890/profile
#   /<section>/l/<id>[/...]  e.g. /dashboard/l/1234567890, /insights/l/1234567890
# Everything else (/, /locations, /create, /agencysignup, help, login, ...) is NOT matched. Limitation: a profile reached through a route
# outside these families is not recognised and is accepted.
_BUSINESS_ROUTE = re.compile(r"^(?:/u/\d+)?/(?:n/\d+|[a-z-]+/l/\d+)(?:/|$)")


def _host_path(url: str) -> tuple[str, str]:
    """-> (host, path) normalised: lower case, no 'www.', no trailing host dot, percent-decoded path, collapsed and trimmed slashes."""
    p = urlsplit(url)
    host = (p.hostname or "").lower().rstrip(".").removeprefix("www.")
    path = "/" + "/".join(seg for seg in unquote(p.path).lower().split("/") if seg)
    return host, path


_GOOGLE_HOST = re.compile(r"^(?:maps\.)?google\.(?:com?\.)?[a-z]{2,3}$|^google\.com$")


def is_maps_source(url: str) -> bool:
    """Any Google Maps / Business Profile page (never a backlink source): google.<tld>/maps*, maps.google.<tld>, goo.gl/maps*,
    g.page, business.google.com listings. Explicit host+path only: sites.google.com, docs, drive etc. are NOT matched.
    maps.app.goo.gl is not matched here: seeds resolve it first (a route there is allowed); its resolved URL is matched."""
    host, path = _host_path(url)
    if host == "goo.gl":
        return path == "/maps" or path.startswith("/maps/")
    if _GOOGLE_HOST.match(host):
        # shortcut: a bare Maps home (google.com/maps, maps.google.com/) has no business behind it and stays allowed (seed tests pin that)
        q = bool(urlsplit(url).query)
        if host.startswith("maps."):
            return path not in ("/", "/maps") or q
        return path.startswith("/maps/") or (path == "/maps" and q)
    return is_direct_gmb_profile(url)


def is_gmb_share_candidate(url: str) -> bool:
    """share.google/<id>: could be GMB, must be confirmed by redirect resolution."""
    host, path = _host_path(url)
    return host in _SHARE_HOSTS and path != "/"


def is_gmb_short_candidate(url: str) -> bool:
    """Short links that need resolving before they can be classified: share.google/<id>, maps.app.goo.gl/<id>."""
    host, path = _host_path(url)
    return host in _SHARE_HOSTS | _MAPS_SHORT_HOSTS and path != "/"


def is_direct_gmb_profile(url: str) -> bool:
    """A Business Profile URL submitted as-is (no redirect needed): g.page/<name>, google.com/maps/place/<name>,
    business.google.com listing routes (see _BUSINESS_ROUTE). General maps / search / docs / drive / accounts / sites URLs are NOT matched."""
    host, path = _host_path(url)
    if host == "g.page" or host.endswith(".g.page"):
        return path != "/"
    if host == "business.google.com":
        return bool(_BUSINESS_ROUTE.match(path))
    return host in _GOOGLE_HOSTS and path.startswith("/maps/place/") and len(path) > len("/maps/place/")


def is_gmb_destination(url: str) -> bool:
    """Final URL of a resolved share.google chain is a business-profile / Maps place page."""
    host, path = _host_path(url)
    if host in _MAPS_HOSTS or host.endswith(".g.page"):
        return True
    return host == "google.com" and (path.startswith("/maps") or path.startswith("/local"))


def is_gmb_place_destination(url: str) -> bool:
    """Narrow classification used for maps.app.goo.gl: only an actual place / business page, not a route or search."""
    return is_direct_gmb_profile(url)


def is_google_share_hop(url: str) -> bool:
    """Hops where Google answers HEAD differently from GET (HEAD 200, GET 301): the resolver must use GET here."""
    host, path = _host_path(url)
    return host in _SHARE_HOSTS | _MAPS_SHORT_HOSTS or (host in _GOOGLE_HOSTS and path.startswith("/share.google"))
