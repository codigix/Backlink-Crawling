from dataclasses import dataclass
from datetime import datetime
from typing import Any

from app.integrations.base import NormalizedBacklink, ProviderDomain
from app.utils.domain_normalizer import registered_domain_of
from app.utils.fingerprint import backlink_fingerprint, normalize_anchor, url_key


@dataclass
class Prepared:
    rows: list[dict[str, Any]]
    duplicates_in_response: int = 0
    self_links_skipped: int = 0


def prepare_backlinks(business_id: int, own_domain: str, items: list[NormalizedBacklink], now: datetime) -> Prepared:
    """Application-level dedup (by fingerprint). The DB unique constraint is the final guard."""
    by_fp: dict[str, dict[str, Any]] = {}
    out = Prepared(rows=[])
    for nb in items:
        src_domain = registered_domain_of(nb.source_url)
        if not src_domain:
            continue
        if src_domain == own_domain:  # internal link, not a backlink
            out.self_links_skipped += 1
            continue
        fp = backlink_fingerprint(nb.source_url, nb.destination_url, nb.link_type)
        tokens = set((nb.rel or "").split())
        first, last = nb.first_seen, nb.last_seen or nb.first_seen or now  # first_seen only when the provider supplied one (never `now`)
        row = by_fp.get(fp)
        if row:
            out.duplicates_in_response += 1
            row["first_seen"], row["last_seen"] = min((d for d in (row["first_seen"], first) if d), default=None), max(row["last_seen"], last)
            row["first_seen_source"] = "provider" if row["first_seen"] else None
            row["anchor_text"] = row["anchor_text"] or nb.anchor_text
            continue
        by_fp[fp] = {
            "business_id": business_id, "fingerprint": fp, "source_url": nb.source_url,
            "destination_url": nb.destination_url, "source_domain": src_domain,
            "destination_domain": registered_domain_of(nb.destination_url) or own_domain,
            "anchor_text": nb.anchor_text, "rel_attributes": nb.rel, "link_type": nb.link_type or "href",
            "is_nofollow": nb.is_nofollow or "nofollow" in tokens, "is_sponsored": "sponsored" in tokens,
            "is_ugc": "ugc" in tokens, "first_seen": first, "first_seen_source": "provider" if first else None, "first_seen_after": None, "last_seen": last,
            "source_target_fingerprint": fp, "normalized_source_url": url_key(nb.source_url),
            "normalized_target_url": url_key(nb.destination_url), "normalized_anchor_text": normalize_anchor(nb.anchor_text),
            "is_dofollow": not (nb.is_nofollow or tokens & {"nofollow", "sponsored", "ugc"}),
        }
    out.rows = list(by_fp.values())
    return out


def prepare_domains(own_domain: str, items: list[ProviderDomain], now: datetime) -> list[dict[str, Any]]:
    by_dom: dict[str, dict[str, Any]] = {}
    for d in items:
        dom = registered_domain_of(d.domain) or d.domain
        if dom == own_domain:
            continue
        row = by_dom.setdefault(dom, {"referring_domain": dom, "domain_rating": None, "openpage_score": None,
                                      "backlinks_count": None, "dofollow_count": None,
                                      "first_seen": d.last_seen or now, "last_seen": d.last_seen or now})
        for k in ("domain_rating", "openpage_score", "backlinks_count", "dofollow_count"):
            if getattr(d, k) is not None:
                row[k] = getattr(d, k)
    return list(by_dom.values())
