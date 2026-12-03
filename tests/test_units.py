import httpx
import pytest
from sqlalchemy.exc import IntegrityError

from app.integrations.keenable import KeenableClient, page_links_to
from app.repositories import backlink_repository as repo
from app.repositories import business_repository as biz
from app.utils.domain_normalizer import InvalidDomainError, normalize_domain
from app.utils.fingerprint import backlink_fingerprint
from datetime import UTC, datetime
from tests.conftest import scalar, settings


@pytest.mark.parametrize("raw", ["https://codigix.co", "http://codigix.co", "https://www.codigix.co/", "codigix.co",
                                 "  CODIGIX.co/path?q=1#x ", "https://codigix.co:8443/a"])
def test_same_business_for_all_variants(raw):
    assert normalize_domain(raw).registered_domain == "codigix.co"


def test_generic_database_url_env_is_never_used(monkeypatch):
    from app.core.config import Settings
    monkeypatch.setenv("DATABASE_URL", "postgresql://prod:secret@prod-host:5433/prod")
    monkeypatch.delenv("BF_DATABASE_URL", raising=False)
    assert "prod" not in Settings(_env_file=None).database_url


def test_public_suffix_aware():
    assert normalize_domain("https://blog.shop.example.co.uk").registered_domain == "example.co.uk"
    assert normalize_domain("alice.github.io").registered_domain == "alice.github.io"  # private suffix
    assert normalize_domain("bob.github.io").registered_domain != normalize_domain("alice.github.io").registered_domain
    assert normalize_domain("https://bücher.de").registered_domain == "xn--bcher-kva.de"


@pytest.mark.parametrize("bad", ["", "localhost", "10.0.0.1", "mailto:a@b.com", "a..com", "exa mple.com", "https://"])
def test_invalid_domains(bad):
    with pytest.raises(InvalidDomainError):
        normalize_domain(bad)


def test_fingerprint_is_stable_and_discriminating():
    a = backlink_fingerprint("https://x.org/p/", "https://codigix.co", "href")
    assert a == backlink_fingerprint("http://www.x.org/p?utm_source=z#f", "https://www.codigix.co/", "HREF")
    assert a != backlink_fingerprint("https://x.org/p2", "https://codigix.co", "href")
    assert a != backlink_fingerprint("https://x.org/p", "https://codigix.co/pricing", "href")
    assert a != backlink_fingerprint("https://x.org/p", "https://codigix.co", "img")
    assert backlink_fingerprint("https://x.org/p?a=1&b=2", "https://codigix.co") == backlink_fingerprint("https://x.org/p?b=2&a=1", "https://codigix.co")


def _row(b, fp, src="https://x.org/p"):
    now = datetime.now(UTC)
    return {"business_id": b, "fingerprint": fp, "source_url": src, "destination_url": "https://codigix.co/",
            "source_domain": "x.org", "destination_domain": "codigix.co", "anchor_text": None, "rel_attributes": None,
            "link_type": "href", "is_nofollow": False, "is_sponsored": False, "is_ugc": False, "first_seen": now, "last_seen": now}


async def test_database_enforces_fingerprint_uniqueness_and_upsert_is_idempotent(sf):
    async with sf() as s, s.begin():
        b, created = await biz.get_or_create(s, "codigix.co", "codigix.co", "codigix.co")
        b2, created2 = await biz.get_or_create(s, "codigix.co", "codigix.co", "codigix.co")
    assert created and not created2 and b.id == b2.id
    now = datetime.now(UTC)
    from app.repositories import sync_repository as sr
    async with sf() as s, s.begin():
        sid = await sr.start(s, b.id, "p", "initial", now)
        r1 = await repo.upsert_backlinks(s, [_row(b.id, "f" * 64)], sync_id=sid, provider="p", now=now)
        r2 = await repo.upsert_backlinks(s, [_row(b.id, "f" * 64)], sync_id=sid, provider="p", now=now)
    assert r1 == (1, 0, 1) and r2 == (0, 1, 0)  # second pass: existing, observation not duplicated
    assert await scalar(sf, "select count(*) from backlink_records") == 1
    with pytest.raises(IntegrityError):  # bypassing the app layer still cannot create a duplicate
        async with sf() as s, s.begin():
            from app.models import BacklinkRecord
            s.add(BacklinkRecord(**{k: v for k, v in _row(b.id, "f" * 64).items()}))


async def test_failed_transaction_leaves_nothing_behind(sf):
    with pytest.raises(RuntimeError):
        async with sf() as s, s.begin():
            await biz.get_or_create(s, "codigix.co", "codigix.co", "codigix.co")
            raise RuntimeError
    assert await scalar(sf, "select count(*) from businesses") == 0


async def test_keenable_results_are_unverified_candidates_and_key_is_sent_as_header():
    seen = {}

    def handler(req):
        seen["key"] = req.headers.get("X-API-Key")
        return httpx.Response(200, json={"results": [{"title": "T", "url": "https://blog.example.org/x", "snippet": "s"},
                                                      {"title": "own", "url": "https://codigix.co/about"}]})

    k = KeenableClient(settings(KEENABLE_API_KEY="kk"), httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    hits = await k.discover_candidates("codigix.co")
    assert [h.url for h in hits] == ["https://blog.example.org/x"] and not hits[0].verified and seen["key"] == "kk"
    assert page_links_to("see [us](https://www.codigix.co/pricing) now", "codigix.co")
    assert not page_links_to("mentions codigix.co only as text", "codigix.co")
    assert not page_links_to("https://notcodigix.co/", "codigix.co")
