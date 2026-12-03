"""Competitor backlink identity, observations and per-row accounting.

Regression tests for the GrowthPixel data-loss investigation. The raw provider pages showed that (a) a provider row is ONE OBSERVATION of a
link on ONE seen_date, so the same link repeats across dates, and (b) one source page can link to one destination several times with
different anchors on the same date, which are distinct links. The identity is therefore source + destination + link type + anchor, and every
(link, seen_date) is kept as an observation. The fixture below reproduces that shape (5,250 rows) synthetically; it is NOT provider data."""
import json
import random
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import text

from app.services import competitor_sync
from app.services.competitor_sync import assess, collapse, parse
from app.utils.fingerprint import anchor_key, backlink_fingerprint, normalize_anchor, url_key
from tests.test_competitors import FakeProvider, comp_c, make_due, mk_business, rows, row, run_sync, scalar

NOW = datetime(2026, 12, 1, tzinfo=UTC)


@pytest.fixture
async def env(sf, make_client):
    prov = FakeProvider()
    client = make_client([prov], page_size=10, GAP_CACHE_SECONDS=0)
    await mk_business(sf)
    return sf, client, prov


def ident(src, dst, anchor, lt="a"):
    return backlink_fingerprint(src, dst, lt), anchor_key(anchor)


# ---------------- identity ----------------

def test_identity_same_pages_different_anchors_are_distinct_links():
    a = ident("https://a.org/p", "https://c.com/x", "First anchor")
    b = ident("https://a.org/p", "https://c.com/x", "Second anchor")
    assert a[0] == b[0] and a[1] != b[1]  # same link-level fingerprint, different instance


def test_identity_ignores_mutable_and_cosmetic_differences():
    base = ident("https://a.org/p", "https://c.com/x", "Anchor")
    assert ident("https://a.org/p", "https://c.com/x", "  anchor ") == base  # whitespace and case
    assert ident("http://www.a.org/p/", "https://c.com/x", "Anchor") == base  # scheme, www, trailing slash
    assert ident("https://a.org/p?utm_source=x&gclid=1", "https://c.com/x?fbclid=2", "Anchor") == base  # tracking parameters
    assert ident("https://a.org/p?b=1&a=2", "https://c.com/x", "Anchor") == ident("https://a.org/p?a=2&b=1", "https://c.com/x", "Anchor")


def test_identity_keeps_distinct_pages_and_targets_apart():
    base = ident("https://a.org/p", "https://c.com/x", "Anchor")
    assert ident("https://a.org/other", "https://c.com/x", "Anchor") != base  # different source page
    assert ident("https://a.org/p", "https://c.com/y", "Anchor") != base  # different destination page
    assert ident("https://a.org/p?id=1", "https://c.com/x", "Anchor") != ident("https://a.org/p?id=2", "https://c.com/x", "Anchor")  # meaningful query
    assert ident("https://a.org/p", "https://c.com/x", "Anchor", "img") != base  # different link type
    assert ident("https://a.org/p", "https://c.com/x", None) == ident("https://a.org/p", "https://c.com/x", "   ")  # no anchor
    assert ident("https://a.org/p", "https://c.com/x", None) != base


def test_identity_does_not_depend_on_seen_date_or_follow_attributes():
    one = parse(row("https://a.org/p", "https://c.com/", nofollow=0, rel="", seen="2026-01-01"), "c.com", NOW)[0]
    two = parse(row("https://a.org/p", "https://c.com/", nofollow=1, rel="nofollow", seen="2026-09-01"), "c.com", NOW)[0]
    assert (one["fingerprint"], one["anchor_key"]) == (two["fingerprint"], two["anchor_key"])


# ---------------- parsing and rejection reasons ----------------

@pytest.mark.parametrize("mut,reason", [
    ({"src_url": ""}, "missing_source_url"), ({"src_url": None}, "missing_source_url"), ({"src_url": "   "}, "missing_source_url"),
    ({"src_url": "ftp://a.org/x"}, "invalid_source_url"), ({"src_url": "not a url at all"}, "unresolvable_source_domain"),
    ({"src_url": "http://localhost/x"}, "unresolvable_source_domain"),
    ({"src_url": "https://blog.comp.com/post"}, "internal_link"), ({"src_url": "https://www.comp.com/"}, "internal_link"),
    ({"dst_url": ""}, "invalid_destination"), ({"dst_url": None}, "invalid_destination"), ({"dst_url": "mailto:x@y.z"}, "invalid_destination"),
])
def test_rejections_have_one_specific_reason(mut, reason):
    r = {**row("https://a.org/p", "https://comp.com/x"), **mut}
    assert parse(r, "comp.com", NOW) == (None, reason)
    assert reason in competitor_sync.REJECT_REASONS


def test_invalid_destination_is_rejected_not_replaced_by_the_homepage():
    r = row("https://a.org/p")
    del r["dst_url"]
    assert parse(r, "comp.com", NOW) == (None, "invalid_destination")  # a link that was never reported must not be invented


def test_destination_with_junk_in_the_path_is_kept_not_rejected():
    """Real provider rows report hrefs like 'https://site.com/ style=' (a stray attribute fragment). The link exists and targets that host."""
    p, why = parse({**row("https://a.org/p"), "dst_url": "https://comp.com/ style="}, "comp.com", NOW)
    assert why is None and p["destination_url"] == "https://comp.com/ style=" and p["destination_domain"] == "comp.com"
    assert parse({**row("https://a.org/p"), "dst_url": "mailto:someone@gmail.com"}, "comp.com", NOW) == (None, "invalid_destination")  # no http(s) URL at all
    assert parse({**row("https://a.org/p"), "dst_url": "ftp://comp.com/x"}, "comp.com", NOW) == (None, "invalid_destination")


def test_optional_metadata_never_rejects_a_link():
    p, why = parse({"src_url": "https://a.org/p", "dst_url": "https://comp.com/"}, "comp.com", NOW)  # no anchor, rel, nofollow, dates, dr, type
    assert why is None and p["link_class"] == "unknown" and p["anchor_text"] is None and p["anchor_key"] == ""
    assert p["observed_on"] is None and p["first_seen"] is None and p["last_seen"] is None and p["domain_rating"] is None and p["published_at"] is None
    for kw, cls in (({"nofollow": 1, "rel": "nofollow"}, "nofollow"), ({"rel": "sponsored"}, "sponsored"), ({"rel": "ugc"}, "ugc"),
                    ({"rel": "nofollow,ugc", "nofollow": 1}, "ugc"), ({"nofollow": 0, "rel": ""}, "follow")):
        p, why = parse({**row("https://a.org/p", "https://comp.com/"), **kw}, "comp.com", NOW)
        assert why is None and p["link_class"] == cls, kw


def test_provider_comma_joined_rel_tokens_are_recognised():
    p = parse({**row("https://a.org/p", "https://comp.com/"), "rel": "nofollow,ugc", "nofollow": 1}, "comp.com", NOW)[0]
    assert p["is_ugc"] is True and p["is_nofollow"] is True  # the real provider sends 'nofollow,ugc'


def test_dates_and_raw_payload_are_mapped_without_inventing_values():
    raw = row("https://a.org/p", "https://comp.com/", seen="2026-03-05", dr=29)
    p = parse(raw, "comp.com", NOW)[0]
    assert p["raw"] == raw and p["raw"] is raw  # verbatim
    assert p["observed_on"] == date(2026, 3, 5) and p["first_seen"] == p["last_seen"] == datetime(2026, 3, 5, tzinfo=UTC)
    assert p["published_at"] is None  # seen_date is an observation date, never a publication date
    assert p["domain_rating"] == 29  # the REFERRING domain's rating (donor), kept under that meaning
    assert p["first_ingested_at"] == p["last_observed_at"] == NOW


def test_collapse_merges_observations_of_one_link_and_counts_in_page_duplicates():
    rs = [parse(x, "comp.com", NOW)[0] for x in (
        row("https://a.org/p", "https://comp.com/", seen="2026-03-01", anchor="A"),
        row("https://a.org/p", "https://comp.com/", seen="2026-05-01", anchor="A", nofollow=1, rel="nofollow"),  # newer, now nofollow
        row("https://a.org/p", "https://comp.com/", seen="2026-05-01", anchor="A", nofollow=1, rel="nofollow"),  # exact repeat
        row("https://a.org/p", "https://comp.com/", seen="2026-05-01", anchor="B"),  # a second, coexisting link
    )]
    links, obs, dup = collapse(rs)
    assert len(links) == 2 and len(obs) == 3 and dup == 1
    a = links[(rs[0]["fingerprint"], rs[0]["anchor_key"])]
    assert a["first_seen"] == datetime(2026, 3, 1, tzinfo=UTC) and a["last_seen"] == datetime(2026, 5, 1, tzinfo=UTC)
    assert a["link_class"] == "nofollow"  # the newest observation supplies the attributes


# ---------------- ingestion: instances, observations, history ----------------

async def stored(sf, sql):
    return await scalar(sf, sql)


async def test_anchor_variants_and_repeated_observations(env):
    sf, c, _ = env
    await comp_c(c, sf)
    data = [row("https://a.org/p", "https://comp1.com/", anchor="One", seen="2026-10-01"),
            row("https://a.org/p", "https://comp1.com/", anchor="Two", seen="2026-10-01"),  # coexisting link, same date
            row("https://a.org/p", "https://comp1.com/", anchor="One", seen="2026-08-01"),  # the same link, older observation
            row("https://a.org/p", "https://comp1.com/", anchor="One", seen="2026-08-01")]  # provider duplicate
    await run_sync(sf, FakeProvider({"comp1.com": data}))
    assert await stored(sf, "SELECT count(*) FROM competitor_backlinks") == 2  # two links, not four and not one
    assert await stored(sf, "SELECT count(*) FROM competitor_backlink_observations") == 3
    d = (await rows(sf, "SELECT backlink_count, observation_count, referring_domain_count FROM competitor_domains"))[0]
    assert tuple(d) == (2, 3, 1)
    one = (await rows(sf, "SELECT first_seen::date, last_seen::date FROM competitor_backlinks WHERE anchor_text = 'One'"))[0]
    assert (str(one[0]), str(one[1])) == ("2026-08-01", "2026-10-01")  # first = earliest observation, last = latest
    h = (await rows(sf, "SELECT records_received, records_inserted, records_updated, records_skipped, outcomes FROM competitor_sync_history"))[0]
    assert tuple(h[:4]) == (4, 2, 0, 1) and h[4]["observation_new"] == 3 and h[4]["duplicate_in_page"] == 1 and h[4]["rows_received"] == 4


async def test_raw_observation_history_is_preserved_not_overwritten(env):
    sf, c, _ = env
    await comp_c(c, sf)
    prov = FakeProvider({"comp1.com": [row("https://a.org/p", "https://comp1.com/", seen="2026-03-01", dr=10),
                                       row("https://a.org/p", "https://comp1.com/", seen="2026-06-01", dr=20)]})
    await run_sync(sf, prov)
    raws = await rows(sf, "SELECT observed_on::text, raw->>'dr', raw->>'seen_date' FROM competitor_backlink_observations ORDER BY observed_on")
    assert [tuple(r) for r in raws] == [("2026-03-01", "10", "2026-03-01"), ("2026-06-01", "20", "2026-06-01")]  # both provider rows kept verbatim
    assert await stored(sf, "SELECT raw->>'seen_date' FROM competitor_backlinks") == "2026-06-01"  # the link row holds the latest observation
    await make_due(sf)
    prov.data["comp1.com"] = [row("https://a.org/p", "https://comp1.com/", seen="2026-09-01", dr=30)]  # refresh brings a newer observation only
    await run_sync(sf, prov)
    assert await stored(sf, "SELECT count(*) FROM competitor_backlink_observations") == 3  # nothing was replaced
    assert await stored(sf, "SELECT raw->>'dr' FROM competitor_backlinks") == "30"
    assert await stored(sf, "SELECT first_seen::date::text FROM competitor_backlinks") == "2026-03-01"


async def test_older_observation_arriving_later_cannot_overwrite_newer_attributes(env):
    sf, c, _ = env
    await comp_c(c, sf)
    prov = FakeProvider({"comp1.com": [row("https://a.org/p", "https://comp1.com/", seen="2026-09-01", nofollow=1, rel="nofollow", dr=50)]})
    await run_sync(sf, prov)
    await make_due(sf)
    prov.data["comp1.com"] = [row("https://a.org/p", "https://comp1.com/", seen="2026-02-01", nofollow=0, rel="", dr=5)]  # an OLD observation, now first
    await run_sync(sf, prov)
    r = (await rows(sf, "SELECT link_class, is_nofollow, domain_rating, first_seen::date::text, last_seen::date::text FROM competitor_backlinks"))[0]
    assert tuple(r) == ("nofollow", True, 50.0, "2026-02-01", "2026-09-01")  # attributes of the newest observation; the date span widened
    assert await stored(sf, "SELECT count(*) FROM competitor_backlink_observations") == 2


async def test_changed_follow_status_in_a_newer_observation_updates_the_link(env):
    sf, c, _ = env
    await comp_c(c, sf)
    prov = FakeProvider({"comp1.com": [row("https://a.org/p", "https://comp1.com/", seen="2026-04-01", nofollow=0, rel="")]})
    await run_sync(sf, prov)
    await make_due(sf)
    prov.data["comp1.com"] = [row("https://a.org/p", "https://comp1.com/", seen="2026-09-01", nofollow=1, rel="nofollow")]
    await run_sync(sf, prov)
    assert await stored(sf, "SELECT count(*) FROM competitor_backlinks") == 1  # still ONE link
    assert (await rows(sf, "SELECT link_class FROM competitor_backlinks"))[0][0] == "nofollow"
    assert await stored(sf, "SELECT nofollow_count FROM competitor_domains") == 1


async def test_undated_rows_store_the_link_without_inventing_an_observation(env):
    sf, c, _ = env
    await comp_c(c, sf)
    await run_sync(sf, FakeProvider({"comp1.com": [{"src_url": "https://a.org/p", "dst_url": "https://comp1.com/", "anchor": "x"}]}))
    assert await stored(sf, "SELECT count(*) FROM competitor_backlinks") == 1
    assert await stored(sf, "SELECT count(*) FROM competitor_backlink_observations") == 0
    assert (await rows(sf, "SELECT outcomes->>'undated' FROM competitor_sync_history"))[0][0] == "1"
    assert await stored(sf, "SELECT first_seen IS NULL AND last_seen IS NULL FROM competitor_backlinks")


async def test_every_row_has_exactly_one_outcome_and_rejections_are_itemised(env):
    sf, c, _ = env
    await comp_c(c, sf)
    data = [row("https://ok.org/p", "https://comp1.com/", seen="2026-03-01"),
            row("https://ok.org/p", "https://comp1.com/", seen="2026-03-01"),  # in-page duplicate
            {**row("https://x.org/p"), "src_url": ""}, {**row("https://x.org/p"), "src_url": "ftp://x.org"},
            {**row("https://localhost/p")}, row("https://blog.comp1.com/p"), {**row("https://y.org/p"), "dst_url": None},
            row("https://nofollow.org/p", "https://comp1.com/", seen="2026-03-02", nofollow=1, rel="nofollow")]
    await run_sync(sf, FakeProvider({"comp1.com": data}))
    o = (await rows(sf, "SELECT outcomes FROM competitor_sync_history"))[0][0]
    assert o == {"rows_received": 8, "rejected_missing_source_url": 1, "rejected_invalid_source_url": 1, "rejected_unresolvable_source_domain": 1,
                 "rejected_internal_link": 1, "rejected_invalid_destination": 1, "duplicate_in_page": 1, "observation_new": 2,
                 "observation_existing": 0, "undated": 0, "cross_page_repeats": 0}
    assert sum(v for k, v in o.items() if k.startswith("rejected_") or k in ("duplicate_in_page", "observation_new", "observation_existing", "undated")) == o["rows_received"]
    q = (await rows(sf, "SELECT sync_quality, sync_warnings FROM competitor_domains"))[0]
    assert q[0] == "complete_with_warnings" and any("invalid_destination=1" in w for w in q[1]) and not any("internal" in w for w in q[1])
    assert await stored(sf, "SELECT records_skipped FROM competitor_sync_history") == 6  # 5 rejected + 1 duplicate (legacy counter)


def test_assess_flags_lost_rows_missing_pages_and_overlap():
    base = {"rows_received": 10, "observation_new": 10}
    assert assess(base, 10, False) == ("complete", [])
    assert assess({"rows_received": 10, "observation_new": 8}, 10, False)[0] == "complete_with_warnings"  # 2 rows unaccounted for
    assert "received 10 of the provider's 12 rows" in assess(base, 12, False)[1][0]
    assert assess({**base, "cross_page_repeats": 3}, 10, False)[0] == "complete_with_warnings"
    assert assess({"rows_received": 10, "rejected_internal_link": 10}, 10, False) == ("complete", [])  # internal links are expected, not a problem
    assert assess(base, 10, True)[0] == "complete_with_warnings"


# ---------------- pagination ----------------

async def test_clean_pagination_without_overlap_is_complete(env):
    sf, c, _ = env
    await comp_c(c, sf)
    data = [row(f"https://s{i}.org/p", "https://comp1.com/", seen=f"2026-10-{1 + i % 28:02d}") for i in range(55)]  # 6 pages of 10
    await run_sync(sf, FakeProvider({"comp1.com": data}))
    q = (await rows(sf, "SELECT sync_status, sync_quality, sync_warnings, backlink_count, observation_count, provider_total FROM competitor_domains"))[0]
    assert tuple(q) == ("completed", "complete", [], 55, 55, 55)
    assert await stored(sf, "SELECT pages_fetched FROM competitor_sync_history") == 6


async def test_rows_repeated_across_a_page_boundary_are_deduplicated_and_flagged(env):
    sf, c, prov = env
    await comp_c(c, sf)
    page1 = [row(f"https://s{i}.org/p", "https://comp1.com/", seen="2026-10-01") for i in range(10)]
    page2 = [page1[-1]] + [row(f"https://t{i}.org/p", "https://comp1.com/", seen="2026-10-01") for i in range(9)]  # tie at the boundary: repeated
    page3 = [row(f"https://u{i}.org/p", "https://comp1.com/", seen="2026-09-01") for i in range(5)]
    await run_sync(sf, FakeProvider({"comp1.com": page1 + page2 + page3}))
    assert await stored(sf, "SELECT count(*) FROM competitor_backlinks") == 24  # the repeat is not a new link
    o = (await rows(sf, "SELECT outcomes FROM competitor_sync_history"))[0][0]
    assert o["cross_page_repeats"] == 1 and o["observation_existing"] == 1 and o["observation_new"] == 24 and o["rows_received"] == 25
    q = (await rows(sf, "SELECT sync_status, sync_quality, sync_warnings FROM competitor_domains"))[0]
    assert q[0] == "completed" and q[1] == "complete_with_warnings" and "returned on two pages" in q[2][0]  # completed pagination is NOT the same as clean data


async def test_interrupted_sync_resumes_to_exactly_the_same_result(env):
    sf, c, _ = env
    await comp_c(c, sf)
    data = [row(f"https://s{i % 17}.org/p{i % 40}", "https://comp1.com/", anchor=f"a{i % 3}", seen=f"2026-{1 + i % 9:02d}-{1 + i % 27:02d}") for i in range(95)]
    clean = FakeProvider({"comp1.com": data})
    await run_sync(sf, clean)
    want = [tuple(r) for r in await rows(sf, "SELECT backlink_count, observation_count, referring_domain_count FROM competitor_domains")] + \
           [tuple(r) for r in await rows(sf, "SELECT outcomes - 'cross_page_repeats' FROM competitor_sync_history")]
    async with sf() as s, s.begin():
        for t in ("competitor_backlink_observations", "competitor_backlinks", "competitor_referring_domains", "competitor_sync_history"):
            await s.execute(text(f"DELETE FROM {t}"))  # test-only reset of the scratch DB, then the same data through an interrupted run
        await s.execute(text("UPDATE competitor_domains SET sync_status='pending', next_attempt_at=now(), checkpoint_page=1, checkpoint_sync_id=NULL, initial_sync_completed_at=NULL"))
    flaky = FakeProvider({"comp1.com": data}, fail_pages=[("comp1.com", 4)])
    await run_sync(sf, flaky)
    assert await stored(sf, "SELECT sync_status FROM competitor_domains") == "failed" and await stored(sf, "SELECT checkpoint_page FROM competitor_domains") == 4
    await make_due(sf)
    await run_sync(sf, flaky)
    got = [tuple(r) for r in await rows(sf, "SELECT backlink_count, observation_count, referring_domain_count FROM competitor_domains")] + \
          [tuple(r) for r in await rows(sf, "SELECT outcomes - 'cross_page_repeats' FROM competitor_sync_history")]
    assert got == want and [p for _, p in flaky.calls] == [1, 2, 3, 4, 4, 5, 6, 7, 8, 9, 10]  # page 4 retried once, pages 1-3 never refetched


# ---------------- the 5,250-row fixture ----------------

def growth_fixture(seed=7, instances=2427, observations=5049, dup_rows=198, cross_pages=3, per=1000):
    """Synthetic rows with the structure measured on the real provider data: many dated observations per link, coexisting anchors on one
    page, exact duplicates inside pages, a few rows repeated across page boundaries, ordered by seen_date descending."""
    rnd = random.Random(seed)
    days = [(date(2026, 10, 18) - timedelta(days=i * 2)).isoformat() for i in range(189)]
    inst = []
    for i in range(instances):
        k = i if i < instances - 108 else i - (instances - 108)  # the last 108 instances share a page pair with an earlier one: second anchor
        inst.append((f"https://d{k % 120}.org/page-{k}", f"https://comp1.com/{'' if k % 3 else 'landing-' + str(k % 5)}", f"anchor {i}" if i >= instances - 108 else f"anchor {k % 50}"))
    dates = [{rnd.choice(days)} for _ in inst]
    while sum(map(len, dates)) < observations:
        j = rnd.randrange(len(inst))
        if len(dates[j]) < 16:
            dates[j].add(rnd.choice(days))
    nf = {j for j in rnd.sample(range(len(inst)), 46)}
    rs = [row(s, d, anchor=a, seen=dt, nofollow=int(j in nf), rel="nofollow" if j in nf else "") for j, ((s, d, a), ds) in enumerate(zip(inst, dates)) for dt in ds]
    rnd.shuffle(rs)
    rs.sort(key=lambda r: r["seen_date"], reverse=True)
    for idx in sorted(rnd.sample(range(len(rs)), dup_rows), reverse=True):
        rs.insert(idx + 1, dict(rs[idx]))  # an exact duplicate right after the original
    for p in range(1, cross_pages + 1):
        rs.insert(p * per, dict(rs[p * per - 1]))  # a row repeated at the start of the next page
    return rs


def oracle(rs, per=1000):
    """Independent accounting of the fixture: instances, observations, in-page duplicates, cross-page repeats."""
    key = lambda r: ((url_key(r["src_url"]), url_key(r["dst_url"]), r["link_type"], normalize_anchor(r["anchor"])), r["seen_date"])  # noqa: E731
    earlier: set = set()
    dup = cross = new = 0
    for i in range(0, len(rs), per):
        page_keys: set = set()
        for r in rs[i:i + per]:
            if key(r) in page_keys:
                dup += 1
            page_keys.add(key(r))
        cross += len(page_keys & earlier)
        new += len(page_keys - earlier)
        earlier |= page_keys
    inst = {key(r)[0] for r in rs}
    latest: dict = {}
    for r in rs:
        k = key(r)[0]
        if k not in latest or r["seen_date"] >= latest[k]["seen_date"]:
            latest[k] = r
    return {"instances": len(inst), "observations": len(earlier), "dup": dup, "cross": cross, "new": new,
            "nofollow": sum(1 for r in latest.values() if r["nofollow"]), "domains": len({r["src_domain"] for r in rs})}


async def test_5250_row_fixture_accounts_for_every_row(sf, make_client):
    c = make_client([FakeProvider()], page_size=1000, GAP_CACHE_SECONDS=0)
    await mk_business(sf)
    await comp_c(c, sf)
    rs = growth_fixture()
    assert len(rs) == 5250
    want = oracle(rs)
    assert want["instances"] == 2427 and want["observations"] == 5049 and want["dup"] + want["cross"] == 201  # the shape measured on the real data
    prov = FakeProvider({"comp1.com": rs})
    await competitor_sync.run_due(sf, __import__("tests.conftest", fromlist=["settings"]).settings(page_size=1000), prov, "w")
    d = dict((await rows(sf, "SELECT * FROM (SELECT backlink_count AS bl, observation_count AS ob, referring_domain_count AS rd, nofollow_count AS nf, "
                              "provider_total AS pt, sync_status AS st, sync_quality AS q FROM competitor_domains) t"))[0]._mapping)
    assert (d["bl"], d["ob"], d["rd"], d["nf"], d["pt"], d["st"]) == (want["instances"], want["observations"], want["domains"], want["nofollow"], 5250, "completed")
    assert d["q"] == ("complete_with_warnings" if want["cross"] else "complete")
    o = (await rows(sf, "SELECT outcomes, records_received, records_inserted, records_updated, records_skipped, pages_fetched FROM competitor_sync_history"))[0]
    assert (o[0]["rows_received"], o[0]["observation_new"], o[0]["duplicate_in_page"], o[0]["cross_page_repeats"]) == (5250, want["observations"], want["dup"], want["cross"])
    assert o[0]["observation_new"] + o[0]["observation_existing"] + o[0]["duplicate_in_page"] == 5250  # every row has exactly one outcome
    assert (o[1], o[2], o[5]) == (5250, want["instances"], 6) and o[3] + o[2] > 0
    assert await stored(sf, "SELECT count(DISTINCT (fingerprint, anchor_key)) FROM competitor_backlinks") == want["instances"]  # no duplicate instances
    assert await stored(sf, "SELECT count(*) FROM competitor_backlink_observations") == want["observations"]
    # summary table and counters agree with the rows
    assert await stored(sf, "SELECT sum(backlinks_count) FROM competitor_referring_domains") == want["instances"]
    assert await stored(sf, "SELECT count(*) FILTER (WHERE is_nofollow) FROM competitor_backlinks") == want["nofollow"]

    # a repeat of the same provider data changes nothing (idempotent) and a different page order does not either
    before = (await rows(sf, "SELECT count(*), max(id) FROM competitor_backlinks"))[0]
    await make_due(sf)
    shuffled = list(rs)
    random.Random(1).shuffle(shuffled)
    prov.data["comp1.com"] = shuffled
    await competitor_sync.run_due(sf, __import__("tests.conftest", fromlist=["settings"]).settings(page_size=1000), prov, "w")
    assert tuple((await rows(sf, "SELECT count(*), max(id) FROM competitor_backlinks"))[0]) == tuple(before)
    last = (await rows(sf, "SELECT records_inserted, outcomes->>'observation_new', sync_type FROM competitor_sync_history ORDER BY id DESC LIMIT 1"))[0]
    assert tuple(last) == (0, "0", "refresh") and await stored(sf, "SELECT observation_count FROM competitor_domains") == want["observations"]
    assert await stored(sf, "SELECT backlink_count FROM competitor_domains") == want["instances"]


async def test_refresh_inserts_new_anchor_and_new_dates_only(env):
    sf, c, _ = env
    await comp_c(c, sf)
    base = [row("https://a.org/p", "https://comp1.com/", anchor="One", seen="2026-06-01"), row("https://b.org/p", "https://comp1.com/", seen="2026-06-01")]
    prov = FakeProvider({"comp1.com": base})
    await run_sync(sf, prov)
    await make_due(sf)
    prov.data["comp1.com"] = base + [row("https://a.org/p", "https://comp1.com/", anchor="One", seen="2026-09-01"),  # same link, new observation
                                     row("https://a.org/p", "https://comp1.com/", anchor="Two", seen="2026-09-01"),  # a new coexisting link
                                     row("https://c.org/p", "https://comp1.com/", seen="2026-09-01")]  # a new page
    await run_sync(sf, prov)
    assert await stored(sf, "SELECT count(*) FROM competitor_backlinks") == 4 and await stored(sf, "SELECT count(*) FROM competitor_backlink_observations") == 5
    h = (await rows(sf, "SELECT records_inserted, records_updated, outcomes->>'observation_new', outcomes->>'observation_existing' FROM competitor_sync_history ORDER BY id DESC LIMIT 1"))[0]
    assert tuple(h) == (2, 2, "3", "2")  # 2 new links, 2 existing links touched; 3 new observations, 2 repeated ones
    nxt = await scalar(sf, "SELECT next_refresh_at - last_successful_sync_at FROM competitor_domains")
    assert nxt == timedelta(days=18)
