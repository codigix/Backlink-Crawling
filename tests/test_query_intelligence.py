"""Business intelligence, grounded/adaptive query generation, Keenable query formatting and search-result filtering.
Everything is mocked: no Keenable credit and no LLM call is ever spent here."""
import json
from uuid import uuid4
from datetime import UTC, datetime

from sqlalchemy import text

from app.integrations.base import ProviderError
from app.integrations.keenable import SearchHit
from app.integrations.llm import LLMError
from app.services import coordinator, profile_service, query_rotation, query_service, result_filter
from app.services import discovery_service as disc
from app.services.site_extractor import PageInfo, parse_page
from tests.conftest import scalar, settings
from tests.test_discovery import (DOMAIN, PAGES, FakeKeenable, FakeLLM, biz, good, model, save, seed_profile, site_transport, step)

RICH = dict(people=["Asha Rao"], known_content_titles=["Why Clinics Need Local SEO"], partners_and_clients=["Acme Dental"],
            target_locations=["Pune"], domain_variants=["codigix.co", "www.codigix.co", "codigix"])


def rich(**over):
    return model(**{**RICH, **over})


def hit(url, title="T", snippet="snippet"):
    return SearchHit(title, url, snippet)


# ---------------- business profiling ----------------

def test_parse_page_reads_contact_and_social_links_from_header_and_footer():
    html = ('<html><body><footer><a href="mailto:Hello@Codigix.co?subject=x">mail</a><a href="tel:+91 20 5555 0000">call</a>'
            '<a href="https://www.linkedin.com/company/codigix/">in</a><a href="https://example.org/">other</a></footer>'
            '<main><p>Some long enough paragraph about the company and what it does for clients.</p></main></body></html>')
    pg = parse_page(html, "https://codigix.co/contact")
    assert pg.emails == ["hello@codigix.co"] and pg.phones == ["+91 20 5555 0000"]
    assert pg.social_links == ["https://www.linkedin.com/company/codigix/"]


def test_site_facts_are_sourced_and_missing_fields_stay_empty():
    pg = PageInfo(url="https://codigix.co/contact", emails=["hello@codigix.co"], social_links=["https://www.linkedin.com/company/codigix/"],
                  schema_org=[{"type": "Organization", "address": {"addressLocality": "Pune", "addressCountry": "IN"}}])
    p = profile_service.add_site_facts(model(), DOMAIN, [pg])
    assert p.contact_info == {"phone": [], "email": ["hello@codigix.co"], "address": ["Pune, IN"]}
    assert p.social_handles == ["linkedin.com/company/codigix"]
    assert {"codigix.co", "www.codigix.co", "codigix"} <= set(p.domain_variants)
    assert all(e.url == "https://codigix.co/contact" for e in p.evidence[-3:])  # every extracted fact keeps its source URL
    bare = profile_service.add_site_facts(model(), DOMAIN, PAGES)
    assert bare.contact_info == {"phone": [], "email": [], "address": []} and bare.social_handles == []


async def test_invented_people_titles_and_partners_never_become_usable_facts():
    pages = [PageInfo(url="https://codigix.co/about", title="About", text="Founded by Asha Rao. Read: Why Clinics Need Local SEO. Clients include Acme Dental.")]
    llm = FakeLLM(good(people=["Asha Rao", "Invented Person"], known_content_titles=["Why Clinics Need Local SEO", "A Made Up Post"],
                       partners_and_clients=["Acme Dental", "Ghost Corp"]))
    p, source, _ = await profile_service.build_profile(llm, DOMAIN, pages, settings())
    assert (p.people, p.known_content_titles, p.partners_and_clients) == (["Asha Rao"], ["Why Clinics Need Local SEO"], ["Acme Dental"])
    assert {(u["field"], u["value"]) for u in p.uncertain_fields} == {("people", "Invented Person"), ("known_content_titles", "A Made Up Post"),
                                                                        ("partners_and_clients", "Ghost Corp")}


def test_new_profile_fields_default_empty_so_old_stored_profiles_still_load():
    p = profile_service.BusinessProfileModel.model_validate({"business_name": "Old"})
    assert p.people == [] and p.contact_info == {"phone": [], "email": [], "address": []} and p.uncertain_fields == []
    assert profile_service.profile_hash(rich()) != profile_service.profile_hash(model())  # new facts = new version, old one kept


async def test_stored_profile_is_reused_and_the_llm_is_not_asked_for_queries_again(sf):
    bid = await biz(sf)
    async with sf() as s, s.begin():
        await disc.enqueue_job(s, bid, "profile", datetime.now(UTC))
    client, _ = site_transport()
    cfg = settings(CRAWLEE_ALLOW_PRIVATE_HOSTS=True)
    llm = FakeLLM(good(), {"queries": [{"type": "brand_mention", "query": "codigix", "priority": 1, "reason": "brand"}]}, good())
    await disc.process_job(sf, cfg, llm, None, await disc.claim_job(sf, "w", cfg), client)
    assert llm.calls == 2  # one profile call, one query-batch call
    async with sf() as s, s.begin():
        await disc.enqueue_job(s, bid, "profile", datetime.now(UTC))
    await disc.process_job(sf, cfg, llm, None, await disc.claim_job(sf, "w", cfg), client)
    assert llm.calls == 3  # re-profiling reads the site once more, but unchanged profile -> no new query generation
    assert await scalar(sf, "select count(*) from business_profiles") == 1


# ---------------- query generation ----------------

def _llm_queries(*items):
    return FakeLLM({"queries": [{"type": t, "query": q, "priority": 1, "reason": "r"} for t, q in items]})


async def test_first_batch_is_typed_grounded_deduped_and_capped():
    llm = _llm_queries(("domain", "codigix.co"), ("content_title", "Why Clinics Need Local SEO codigix"),
                       ("content_title", "Ten Invented Headlines"),  # title not in the profile
                       ("person", "Asha Rao Codigix"), ("person", "Bob Unknown Codigix"),  # second person not in the profile
                       ("brand_location", "Codigix Pune"), ("brand_location", "Codigix Atlantis"),
                       ("platform", "site:medium.com Codigix"), ("platform", "site:evil.example Codigix"),  # host not a known platform
                       ("citation", "according to Codigix"), ("citation", "According to Codigix!"),  # duplicate after normalising
                       ("directories", "unrelated gardening shop"),  # no profile word
                       ("brand_mention", "https://codigix.co/ mentions"))  # URLs are never queries
    out = await query_service.generate_queries(llm, rich(), DOMAIN, settings(DISCOVERY_MAX_SEARCH_QUERIES=10))
    assert out[:6] == [("codigix.co", "domain"), ("Why Clinics Need Local SEO codigix", "content_title"), ("Asha Rao Codigix", "person"),
                   ("Codigix Pune", "brand_location"), ("site:medium.com Codigix", "platform"), ("according to Codigix", "citation")]
    assert "uncertain_fields" not in llm.prompts[0][1]  # unverified claims are never shown to the query writer
    capped = await query_service.generate_queries(_llm_queries(*[("brand_mention", f"codigix variant{i}x") for i in range(30)]), rich(), DOMAIN,
                                                  settings(DISCOVERY_MAX_SEARCH_QUERIES=10))
    assert len(capped) == 10


async def test_no_llm_templates_cover_types_but_only_from_known_facts():
    with_facts = await query_service.generate_queries(None, rich(), DOMAIN, settings(DISCOVERY_MAX_SEARCH_QUERIES=40))
    types = {c for _, c in with_facts}
    assert {"content_title", "person", "brand_location", "platform", "citation"} <= types
    assert ("Why Clinics Need Local SEO", "content_title") in with_facts
    without = {c for _, c in await query_service.generate_queries(None, model(), DOMAIN, settings(DISCOVERY_MAX_SEARCH_QUERIES=40))}
    assert not {"content_title", "person"} & without  # nothing known -> nothing invented
    assert with_facts[0][1] == "content_title"  # exact published titles lead


async def test_llm_failure_falls_back_to_templates():
    out = await query_service.generate_queries(FakeLLM(LLMError("down")), rich(), DOMAIN, settings())
    assert out and all(c in query_service.CATEGORIES for _, c in out)


def test_query_formatting_follows_observed_keenable_behaviour():
    on, off = settings(), settings(KEENABLE_SITE_OPERATOR=False)
    assert query_service.format_query('"Codigix" Pune site:medium.com', on) == "Codigix Pune site:medium.com"  # quotes not enforced -> natural text
    assert query_service.format_query("Codigix site:medium.com", off) == "Codigix medium"
    assert query_service.format_query('"Codigix"', settings(KEENABLE_QUOTES_ENFORCED=True)) == '"Codigix"'


async def test_follow_up_batch_is_limited_deduped_and_told_what_worked():
    llm = _llm_queries(*[("brand_mention", f"codigix reviews{i}x") for i in range(1)], ("content_title", "Why Clinics Need Local SEO"),
                       ("person", "Asha Rao Codigix"), ("brand_mention", "codigix"))
    perf = {"content_title": dict(queries=3, new=9, backlinks=4, ref_domains=3)}
    out = await query_rotation.generate_more(llm, rich(), DOMAIN, settings(), [("codigix", "brand_mention")], 2, perf)
    assert len(out) == 2 and ("codigix", "brand_mention") not in out
    assert "content_title: 3 queries" in llm.prompts[0][1]  # history reaches the prompt


def test_rank_adjustment_rewards_verified_referring_domains_not_volume():
    stats = {"content_title": dict(queries=3, results=90, new=30, ref_domains=6), "directories": dict(queries=3, results=150, new=60, ref_domains=0),
             "person": dict(queries=1, results=10, new=5, ref_domains=0)}
    assert query_rotation.rank_adjustment(stats, "content_title") == -20
    assert query_rotation.rank_adjustment(stats, "directories") == 15  # lots of results, nothing verified
    assert query_rotation.rank_adjustment(stats, "person") == 0  # too little history to judge
    assert query_rotation.rank_adjustment({}, "domain") == 0


async def _done_queries(sf, bid, h, yields, start=0):
    async with sf() as s, s.begin():
        for i, n in enumerate(yields):
            await s.execute(text("""INSERT INTO business_search_queries (business_id, profile_hash, query, normalized_query, category, status,
                new_urls_count, executed_at) VALUES (:b, :h, CAST(:q AS text), CAST(:q AS text), 'branded', 'done', :n, now() + make_interval(secs => :i))"""),
                            {"b": bid, "h": h, "q": f"q{uuid4().hex[:6]}{i}", "n": n, "i": start + i})


async def test_next_batch_is_generated_only_while_the_last_batch_was_productive(sf):
    bid = await seed_profile(sf, ["seed query"])
    h = (await scalar(sf, "select profile_hash from business_profiles"))
    st = settings(DISCOVERY_MORE_QUERIES_PER_CALL=3, DISCOVERY_MIN_BATCH_YIELD=3)
    assert not await query_rotation.saturated(sf, st, bid, h)  # no history: generate
    await _done_queries(sf, bid, h, [0, 1, 0])
    assert await query_rotation.saturated(sf, st, bid, h)  # 1 new candidate < 3: stop
    await _done_queries(sf, bid, h, [5, 0, 0], start=100)
    assert not await query_rotation.saturated(sf, st, bid, h)  # latest batch yielded 5


async def _unwait(sf):  # the idle loop parks the business until a query cooldown ends; the test moves on
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE pipeline_states SET next_attempt_at = NULL"))


async def test_coordinator_stops_generating_when_saturated_or_at_the_cap(sf):
    bid = await seed_profile(sf, ["seed query"])
    h = await scalar(sf, "select profile_hash from business_profiles")
    async with sf() as s, s.begin():
        await s.execute(text("UPDATE business_search_queries SET status = 'done', executed_at = now()"))
    llm = _llm_queries(("brand_mention", "codigix new angle"))
    k = FakeKeenable([])
    await step(sf, k, llm, DISCOVERY_MORE_QUERIES_PER_CALL=1, DISCOVERY_MIN_BATCH_YIELD=3)  # window of 1: 0 new < 3 -> saturated
    assert llm.calls == 0
    await _unwait(sf)
    await step(sf, k, llm, DISCOVERY_MORE_QUERIES_PER_CALL=1, DISCOVERY_MIN_BATCH_YIELD=0, DISCOVERY_MAX_QUERIES_PER_PROFILE=1)  # at the cap
    assert llm.calls == 0
    await _unwait(sf)
    await step(sf, k, llm, DISCOVERY_MORE_QUERIES_PER_CALL=1, DISCOVERY_MIN_BATCH_YIELD=0, DISCOVERY_MAX_QUERIES_PER_PROFILE=5)  # room + yield OK
    assert llm.calls == 1 and await scalar(sf, "select count(*) from business_search_queries where normalized_query = 'codigix new angle'") == 1


# ---------------- Keenable search + provenance ----------------

async def _seed_typed(sf, queries, prof=None):
    bid = await biz(sf)
    await save(sf, bid, prof or rich())
    row = await scalar(sf, "select profile_hash from business_profiles")
    pid = await scalar(sf, "select id from business_profiles")
    async with sf() as s, s.begin():
        await query_service.save_queries(s, bid, row, queries, datetime.now(UTC), profile_id=pid)
        await coordinator.ensure_state(s, bid)
    return bid


async def test_original_query_is_stored_formatted_query_is_sent_and_provenance_kept(sf):
    await _seed_typed(sf, [('"Codigix" Pune site:medium.com', "platform")])
    k = FakeKeenable([hit("https://medium.com/@x/codigix-review", "Codigix review", "A review of Codigix")])
    await step(sf, k, n=2)
    assert k.calls[0][0] == "Codigix Pune site:medium.com" and k.calls[0][2] == ["codigix.co"]
    assert await scalar(sf, """select concat_ws('|', q.query, q.category) from discovered_page_sources s
                               join business_search_queries q on q.id = s.query_id""") == '"Codigix" Pune site:medium.com|platform'


async def test_empty_search_result_completes_the_batch_and_records_zero(sf):
    await _seed_typed(sf, [("codigix", "brand_mention")])
    await step(sf, FakeKeenable([]), n=2)
    assert await scalar(sf, "select concat_ws('|', status, results_count, new_urls_count, relevant_count) from business_search_queries") == "done|0|0|0"
    assert await scalar(sf, "select status from discovery_batches") == "COMPLETED"


async def test_failed_search_keeps_the_query_for_a_retry(sf):
    await _seed_typed(sf, [("codigix", "brand_mention")])
    await step(sf, FakeKeenable(ProviderError("boom")), n=2)
    assert await scalar(sf, "select status from business_search_queries") == "pending"
    assert await scalar(sf, "select count(*) from crawl_queue") == 0


# ---------------- result filtering ----------------

def test_deterministic_classification():
    p, c = rich(brand_names=["Codigix"]), result_filter.classify_hit
    assert c(hit("https://blog.org/a", "Tools", "see codigix.co for details"), "service", p, DOMAIN) == "relevant_reference"
    assert c(hit("https://codigix.com.au/x", "Codigix Pty", "an unrelated Australian firm"), "service", p, DOMAIN) == "brand_mention"  # codigix.com != codigix.co
    assert c(hit("https://blog.org/a", "Why Clinics Need Local SEO", "..."), "service", p, DOMAIN) == "relevant_reference"
    assert c(hit("https://blog.org/a", "Interview with Asha Rao", "..."), "service", p, DOMAIN) == "relevant_reference"
    assert c(hit("https://blog.org/a", "Codigix is a great agency", "..."), "service", p, DOMAIN) == "brand_mention"
    assert c(hit("https://clutch.co/profile/codigix", "Codigix reviews", "..."), "service", p, DOMAIN) == "backlink_opportunity"
    assert c(hit("https://directory.org/seo-agencies", "Top SEO agencies list", "web development services"), "directories", p, DOMAIN) == "backlink_opportunity"
    assert c(hit("https://news.org/a", "Cooking tips", "pasta"), "industry", p, DOMAIN) == "irrelevant"
    assert c(hit("https://news.org/a", "Cooking tips", "pasta"), "brand_mention", p, DOMAIN) == "uncertain"  # targeted search, no signal


async def test_search_results_are_filtered_before_the_crawler_sees_them(sf):
    bid = await _seed_typed(sf, [("codigix seo", "service")])
    async with sf() as s, s.begin():  # one URL already crawled earlier
        await s.execute(text("""INSERT INTO crawl_queue (business_id, url, canonical_url, referring_domain, provider, status, next_crawl_at, first_discovered_at)
            VALUES (:b, 'https://old.org/p', 'old.org/p', 'old.org', 'keenable', 'completed', now(), now())"""), {"b": bid})
    hits = [hit("https://codigix.co/own", "Codigix", "own site"),
            hit("https://blog.org/post?utm_source=a", "Cite", "Via codigix.co"), hit("https://www.blog.org/post/", "Cite again", "codigix.co"),
            hit("https://news.org/pasta", "Cooking tips", "pasta"), hit("https://old.org/p", "Codigix", "codigix.co"),
            hit("https://mention.org/x", "Codigix wins award", "great work")]
    await step(sf, FakeKeenable(hits), n=2)
    reasons = dict((r["url"], r["reason"]) for r in json.loads(await scalar(sf, "select rejected::text from discovery_batches")))
    assert reasons == {"https://codigix.co/own": "own_domain", "https://www.blog.org/post/": "duplicate_in_results",
                       "https://news.org/pasta": "irrelevant", "https://old.org/p": "already_processed"}
    q = {u: p for u, p in [tuple(r) for r in (await _rows(sf, "select canonical_url, priority from crawl_queue where status = 'pending'"))]}
    assert len(q) == 2 and min(q.values()) < max(q.values())  # cited page outranks the plain brand mention
    assert await scalar(sf, "select relevant_count from business_search_queries") == 2
    assert await scalar(sf, "select count(*) from backlink_records") == 0  # discovery candidates are never stored as backlinks


async def _rows(sf, sql):
    async with sf() as s:
        return (await s.execute(text(sql))).all()


async def test_only_ambiguous_hits_reach_the_llm_and_failures_fall_back_to_uncertain(sf):
    await _seed_typed(sf, [("codigix mentions", "brand_mention")])
    hits = [hit("https://a.org/1", "Codigix wins", "x"), hit("https://b.org/2", "Weekly digest", "misc"), hit("https://c.org/3", "Other digest", "misc")]
    llm = FakeLLM({"results": [{"i": 0, "label": "irrelevant"}, {"i": 1, "label": "bogus-label"}]})
    await step(sf, FakeKeenable(hits), llm, n=2)
    assert llm.calls == 1 and "Codigix wins" not in llm.prompts[0][1]  # the clear brand mention was settled by rules
    assert await scalar(sf, "select count(*) from crawl_queue") == 2  # a.org (rule: brand mention) + c.org (bogus label -> uncertain); b.org was judged irrelevant


async def test_type_stats_credit_each_query_type_with_verified_referring_domains(sf):
    bid = await _seed_typed(sf, [("codigix mentions", "brand_mention"), ("codigix seo", "branded")])
    await step(sf, FakeKeenable([hit("https://a.org/p", "Codigix", "codigix.co"), hit("https://b.org/p", "Codigix", "codigix.co")]), n=2)
    async with sf() as s, s.begin():  # the crawler verified an anchor on a.org only
        await s.execute(text("UPDATE crawl_queue SET status = 'completed'"))
        await s.execute(text("""INSERT INTO crawl_attempts (queue_id, business_id, started_at, outcome, backlinks_found)
                                SELECT id, business_id, now(), 'ok', 2 FROM crawl_queue WHERE referring_domain = 'a.org'"""))
    st = await query_rotation.type_stats(sf, bid)
    assert st["brand_mention"] == dict(queries=1, results=2, new=2, relevant=2, crawled=2, backlinks=2, ref_domains=1)
    assert st["branded"]["queries"] == 0 and st["branded"]["ref_domains"] == 0
