async def test_crawling_now_lists_only_leased_or_running(make_client, sf):
    from sqlalchemy import text
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO businesses (id, domain, normalized_domain, original_url) VALUES (1,'a.com','a.com','a.com'),(2,'b.com','b.com','b.com')"))
        for i, (b, st) in enumerate([(1, "running"), (1, "leased"), (2, "pending")]):
            await s.execute(text("INSERT INTO crawl_queue (business_id,url,canonical_url,referring_domain,provider,status,first_discovered_at,next_crawl_at,lease_expires_at) "
                                 "VALUES (:b,:u,:u,'x.com','crawlee',:s, now(), now(), now()+interval '5 min')"), {"b": b, "u": f"https://x.com/{i}", "s": st})
    r = await make_client([]).get("/discovery/pipeline/crawling-now")
    assert r.status_code == 200 and r.json() == [{"business": "a.com", "running": 1, "leased": 1}]
