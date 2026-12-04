async def test_metrics_requires_token_and_reports(make_client):
    c = make_client([], SCHEDULER_ADMIN_TOKEN="s3cret")
    assert (await c.get("/admin/metrics")).status_code == 401
    for _ in range(3):
        await c.get("/businesses?page_size=1")
    r = await c.get("/admin/metrics", headers={"X-Admin-Token": "s3cret"})
    assert r.status_code == 200
    j = r.json()
    assert j["requests"] >= 4 and j["latency_ms"]["p50"] is not None and j["failures_5xx"] == 0 and j["active_requests"] >= 1
    assert j["pool_wait_ms"]["p99"] is not None and j["request_sql_ms"]["p50"] is not None
    assert j["postgres"]["max_connections"] > 0 and "queue" in j and "backlink_records" in j["cumulative_inserts"]


async def test_metrics_disabled_without_token(make_client):
    assert (await make_client([]).get("/admin/metrics")).status_code == 403
