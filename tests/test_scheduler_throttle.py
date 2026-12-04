"""A business whose only due crawl work sits on 429-throttled domains must not hold a scheduler seat; it comes back by itself."""
from datetime import timedelta

from sqlalchemy import text

from app.models import Business, CrawlQueue, DiscoveryBatch, PipelineState
from app.services import scheduler
from tests.conftest import scalar
from tests.test_scheduler import H, T0, cfg


async def make(sf, name, *, rows=(), batch="CRAWLING", state="RUNNING"):
    """rows: [(domain, status)] crawl rows of the open batch."""
    async with sf() as s, s.begin():
        b = Business(domain=f"{name}.com", original_url=f"https://{name}.com", normalized_domain=f"{name}.com")
        s.add(b)
        await s.flush()
        s.add(PipelineState(business_id=b.id, status=state))
        bt = None
        if batch:
            bt = DiscoveryBatch(business_id=b.id, batch_number=1, status=batch, page_budget=1000)
            s.add(bt)
            await s.flush()
        for i, (dom, st) in enumerate(rows):
            s.add(CrawlQueue(business_id=b.id, url=f"https://{dom}/{i}", canonical_url=f"https://{dom}/{i}", referring_domain=dom,
                             provider="keenable", status=st, next_crawl_at=T0 - H, first_discovered_at=T0 - H, batch_id=bt.id if bt else None,
                             lease_owner="w" if st in ("leased", "running") else None,
                             lease_expires_at=T0 + H if st in ("leased", "running") else None))
        return b.id


async def block(sf, domain, until):
    async with sf() as s, s.begin():
        await s.execute(text("INSERT INTO domain_throttle (domain, blocked_until, updated_at) VALUES (:d, :u, :n) "
                             "ON CONFLICT (domain) DO UPDATE SET blocked_until = :u"), {"d": domain, "u": until, "n": T0})


async def status(sf, bid):
    async with sf() as s:
        return (await s.execute(text("SELECT status FROM execution_turns WHERE business_id = :b ORDER BY id DESC LIMIT 1"), {"b": bid})).scalar_one_or_none()


async def ticks(sf, c, start, n=3):
    for i in range(n):
        await scheduler.tick(sf, c, start + timedelta(seconds=10 * i))


async def test_only_throttled_work_yields_the_seat_and_waiting_business_is_admitted(sf):
    c = cfg(cap=1)
    a = await make(sf, "a", rows=[("slow.org", "pending"), ("slow.org", "retry_wait")])
    b = await make(sf, "b", rows=[("fast.org", "pending")])
    await scheduler.tick(sf, c, T0)
    assert await status(sf, a) == "active" and await status(sf, b) is None  # a holds the only seat while its work is claimable
    await block(sf, "slow.org", T0 + 2 * H)  # 429 arrives
    await ticks(sf, c, T0 + timedelta(seconds=10))
    assert await status(sf, a) == "completed" and await status(sf, b) == "active"  # exactly one seat, handed over
    assert await scalar(sf, "SELECT count(*) FROM execution_turns WHERE status IN ('active','draining')") == 1
    assert await scalar(sf, "SELECT count(*) FROM crawl_queue WHERE business_id = :b AND status IN ('pending','retry_wait')", b=a) == 2  # nothing lost
    assert await scalar(sf, "SELECT status FROM discovery_batches WHERE business_id = :b", b=a) == "CRAWLING"  # not completed
    assert await scalar(sf, "SELECT status FROM pipeline_states WHERE business_id = :b", b=a) == "RUNNING"  # not paused


async def test_readmitted_automatically_after_throttle_expiry_and_after_restart(sf):
    c = cfg(cap=1)
    a = await make(sf, "a", rows=[("slow.org", "pending")])
    await block(sf, "slow.org", T0 + H)
    await ticks(sf, c, T0)
    assert await scalar(sf, "SELECT count(*) FROM execution_turns WHERE status IN ('active','draining')") == 0
    await scheduler.on_worker_start(sf, T0 + timedelta(minutes=30))  # restart while the work is deferred
    await ticks(sf, c, T0 + timedelta(minutes=30))
    assert await scalar(sf, "SELECT count(*) FROM execution_turns WHERE status IN ('active','draining')") == 0  # still throttled
    await ticks(sf, c, T0 + H + timedelta(seconds=1))  # throttle over
    assert await status(sf, a) == "active"
    assert await scalar(sf, "SELECT count(*) FROM execution_turns WHERE business_id = :b AND status = 'active'", b=a) == 1


async def test_mixed_throttled_and_claimable_keeps_its_seat(sf):
    c = cfg(cap=1)
    a = await make(sf, "a", rows=[("slow.org", "pending"), ("fast.org", "pending")])
    await block(sf, "slow.org", T0 + 2 * H)
    await ticks(sf, c, T0)
    assert await status(sf, a) == "active"


async def test_active_lease_is_never_released_even_if_all_other_rows_are_throttled(sf):
    c = cfg(cap=1)
    a = await make(sf, "a", rows=[("slow.org", "pending"), ("fast.org", "leased")])
    await block(sf, "slow.org", T0 + 2 * H)
    await ticks(sf, c, T0)
    assert await status(sf, a) == "active"


async def test_pending_search_work_holds_the_seat(sf):
    c = cfg(cap=1)
    a = await make(sf, "a", rows=[("slow.org", "pending")], batch="SEARCH_PENDING")
    await block(sf, "slow.org", T0 + 2 * H)
    await ticks(sf, c, T0)
    assert await status(sf, a) == "active"


async def test_finished_crawling_batch_keeps_the_seat_so_it_can_complete(sf):
    c = cfg(cap=1)
    a = await make(sf, "a", rows=[("fast.org", "completed")])
    await ticks(sf, c, T0)
    assert await status(sf, a) == "active"


async def test_no_open_batch_still_counts_as_work(sf):
    c = cfg(cap=1)
    a = await make(sf, "a", batch=None)  # RUNNING loop with nothing open: the next search is work
    await ticks(sf, c, T0)
    assert await status(sf, a) == "active"
