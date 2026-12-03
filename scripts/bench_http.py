"""Real-HTTP load test of a running server (any number of uvicorn workers): N clients, fixed request count, latency percentiles.

  python -m scripts.bench_http http://127.0.0.1:8780 "/businesses/bench.com/backlink-gap" --conc 10 --n 200 [--gzip]

Reports average / p50 / p95 / p99 in ms and the response bytes actually transferred (compressed when --gzip). Refuses non-local hosts."""
import argparse
import asyncio
import statistics
import time
from urllib.parse import urlparse

import httpx


def pct(v, p):
    return sorted(v)[min(len(v) - 1, int(len(v) * p))]


async def main(a) -> None:
    bases = a.base.split(",")  # several comma-separated servers = a round-robin load balancer in front of N single-worker processes
    assert all(urlparse(b).hostname in ("127.0.0.1", "localhost") for b in bases), "local servers only"
    lat: list[float] = []
    size = 0
    headers = {"Accept-Encoding": "gzip" if a.gzip else "identity"}
    clients = [httpx.AsyncClient(base_url=b, headers=headers, timeout=a.timeout, limits=httpx.Limits(max_connections=a.conc)) for b in bases]
    try:
        for c in clients:
            r = await c.get(a.path)  # warm-up of every server; also checks the status
            assert r.status_code == 200, (r.status_code, r.text[:200])
        size = int(r.headers.get("content-length", len(r.content)))
        bad = 0
        turn = iter(range(10**9))

        async def worker(k):
            nonlocal bad
            for _ in range(k):
                t = time.perf_counter()
                resp = await clients[next(turn) % len(clients)].get(a.path)
                lat.append((time.perf_counter() - t) * 1000)
                bad += resp.status_code != 200

        t0 = time.perf_counter()
        await asyncio.gather(*[worker(a.n // a.conc) for _ in range(a.conc)])
        wall = time.perf_counter() - t0
    finally:
        for c in clients:
            await c.aclose()
    print(f"{a.label or a.path:<44} c={a.conc:<3} n={len(lat):<4} avg={statistics.mean(lat):8.1f} p50={pct(lat, .5):8.1f} p95={pct(lat, .95):8.1f} "
          f"p99={pct(lat, .99):8.1f} ms  rps={len(lat) / wall:6.1f}  bytes={size:>8}  errors={bad}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("base")
    ap.add_argument("path")
    ap.add_argument("--conc", type=int, default=10)
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--gzip", action="store_true")
    ap.add_argument("--label", default="")
    ap.add_argument("--timeout", type=float, default=120)
    asyncio.run(main(ap.parse_args()))
