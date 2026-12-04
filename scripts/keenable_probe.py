"""One-off Keenable operator probe (6 searches). Run once, then set KEENABLE_OPERATORS accordingly; never per business.
    .venv\\Scripts\\python.exe scripts\\keenable_probe.py"""
import asyncio
from urllib.parse import urlsplit

from app.core.config import Settings
from app.integrations.keenable import KeenableClient

HOST, PHRASE = "docs.python.org", "structured concurrency"


def hosts(hits):
    return [urlsplit(h.url).hostname or "" for h in hits]


def phrase_share(hits):
    return sum(PHRASE in f"{h.title} {h.snippet or ''}".lower() for h in hits), len(hits)


async def main():
    k = KeenableClient(Settings())
    base = await k.search("python asyncio", 10)
    site = await k.search(f"python asyncio site:{HOST}", 10)
    nsite = await k.search(f"python asyncio -site:{HOST}", 10)
    quoted = await k.search(f'"{PHRASE}" python', 10)
    plain = await k.search(f"{PHRASE} python", 10)
    api_excl = await k.search("python asyncio", 10, exclude_domains=[HOST])
    print("baseline hosts          :", hosts(base))
    print("site: hosts             :", hosts(site), "-> operator honoured" if site and all(HOST in x for x in hosts(site)) else "-> IGNORED")
    print("-site: hosts            :", hosts(nsite), "-> honoured" if base and any(HOST in x for x in hosts(base)) and not any(HOST in x for x in hosts(nsite)) else "-> IGNORED/untestable")
    print("quoted phrase in text   : %d/%d" % phrase_share(quoted), "| unquoted: %d/%d" % phrase_share(plain))
    print("exclude_domains param   :", hosts(api_excl), "-> works" if not any(HOST in x for x in hosts(api_excl)) else "-> IGNORED")


asyncio.run(main())
