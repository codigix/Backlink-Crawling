"""Browser smoke test, no DB/network: python -m scripts.browser_smoke   (run as the worker's Linux user)"""
from app.crawler import compat  # noqa: F401

import asyncio
import getpass
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from playwright.async_api import async_playwright

PAGE = b"<html><body><div id=x>static</div><script>document.getElementById('x').textContent='rendered-by-js'</script></body></html>"


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.send_header("Content-Type", "text/html"); self.end_headers(); self.wfile.write(PAGE)

    def log_message(self, *a): pass


async def main() -> None:
    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    async with async_playwright() as p:
        b = await p.chromium.launch(headless=True, chromium_sandbox=True)  # same value Crawlee passes by default; fails as root
        page = await b.new_page()
        await page.goto(f"http://127.0.0.1:{srv.server_port}/")
        html = await page.content()
        await b.close()
    srv.shutdown()
    assert "rendered-by-js" in html, html
    print("OK user=%s" % getpass.getuser())


asyncio.run(main())
