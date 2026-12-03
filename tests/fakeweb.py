"""A local multi-host web server for crawler tests. Fake hostnames (alpha.example, ...) are mapped to
127.0.0.1 inside the event loop's resolver, so Crawlee's real HTTP stack runs end to end without the internet."""
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FakeWeb:
    def __init__(self):
        self.sites: dict[str, dict[str, tuple]] = {}  # host -> path -> (status, headers, body)
        self.hits: list[tuple[str, str]] = []  # (host, path) in arrival order
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):  # silence
                pass

            def do_GET(self):
                host = (self.headers.get("Host") or "").split(":")[0]
                outer.hits.append((host, self.path))
                status, headers, body = outer.sites.get(host, {}).get(self.path, (404, {}, "not found"))
                data = body.encode() if isinstance(body, str) else body
                self.send_response(status)
                headers = {"Content-Type": "text/html; charset=utf-8", **headers}
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        self.server.shutdown()
        self.server.server_close()

    def page(self, host: str, path: str, body: str, status: int = 200, headers: dict | None = None):
        self.sites.setdefault(host, {})[path] = (status, headers or {}, body)

    def url(self, host: str, path: str = "/") -> str:
        return f"http://{host}:{self.port}{path}"

    def hits_for(self, host: str) -> list[str]:
        return [p for h, p in self.hits if h == host]

    def map_hosts(self, monkeypatch):
        """Resolve every fake host to 127.0.0.1. Patching socket.getaddrinfo covers asyncio, anyio and httpx alike."""
        real = socket.getaddrinfo

        def patched(host, *a, **kw):
            name = host.decode() if isinstance(host, bytes) else host  # asyncio passes bytes
            return real("127.0.0.1" if name in self.sites else host, *a, **kw)

        monkeypatch.setattr(socket, "getaddrinfo", patched)
