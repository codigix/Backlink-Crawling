"""RFC 9309 robots.txt matching: product-token groups are combined ('*' only when none match), `*` / `$` patterns,
case-sensitive paths, percent-encoding normalisation, longest match wins and Allow wins a tie, no match = allowed."""
import re
from urllib.parse import urlsplit

_UNRESERVED = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")


def normalize(s: str) -> str:
    """Percent-encode non-unreserved octets (UTF-8, upper-case hex); decode %XX only when it is an unreserved character.
    Reserved characters stay as written, and an encoded reserved character (%2F) never equals its literal form."""
    out, i, b = [], 0, s.encode("utf-8", "surrogateescape")
    while i < len(b):
        c = b[i]
        if c == 0x25 and i + 2 < len(b) + 0 and re.fullmatch(rb"[0-9A-Fa-f]{2}", b[i + 1:i + 3] or b""):
            ch = chr(int(b[i + 1:i + 3], 16))
            out.append(ch if ch in _UNRESERVED else "%" + b[i + 1:i + 3].decode().upper())
            i += 3
        elif chr(c) in _UNRESERVED or chr(c) in ":/?#[]@!$&'()*+,;=":
            out.append(chr(c))
            i += 1
        else:
            out.append("%%%02X" % c)
            i += 1
    return "".join(out)


class Rules:
    def __init__(self, text: str, token: str):
        token = token.lower()
        groups: list[tuple[list[str], list[tuple[bool, str]], list[float]]] = []
        cur_agents: list[str] = []
        cur = None
        for raw in text.splitlines():
            line = raw.split("#", 1)[0].strip()
            if ":" not in line:
                continue  # malformed line: ignored, parsing continues
            key, _, val = line.partition(":")
            key, val = key.strip().lower(), val.strip()
            if key == "user-agent":
                if cur is None or cur[1] or cur[2]:  # a new group starts after the previous one had rules
                    cur_agents = []
                    cur = (cur_agents, [], [])
                    groups.append(cur)
                cur_agents.append(val.lower())
            elif cur is not None and key in ("allow", "disallow"):
                if val:  # empty Allow/Disallow = no rule
                    cur[1].append((key == "allow", normalize(val)))
            elif cur is not None and key == "crawl-delay":
                try:
                    cur[2].append(float(val))
                except ValueError:
                    pass
        matched = [g for g in groups if token in g[0]] or [g for g in groups if "*" in g[0]]
        self.rules = [(allow, pat, self._compile(pat)) for g in matched for allow, pat in g[1]]
        delays = [d for g in matched for d in g[2]]
        self.crawl_delay = max(delays) if delays else None

    @staticmethod
    def _compile(pat: str) -> re.Pattern:
        end = pat.endswith("$")
        body = pat[:-1] if end else pat
        rx = ".*".join(re.escape(p) for p in body.split("*"))
        return re.compile(rx + ("$" if end else ""), re.S)

    def allowed(self, url: str) -> bool:
        p = urlsplit(url)
        if (p.path or "/") == "/robots.txt":
            return True
        target = normalize((p.path or "/") + (f"?{p.query}" if p.query else ""))
        best_len, best_allow = -1, True
        for allow, pat, rx in self.rules:
            if rx.match(target):
                n = len(pat)
                if n > best_len or (n == best_len and allow):
                    best_len, best_allow = n, allow
        return best_allow
