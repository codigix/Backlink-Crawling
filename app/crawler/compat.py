"""Import this BEFORE crawlee. Crawlee imports `impit` (a native HTTP client) at import time, and some
machines (Windows Application Control) block its DLL. We always use Crawlee's httpx client, so when the
real module cannot load, a stub with placeholder classes is enough for Crawlee to import."""
import sys
import types

try:
    import impit  # noqa: F401
except ImportError:
    _stub = types.ModuleType("impit")
    _stub.__getattr__ = lambda name: type(name, (Exception,), {}) if not name.startswith("__") else (_ for _ in ()).throw(AttributeError(name))
    sys.modules["impit"] = _stub
    _cookies = types.ModuleType("impit.cookies")
    _cookies.__getattr__ = _stub.__getattr__
    sys.modules["impit.cookies"] = _cookies
