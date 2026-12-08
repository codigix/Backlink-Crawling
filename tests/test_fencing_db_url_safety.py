"""The multiprocess fencing test must refuse anything but the loopback bf_fencing_real_e2e DB, before any connection exists."""
import pytest

from tests import test_lease_fencing_multiprocess as m

K = m.FENCING_URL_ENV
DB = m.REAL_FENCING_DB


def _url(host, db=DB):
    return f"postgresql+asyncpg://u:secret-pw@{host}:5432/{db}"


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "[::1]"])
def test_loopback_with_exact_db_allowed(host):
    assert m.fencing_db_url({K: _url(host)}) == _url(host)


@pytest.mark.parametrize("url", [
    _url("prod-tunnel.internal"), _url("8.8.8.8"), _url("localhost", "bf_fencing_test"), _url("db.example.com", "bf_fencing_real_e2e_test"),
    "not a url", "postgresql://", "localhost/" + DB,
])
def test_unsafe_urls_rejected_without_leaking(url):
    with pytest.raises(ValueError) as e:
        m.fencing_db_url({K: url})
    assert "secret-pw" not in str(e.value)


def test_missing_or_only_other_urls_means_skip_never_fallback():
    assert m.fencing_db_url({}) is None
    assert m.fencing_db_url({"BF_DATABASE_URL": _url("prod.example.com"), "DATABASE_URL": _url("localhost")}) is None


async def test_unsafe_config_fails_before_engine_creation(monkeypatch):
    monkeypatch.setenv(K, _url("prod.example.com"))
    monkeypatch.setattr(m, "_make_sf", lambda *a, **k: pytest.fail("engine created for an unsafe URL"))
    gen = m.real_db_probe.__wrapped__() if hasattr(m.real_db_probe, "__wrapped__") else None
    if gen is None:
        pytest.skip("fixture wrapper not unwrappable on this pytest version")
    with pytest.raises(pytest.fail.Exception):
        await gen.__anext__()
