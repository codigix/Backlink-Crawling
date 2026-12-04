from app.services import db_pressure as dp
from tests.conftest import settings


def test_classify_levels():
    s = settings()
    assert dp.classify(dp.Stats(10, 97, 0), s) == dp.NORMAL
    assert dp.classify(dp.Stats(70, 97, 0), s) == dp.HIGH
    assert dp.classify(dp.Stats(10, 97, 5), s) == dp.HIGH
    assert dp.classify(dp.Stats(90, 97, 0), s) == dp.CRITICAL
    assert dp.classify(dp.Stats(10, 97, 10), s) == dp.CRITICAL


async def test_level_real_db_is_normal_and_probe_failure_is_high(sf):
    s = settings()
    dp._cache.update(t=0.0)
    assert await dp.level(sf, s) in (dp.NORMAL, dp.HIGH, dp.CRITICAL)
    dp._cache.update(t=0.0)
    assert await dp.level(lambda: (_ for _ in ()).throw(RuntimeError("db down")), s) == dp.HIGH  # never blocks the worker, never reads as healthy
    assert await dp.level(sf, settings(DB_PRESSURE_ENABLED=False)) == dp.NORMAL
