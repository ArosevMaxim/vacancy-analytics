import pytest

from vacancy_analytics.sources.ats.collect import CollectionFailedError, check_health


def report(ok: int, not_found: int, failed: int) -> dict[str, int]:
    return {"boards": ok + not_found + failed, "ok": ok, "not_found": not_found, "failed": failed}


def test_dead_boards_are_fine() -> None:
    check_health(report(ok=90, not_found=10, failed=0))


def test_many_failed_raises() -> None:
    with pytest.raises(CollectionFailedError):
        check_health(report(ok=70, not_found=0, failed=30))


def test_nothing_ok_raises() -> None:
    with pytest.raises(CollectionFailedError):
        check_health(report(ok=0, not_found=100, failed=0))