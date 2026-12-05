from datetime import datetime, timezone

from ecom_common.datastores import utc_iso


def test_naive_time_gets_utc_marker() -> None:
    assert utc_iso(datetime(2026, 12, 5, 10, 16, 5)).endswith("+00:00")


def test_aware_time_is_kept() -> None:
    assert utc_iso(datetime(2026, 12, 5, 10, 16, 5, tzinfo=timezone.utc)) == "2026-12-05T10:16:05+00:00"
