from vacancy_analytics.sources.leaders.apple import build_body


def test_body_has_page() -> None:
    assert build_body(3)["page"] == 3


def test_body_has_no_filters() -> None:
    assert build_body(1)["filters"] == {}