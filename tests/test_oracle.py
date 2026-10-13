from vacancy_analytics.sources.leaders.oracle import build_url


def test_url_has_offset_last() -> None:
    url = build_url(400)
    assert url.endswith("offset=400")


def test_url_has_expand_and_facets() -> None:
    url = build_url(0)
    assert "expand=" in url
    assert "facetsList=" in url