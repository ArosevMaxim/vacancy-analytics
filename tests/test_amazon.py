from vacancy_analytics.sources.leaders.amazon import RESULT_CAP, parse_facet, plan_slices


def test_parse_facet() -> None:
    assert parse_facet([{"USA": 10}, {"IND": 5}]) == {"USA": 10, "IND": 5}


def test_small_countries_are_single_slices() -> None:
    slices = plan_slices({"IND": 2330, "DEU": 743}, lambda country: {})
    assert slices == [
        {"normalized_country_code[]": "DEU"},
        {"normalized_country_code[]": "IND"},
    ]


def test_big_country_is_split_by_state() -> None:
    slices = plan_slices(
        {"USA": RESULT_CAP + 1},
        lambda country: {"Washington": 5510, "Texas": 2337},
    )
    assert slices == [
        {"normalized_country_code[]": "USA", "normalized_state_name[]": "Texas"},
        {"normalized_country_code[]": "USA", "normalized_state_name[]": "Washington"},
    ]