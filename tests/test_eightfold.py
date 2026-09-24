from vacancy_analytics.sources.platforms.eightfold import TENANTS, search_url


def test_search_url_pcsx() -> None:
    assert search_url("https://jobs.nvidia.com", "pcsx") == (
        "https://jobs.nvidia.com/api/pcsx/search"
    )


def test_search_url_apply() -> None:
    assert search_url("https://explore.jobs.netflix.net", "apply") == (
        "https://explore.jobs.netflix.net/api/apply/v2/jobs"
    )


def test_tenants_are_complete() -> None:
    for name, config in TENANTS.items():
        assert set(config) == {"base_url", "domain", "api"}, name
        assert config["api"] in {"pcsx", "apply"}, name