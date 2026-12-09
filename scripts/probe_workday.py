import csv
import re

import httpx

from vacancy_analytics.sources.platforms.workday import WORKDAY_DIRECTORY

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)
HEADERS = {"Accept": "*/*", "User-Agent": BROWSER_UA}
JSON_HEADERS = {"Accept": "application/json", "Content-Type": "application/json"}

DATACENTERS = [1, 2, 3, 5, 10, 12, 101, 103]
CANDIDATES = [
    "adobe", "advantest", "airbnb", "alibaba", "amd", "americamovil",
    "analogdevices", "appliedmaterials", "arista", "arm", "asegroup", "asml",
    "atlassian", "att", "autodesk", "bce", "booking", "bookingholdings",
    "broadcom", "bt", "btgroup", "cadence", "capitalone", "cisco",
    "cloudflare", "coherent", "coinbase", "crowdstrike", "datadog", "dell",
    "deltaelectronics", "deutschetelekom", "disney", "doordash", "equinix",
    "ericsson", "fortinet", "foxconn", "garmin", "hp", "hpe", "ibm",
    "infineon", "intel", "intuit", "keyence", "keysight", "kioxia", "kla",
    "lamresearch", "lenovo", "logitech", "lumentum", "marvell", "mastercard",
    "mediatek", "meituan", "mercadolibre", "meta", "micron", "microstrategy",
    "monolithicpower", "murata", "netapp", "netease", "netflix", "nintendo",
    "nokia", "nvidia", "nxp", "oracle", "orange", "paloaltonetworks",
    "panasonic", "palantir", "paypal", "pdd", "qualcomm", "robinhood",
    "salesforce", "samsung", "sandisk", "sap", "schneiderelectric", "seagate",
    "sealimited", "servicenow", "shopify", "siemens", "skhynix", "smic",
    "snowflake", "softbank", "sony", "spacex", "spotify", "synopsys",
    "tata", "tcs", "tencent", "teconnectivity", "telefonica", "tesla",
    "texasinstruments", "tokyoelectron", "tsmc", "uber", "umc", "visa",
    "vmware", "workday", "xiaomi", "zoom",
]


def find_slugs(robots: str) -> list[str]:
    slugs = re.findall(r"^Allow:\s*/([A-Za-z0-9_-]+)/", robots, re.MULTILINE)
    if not slugs:
        slugs = re.findall(r"myworkdayjobs\.com/([A-Za-z0-9_-]+)/siteMap", robots)
    return list(dict.fromkeys(slugs))


def count_jobs(client: httpx.Client, base: str, tenant: str, slug: str) -> int | None:
    url = f"{base}/wday/cxs/{tenant}/{slug}/jobs"
    body = {"appliedFacets": {}, "limit": 20, "offset": 0, "searchText": ""}
    try:
        response = client.post(url, json=body, headers=JSON_HEADERS)
    except httpx.RequestError:
        return None
    if response.status_code != 200:
        return None
    try:
        return int(response.json().get("total", 0))
    except ValueError:
        return None


def probe(client: httpx.Client, tenant: str) -> tuple[str, list[tuple[str, int]]] | None:
    for dc in DATACENTERS:
        base = f"https://{tenant}.wd{dc}.myworkdayjobs.com"
        try:
            robots = client.get(f"{base}/robots.txt")
        except httpx.RequestError:
            continue
        if robots.status_code != 200:
            continue
        sites: list[tuple[str, int]] = []
        for slug in find_slugs(robots.text):
            total = count_jobs(client, base, tenant, slug)
            if total:
                sites.append((slug, total))
        if sites:
            return f"wd{dc}", sites
    return None


def main() -> None:
    rows: list[tuple[str, str, str, int]] = []
    with httpx.Client(headers=HEADERS, timeout=20.0, follow_redirects=True) as client:
        for tenant in CANDIDATES:
            result = probe(client, tenant)
            if not result:
                print(f"{tenant:<14} не найден")
                continue
            dc, sites = result
            total = sum(count for _, count in sites)
            print(f"{tenant:<14} {dc:<6} сайтов: {len(sites):<3} вакансий: {total}")
            for slug, count in sites:
                rows.append((tenant, dc, slug, count))
    save(rows, WORKDAY_DIRECTORY)
    print(f"\nСохранено сайтов: {len(rows)}")

def save(rows: list[tuple[str, str, str, int]], path: str) -> None:
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["tenant", "datacenter", "site_slug", "jobs_at_probe"])
        writer.writerows(rows)

if __name__ == "__main__":
    main()
