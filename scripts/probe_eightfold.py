import csv

import httpx

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
)
HEADERS = {"Accept": "application/json", "User-Agent": BROWSER_UA}
HOSTS = ["https://jobs.nvidia.com", "https://explore.jobs.netflix.net"]
PATHS = {"pcsx": "/api/pcsx/search", "apply": "/api/apply/v2/jobs"}

DOMAINS = [
    "adobe.com", "airbnb.com", "alibaba.com", "amd.com", "arista.com",
    "arm.com", "asml.com", "atlassian.com", "att.com", "autodesk.com",
    "booking.com", "broadcom.com", "cadence.com", "chevron.com", "cisco.com",
    "cloudflare.com", "coinbase.com", "crowdstrike.com", "datadoghq.com",
    "dell.com", "disney.com", "doordash.com", "equinix.com", "ericsson.com",
    "fortinet.com", "garmin.com", "hp.com", "hpe.com", "ibm.com",
    "infineon.com", "intel.com", "intuit.com", "kla.com", "lenovo.com",
    "logitech.com", "marvell.com", "mastercard.com", "mediatek.com",
    "mercadolibre.com", "micron.com", "netapp.com", "netflix.com",
    "nintendo.com", "nokia.com", "nvidia.com", "nxp.com", "oracle.com",
    "paloaltonetworks.com", "panasonic.com", "palantir.com", "paypal.com",
    "qualcomm.com", "salesforce.com", "samsung.com", "sandisk.com", "sap.com",
    "seagate.com", "servicenow.com", "shopify.com", "siemens.com",
    "snowflake.com", "sony.com", "spacex.com", "spotify.com", "synopsys.com",
    "tcs.com", "tencent.com", "te.com", "tesla.com", "ti.com", "tsmc.com",
    "uber.com", "visa.com", "vmware.com", "vodafone.com", "xiaomi.com",
    "zoom.us",
]


def probe(client: httpx.Client, domain: str) -> tuple[str, str, int] | None:
    for host in HOSTS:
        for api, path in PATHS.items():
            params: dict[str, str | int] = {"domain": domain, "start": 0, "num": 10}
            if api == "pcsx":
                params.update({"query": "", "location": "", "sort_by": "timestamp"})
            try:
                response = client.get(f"{host}{path}", params=params)
            except httpx.RequestError:
                continue
            if response.status_code != 200:
                continue
            try:
                payload = response.json()
            except ValueError:
                continue
            data = payload.get("data") or payload
            count = int(data.get("count", 0))
            if count:
                return host, api, count
    return None


def main() -> None:
    rows: list[tuple[str, str, str, int]] = []
    with httpx.Client(headers=HEADERS, timeout=20.0, follow_redirects=True) as client:
        for domain in DOMAINS:
            result = probe(client, domain)
            if result:
                host, api, count = result
                print(f"{domain:<24} api={api:<6} вакансий: {count}")
                rows.append((domain.split(".")[0], host, api, count))
            else:
                print(f"{domain:<24} не на Eightfold")
    with open("seeds/eightfold-tenants.csv", "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["tenant", "base_url", "api", "jobs_at_probe"])
        writer.writerows(rows)
    print(f"\nСохранено тенантов: {len(rows)}")


if __name__ == "__main__":
    main()