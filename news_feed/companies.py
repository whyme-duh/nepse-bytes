"""Keeps the Company table in step with the companies listed on NEPSE."""
import requests
from bs4 import BeautifulSoup

from .models import Company

COMPANY_LIST_URL = "https://www.sharesansar.com/company-list"
# The endpoint answers larger pages with an empty 202 instead of an error.
PAGE_SIZE = 50

# ShareSansar's sector ids. Debentures, bonds, preference and promoter shares
# are left out: news is about the company, which its ordinary share represents.
SECTORS = {
    1: "Commercial Bank",
    3: "Development Bank",
    4: "Finance",
    6: "Hotel & Tourism",
    7: "Hydropower",
    8: "Life Insurance",
    9: "Manufacturing and Processing",
    12: "Microfinance",
    13: "Mutual Fund",
    15: "Non-Life Insurance",
    16: "Others",
    19: "Trading",
    20: "Investment",
}


def _cell_text(html: str) -> str:
    return BeautifulSoup(html, "html.parser").get_text().strip()


def fetch_sector(sector_id: int) -> list[tuple[str, str]]:
    """Returns every (symbol, name) in a sector. Raises if the list is incomplete."""
    companies = []
    while True:
        response = requests.get(
            COMPANY_LIST_URL,
            params={"draw": 1, "start": len(companies), "length": PAGE_SIZE, "sector": sector_id},
            headers={"User-Agent": "Mozilla/5.0", "X-Requested-With": "XMLHttpRequest"},
            timeout=20,
        )
        response.raise_for_status()
        payload = response.json()
        rows = payload["data"]
        if not rows:
            raise ValueError(f"Company list for sector {sector_id} stopped at {len(companies)} rows")

        companies += [(_cell_text(r["symbol"]).upper(), _cell_text(r["companyname"])) for r in rows]
        if len(companies) >= payload["recordsTotal"]:
            return companies


def sync_companies() -> int:
    """
    Adds new listings and refreshes names. Never deletes: a delisted company
    must stay attached to the articles that were written about it.
    """
    # Fetch everything before writing, so a failure part-way changes nothing.
    companies = [
        Company(symbol=symbol, name=name, sector=sector)
        for sector_id, sector in SECTORS.items()
        for symbol, name in fetch_sector(sector_id)
    ]
    Company.objects.bulk_create(
        companies,
        update_conflicts=True,
        unique_fields=["symbol"],
        update_fields=["name", "sector"],
    )
    return len(companies)
