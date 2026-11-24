"""Source 3 (API with a key): USDA FoodData Central, branded foods sold in the US.

One search per search term of each category (mappings/category_mapping.csv,
column usda_queries), POST /foods/search with dataType Branded, paged with
pageNumber until totalPages or FDC_MAX_PAGES. Pages are saved as
<category_key>__q<term number>_page<NNN>.json. The key comes from .env
(FDC_API_KEY) and travels in the X-Api-Key header, never in the URL: a URL ends
up in logs, error messages and the manifest, a header does not.
Without a key the shared DEMO_KEY works for a test, at a much lower rate limit.

Branded foods report nutrients per 100 g; sugars are nutrient number 269
(g) and sodium 307 (mg), which staging turns into salt (g) = sodium x 2.5 / 1000.
"""
import logging
import os
import time

from src import config
from src.extract.common import (make_session, new_run_id, raw_folder,
                                record_manifest, save_raw)

log = logging.getLogger("extract.usda_fdc")
SOURCE = "usda_fdc"


def api_key() -> str:
    key = os.getenv("FDC_API_KEY", "").strip()
    if not key:
        log.warning("FDC_API_KEY is not set in .env: using DEMO_KEY (low rate limit)")
        return "DEMO_KEY"
    return key


def fetch_category(session, category_key, query, folder, run_id, max_pages, key, term=0) -> int:
    page, pages, total = 1, 1, 0
    while page <= min(pages, max_pages):
        body = {"query": query, "dataType": ["Branded"],
                "pageSize": config.FDC_PAGE_SIZE, "pageNumber": page}
        response = session.post(config.FDC_SEARCH_URL, headers={"X-Api-Key": key}, json=body,
                                timeout=config.TIMEOUT_SECONDS)
        if response.status_code == 403:
            raise RuntimeError("USDA refused the API key: check FDC_API_KEY in .env")
        response.raise_for_status()
        data = response.json()
        foods = data.get("foods", [])

        path = folder / f"{category_key}__q{term}_page{page:03d}.json"
        sha = save_raw(path, response.content)
        record_manifest(run_id, SOURCE, response.url, path, len(foods), sha)

        total += len(foods)
        pages = int(data.get("totalPages", 1))
        page += 1
        time.sleep(config.FDC_PAUSE)
    return total


def extract(session=None, run_id=None, max_pages=None):
    """Full extraction of every category. Return the run's raw folder."""
    session = session or make_session()
    run_id = run_id or new_run_id()
    key = api_key()
    folder = raw_folder(SOURCE, run_id)
    for category_key, queries in config.CATEGORIES.items():
        for term, query in enumerate(queries):
            n = fetch_category(session, category_key, query, folder, run_id,
                               max_pages or config.FDC_MAX_PAGES, key, term)
            log.info("%s: %s %r -> %d foods", SOURCE, category_key, query, n)
    return folder
