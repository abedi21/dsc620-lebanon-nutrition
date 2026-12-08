"""Source 2 (API): Open Food Facts search, one country at a time.

Two search services, tried in this order (config.OFF_BACKENDS):

- "sal": Search-a-licious, search.openfoodfacts.org. Lucene query
  countries:"en:lebanon", sorted by -last_modified_t (newest first). Its index
  names taxonomy fields without "_tags" (countries, categories); asking for
  countries_tags gets HTTP 400 "Search field 'countries_tags' not found".
- "v2": the classic /api/v2/search. Since mid-November 2026 it refuses
  anonymous requests when demand is high, so it is the fallback.

If both fail for a country, the run goes on: the export stays the fallback,
and the failure is logged in data/state/watermarks.json.

Incremental extraction. Results come newest first. The watermark is the newest
last_modified_t already pulled for each country. A run stops at the first page
that reaches back past (watermark - overlap). The overlap re-reads two days,
because edits keep arriving on recent products; staging keeps one row per
barcode, the most recent.

Both services: at most 10 searches a minute (we wait 6.5 s), an identifying
User-Agent with our e-mail, retries with back-off (see common.make_session),
and every page saved untouched as <country>_<service>_page<NNN>.json.

Nutrient values. Search-a-licious has none (checked 24 Nov 2026: its records
have no "nutriments" field). So for the countries in OFF_ENRICH_COUNTRIES, every
product that came back without values is read by barcode from the product API
(100 reads a minute; we wait 0.7 s), at most OFF_PRODUCT_READS_MAX per run,
newest first. A product the export already holds at the same or a later
last_modified_t is not read: the export has its values. The others wait in a queue saved in watermarks.json
("off_api_pending") and are read by the next runs. Each answer is saved
untouched as products/<barcode>.json. Until a product is read, staging takes its
values from the export.
"""
import logging
import math
import time

import pyarrow.parquet as pq
import requests

from src import config
from src.barcode import normalize_barcode
from src.extract.common import (load_state, make_session, new_run_id, raw_folder,
                                record_manifest, save_raw, save_state, utc_now_iso)

log = logging.getLogger("extract.off_api")
SOURCE = "off_api"


def total_pages(body: dict) -> int:
    """Number of pages, from `count` and `page_size`.

    v2: `page_count` is the products on this page, not the pages, so we never use it there.
    Search-a-licious: `page_count` is the number of pages, used when `count` is missing.
    """
    size = int(body.get("page_size") or config.OFF_PAGE_SIZE)
    if body.get("count") is not None:
        count = int(body["count"])
        return math.ceil(count / size) if count else 0
    return int(body.get("page_count") or 0)


def products_of(body: dict) -> list:
    """The products of one answer, whichever service answered."""
    if isinstance(body.get("hits"), list):       # Search-a-licious
        return body["hits"]
    if isinstance(body.get("products"), list):   # v2 search
        return body["products"]
    if isinstance(body.get("product"), dict):    # product API: one product
        return [{"code": body.get("code"), **body["product"]}]
    if body.get("status") == 0:                  # product API: not found
        return []
    raise ValueError(f"unexpected answer, keys: {sorted(body)[:10]}")


NUTRIENT_KEYS = ("sugars_100g", "salt_100g", "sodium_100g", "energy-kcal_100g")


def has_values(product: dict) -> bool:
    nutriments = product.get("nutriments") or {}
    return any(nutriments.get(key) is not None for key in NUTRIENT_KEYS)


def error_text(response, limit=300) -> str:
    """The reason a service gives for refusing a request, short enough for a log line."""
    try:
        body = response.json()
        errors = body.get("errors") or body.get("detail") or body
        return str(errors)[:limit]
    except ValueError:
        return " ".join(response.content.decode("utf-8", "replace").split())[:limit]


def request_page(session, backend, tag, page):
    """One search request. Returns (response, parsed body); raises on any failure."""
    if backend == "sal":
        url = config.OFF_SAL_URL
        params = {"q": f'{config.OFF_SAL_COUNTRY_FIELD}:"{tag}"', "sort_by": "-last_modified_t",
                  "fields": ",".join(config.OFF_SAL_FIELDS),
                  "page_size": config.OFF_PAGE_SIZE, "page": page}
    elif backend == "v2":
        url = config.OFF_SEARCH_URL
        params = {"countries_tags_en": tag.split(":", 1)[1],
                  "fields": ",".join(config.OFF_FIELDS), "sort_by": "last_modified_t",
                  "page_size": config.OFF_PAGE_SIZE, "page": page}
    else:
        raise ValueError(f"unknown backend {backend}")
    response = session.get(url, params=params, timeout=config.TIMEOUT_SECONDS)
    if response.status_code >= 400:               # keep the service's own explanation
        raise RuntimeError(f"{backend} HTTP {response.status_code}: {error_text(response)}")
    body = response.json()                        # an HTML "high demand" page fails here
    if body.get("errors"):
        raise RuntimeError(f"{backend} error: {body['errors']}")
    products_of(body)                             # fails if the shape is wrong
    return response, body


def fetch_country(session, country, tag, watermark, folder, run_id, max_pages, backend,
                  missing=None):
    """Pull one country's pages from one backend. Return (records, newest last_modified_t).

    If `missing` is a dict, the barcodes that came back without nutrient values are
    added to it, with their last_modified_t."""
    stop_before = watermark - config.OFF_OVERLAP_SECONDS if watermark else None
    newest, total, page, pages = watermark or 0, 0, 1, 1
    while page <= min(pages, max_pages):
        response, body = request_page(session, backend, tag, page)
        products = products_of(body)

        path = folder / f"{country}_{backend}_page{page:03d}.json"
        sha = save_raw(path, response.content)
        record_manifest(run_id, SOURCE, response.url, path, len(products), sha)

        total += len(products)
        if missing is not None:
            missing.update({str(p["code"]): int(p.get("last_modified_t") or 0)
                            for p in products if p.get("code") and not has_values(p)})
        stamps = [int(p.get("last_modified_t") or 0) for p in products]
        if stamps:
            newest = max(newest, max(stamps))
        pages = total_pages(body)
        page += 1
        if stop_before and stamps and min(stamps) < stop_before:
            break                      # this page already reaches products we have
        if page <= min(pages, max_pages):
            time.sleep(config.OFF_SEARCH_PAUSE)
    return total, newest


def fetch_with_fallback(session, country, tag, watermark, folder, run_id, max_pages, backends,
                        missing=None):
    """Try each backend in turn. Return (backend used, records, newest) or (None, 0, watermark)."""
    for backend in backends:
        try:
            found = {}
            n, newest = fetch_country(session, country, tag, watermark, folder, run_id,
                                      max_pages, backend, found)
            if missing is not None:
                missing.update(found)
            return backend, n, newest
        except (requests.RequestException, ValueError, RuntimeError) as error:
            log.warning("%s: %s via %s failed: %s", SOURCE, country, backend, error)
            time.sleep(config.OFF_SEARCH_PAUSE)
    log.error("%s: every search service failed for %s; the export stays the fallback",
              SOURCE, country)
    return None, 0, watermark


def covered_by_export(queue: dict) -> set:
    """Queued barcodes the export already holds at least as recent as the search saw them.

    Reading those by barcode would bring nothing new: their values come from the
    export. Only products edited after the export was built need a read."""
    parquet = config.STAGING_DIR / "off_export_lb_fr.parquet"
    if not queue or not parquet.exists():
        return set()
    table = pq.read_table(parquet, columns=["code", "last_modified_t"]).to_pydict()
    in_export = {}
    for code, stamp in zip(table["code"], table["last_modified_t"]):
        try:
            in_export[normalize_barcode(code)] = int(float(stamp))
        except (TypeError, ValueError):
            continue
    return {code for code, seen in queue.items()
            if in_export.get(normalize_barcode(code), -1) >= seen}


def read_products(session, queue: dict, folder, run_id, max_reads) -> tuple[set, set]:
    """Read products by barcode, newest first, at most max_reads.

    Return (read, gone): barcodes read, and barcodes the API no longer knows.
    Stops early on an error the retries could not fix; what is left stays queued."""
    read, gone = set(), set()
    out = folder / "products"
    out.mkdir(parents=True, exist_ok=True)
    for code in sorted(queue, key=queue.get, reverse=True)[:max_reads]:
        url = config.OFF_PRODUCT_URL.format(code=code)
        try:
            response = session.get(url, params={"fields": ",".join(config.OFF_FIELDS)},
                                   timeout=config.TIMEOUT_SECONDS)
            if response.status_code == 404:
                gone.add(code)
                continue
            if response.status_code >= 400:
                raise RuntimeError(f"HTTP {response.status_code}: {error_text(response)}")
            products = products_of(response.json())
        except (requests.RequestException, ValueError, RuntimeError) as error:
            log.warning("%s: product reads stopped at %s: %s", SOURCE, code, error)
            break
        path = out / f"{code}.json"
        record_manifest(run_id, SOURCE, response.url, path, len(products),
                        save_raw(path, response.content))
        (read if products else gone).add(code)
        time.sleep(config.OFF_PRODUCT_PAUSE)
    return read, gone


def extract(session=None, run_id=None, max_pages=None, full=False, backends=None,
            max_reads=None, keep_state=True):
    """Incremental pull for every country, then product reads for missing values.
    full=True ignores the watermarks (the queue of product reads is kept).
    keep_state=False saves nothing in watermarks.json: for proof.py, whose one-page
    pulls must not make the pipeline believe a country is already pulled."""
    session = session or make_session()
    run_id = run_id or new_run_id()
    state = load_state()
    marks = {} if full else state.get(SOURCE, {})
    pending = state.get(SOURCE + "_pending", {})
    status = {}
    order = list(backends or config.OFF_BACKENDS)
    folder = raw_folder(SOURCE, run_id)
    for i, (country, tag) in enumerate(config.COUNTRIES.items()):
        if i:
            time.sleep(config.OFF_SEARCH_PAUSE)
        missing = {} if country in config.OFF_ENRICH_COUNTRIES else None
        backend, n, newest = fetch_with_fallback(
            session, country, tag, marks.get(country), folder, run_id,
            max_pages or config.OFF_MAX_PAGES[country], order, missing)
        if backend:                    # the next country starts with the service that worked
            order.remove(backend)
            order.insert(0, backend)
        log.info("%s: %s -> %d products via %s, watermark %s", SOURCE, country, n, backend, newest)
        if newest:
            marks[country] = newest
        if missing:
            pending.setdefault(country, {}).update(missing)
        status[country] = {"backend": backend, "records": n, "at": utc_now_iso()}

    budget = config.OFF_PRODUCT_READS_MAX if max_reads is None else max_reads
    for country in config.OFF_ENRICH_COUNTRIES:
        queue = pending.get(country, {})
        covered = covered_by_export(queue)
        for code in covered:
            queue.pop(code)
        if covered:
            log.info("%s: %s -> %d queued products already up to date in the export",
                     SOURCE, country, len(covered))
        if not queue or budget <= 0:
            continue
        read, gone = read_products(session, queue, folder, run_id, budget)
        for code in read | gone:
            queue.pop(code, None)
        budget -= len(read) + len(gone)
        status[country].update({"product_reads": len(read), "not_found": len(gone),
                                "still_queued": len(queue)})
        log.info("%s: %s -> %d products read by barcode, %d not found, %d still queued",
                 SOURCE, country, len(read), len(gone), len(queue))

    if keep_state:
        # The new watermarks wait under off_api_next: run_pipeline moves them to
        # off_api with commit_watermarks() only after the load succeeds. If staging
        # or the load fails, the next run asks again from the old watermarks.
        state[SOURCE + "_next"] = marks
        state[SOURCE + "_pending"] = pending
        state[SOURCE + "_last_run"] = status
        save_state(state)
    return folder


def commit_watermarks() -> dict:
    """After a successful load: the watermarks of this run become the ones the next run uses."""
    state = load_state()
    marks = state.pop(SOURCE + "_next", None)
    if marks is None:
        return {"countries": 0}
    state[SOURCE] = marks
    save_state(state)
    log.info("%s: watermarks committed after the load: %s", SOURCE, marks)
    return {"countries": len(marks)}
