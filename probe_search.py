"""Diagnose the Open Food Facts search services before a full run.

    python probe_search.py

Sends our Lebanon search in a few variants and prints each answer: HTTP status,
number of products, whether they carry nutrient values, and the service's error
message if it refused. Then prints one product from the first variant that
worked, so we can check its fields. Nothing is saved. About 30 seconds: we wait
6.5 s between searches (10 a minute at most).

History: on 24 November 2026 Search-a-licious refused countries_tags ("Search
field 'countries_tags' not found in index config"); the field is "countries".
"""
import json
import time

import requests

from src import config
from src.extract.common import make_session
from src.extract.off_api import error_text, products_of

SAL_FIELDS = ",".join(config.OFF_SAL_FIELDS)
VARIANTS = [
    ("sal: our request", config.OFF_SAL_URL,
     {"q": 'countries:"en:lebanon"', "sort_by": "-last_modified_t", "fields": SAL_FIELDS,
      "page_size": 100}),
    ("sal: without sort_by", config.OFF_SAL_URL,
     {"q": 'countries:"en:lebanon"', "fields": SAL_FIELDS, "page_size": 100}),
    ("sal: without fields", config.OFF_SAL_URL,
     {"q": 'countries:"en:lebanon"', "sort_by": "-last_modified_t", "page_size": 100}),
    ("v2: our request", config.OFF_SEARCH_URL,
     {"countries_tags_en": "lebanon", "sort_by": "last_modified_t",
      "fields": ",".join(config.OFF_FIELDS), "page_size": 100}),
]


def short(value, limit=120):
    text = json.dumps(value, ensure_ascii=False)
    return text if len(text) <= limit else text[:limit] + "..."


def main():
    session = make_session()
    session.mount("https://", requests.adapters.HTTPAdapter())   # no retries: see each answer
    sample = None
    for i, (name, url, params) in enumerate(VARIANTS):
        if i:
            time.sleep(config.OFF_SEARCH_PAUSE)
        try:
            r = session.get(url, params=params, timeout=config.TIMEOUT_SECONDS)
        except Exception as error:
            print(f"{name:22s} -> no answer: {error}")
            continue
        if r.status_code >= 400:
            print(f"{name:22s} -> HTTP {r.status_code}: {error_text(r, 200)}")
            continue
        try:
            body = r.json()
            items = products_of(body)
        except ValueError:
            print(f"{name:22s} -> HTTP {r.status_code}, unexpected answer: {error_text(r, 200)}")
            continue
        with_values = sum(1 for p in items
                          if (p.get("nutriments") or {}).get("sugars_100g") is not None)
        stamps = [p.get("last_modified_t") for p in items[:3]]
        print(f"{name:22s} -> HTTP {r.status_code}, {len(items)} products, count={body.get('count')}, "
              f"page_count={body.get('page_count')}, with sugars_100g: {with_values}, "
              f"first last_modified_t: {stamps}")
        if sample is None and items:
            sample = (name, items[0])

    if sample:
        name, p = sample
        n = p.get("nutriments") or {}
        print(f"\nOne product from '{name}':")
        for key in ["code", "product_name", "brands", "countries", "countries_tags",
                    "categories", "categories_tags", "nutriscore_grade", "nova_group",
                    "last_modified_t"]:
            if key in p:
                print(f"  {key:17s} {short(p[key])}")
        print(f"  nutriments keys  {short(sorted(k for k in n if k.endswith('_100g'))[:15])}")
        print(f"  sugars/salt/sodium per 100 g: {n.get('sugars_100g')} / {n.get('salt_100g')} / "
              f"{n.get('sodium_100g')}")


if __name__ == "__main__":
    main()
