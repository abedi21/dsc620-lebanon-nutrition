"""Where does Search-a-licious keep the nutrient values of recently edited products?

    python probe_fields.py

Three requests, 6.5 s apart, nothing saved:
1. the newest Lebanese product in Search-a-licious, with ALL its fields;
2. an older Lebanese product in Search-a-licious (no sort), for comparison;
3. the same newest product read directly by barcode (product API, not search).
Prints every top-level field name, and the content of any field about nutrition.
"""
import json
import re
import time

import requests

from src import config
from src.extract.common import make_session
from src.extract.off_api import error_text

NUTRITION = re.compile(r"nutri|nutrition|sugar|salt|sodium|energy", re.I)


def short(value, limit=400):
    text = json.dumps(value, ensure_ascii=False)
    return text if len(text) <= limit else text[:limit] + "..."


def describe(title, product):
    print(f"\n=== {title}: code {product.get('code')}, last_modified_t {product.get('last_modified_t')}")
    print(f"all fields ({len(product)}): {sorted(product)}")
    for key in sorted(product):
        if NUTRITION.search(key):
            print(f"  {key}: {short(product[key])}")


def get(session, url, params):
    r = session.get(url, params=params, timeout=config.TIMEOUT_SECONDS)
    if r.status_code >= 400:
        raise RuntimeError(f"HTTP {r.status_code}: {error_text(r, 200)}")
    return r.json()


def main():
    session = make_session()
    session.mount("https://", requests.adapters.HTTPAdapter())   # no retries: see each answer
    q = {"q": 'countries:"en:lebanon"', "page_size": 1}
    try:
        newest = get(session, config.OFF_SAL_URL, {**q, "sort_by": "-last_modified_t"})["hits"][0]
        describe("Search-a-licious, newest", newest)
    except Exception as error:
        print("newest:", error)
        return
    time.sleep(config.OFF_SEARCH_PAUSE)
    try:
        older = get(session, config.OFF_SAL_URL, q)["hits"][0]
        describe("Search-a-licious, older", older)
    except Exception as error:
        print("older:", error)
    time.sleep(config.OFF_SEARCH_PAUSE)
    try:
        url = f"https://world.openfoodfacts.org/api/v2/product/{newest['code']}"
        body = get(session, url, {"fields": "code,last_modified_t,nutriments,nutrition_data,"
                                            "nutrition_data_per,no_nutrition_data,schema_version"})
        describe("Product API, same newest product", body.get("product", {}))
    except Exception as error:
        print("product read:", error)


if __name__ == "__main__":
    main()
