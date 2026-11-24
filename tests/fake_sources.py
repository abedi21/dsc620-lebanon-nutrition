"""A small fake version of the three sources, for the end-to-end test (no network).

Every mapped category gets Lebanese and French products in the export, a few
Lebanese products come only through Search-a-licious + product reads, and every
category gets USDA foods in an accepted USDA category, plus one food outside the
mapping and one product with an impossible value, so every rule has work to do.
"""
import gzip
import json
import random

from src import config


class Response:
    def __init__(self, body, status=200, url="https://fake.test", headers=None):
        self.content = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.status_code, self.url, self.headers = status, url, headers or {}
        import io
        self.raw = io.BytesIO(self.content)

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def iter_content(self, chunk_size=1):
        yield self.content

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def export_rows(seed=7):
    rng = random.Random(seed)
    columns = ["code", "product_name", "brands", "categories_tags", "countries_tags",
               "nutriscore_grade", "energy-kcal_100g", "sugars_100g", "salt_100g",
               "sodium_100g", "last_modified_t"]
    rows, code = [columns], 3000000000000
    for row in config.load_mapping():
        tag = row["off_tags"].split("|")[0]
        for country, count in [("en:lebanon", 4), ("en:france", 6)]:
            for _ in range(count):
                code += 1
                rows.append([str(code), f"{row['label']} {code}", "Brand", f"en:foods,{tag}", country,
                             rng.choice("abcde"), "350", f"{rng.uniform(0, 40):.1f}",
                             f"{rng.uniform(0, 2):.2f}", "", "1790000000"])
    rows.append(["3999999999999", "Impossible", "X", "en:biscuits-and-cakes", "en:france",
                 "e", "400", "150", "1", "", "1790000000"])                    # sugar > 100 g
    rows.append(["4000000000001", "German only", "X", "en:biscuits-and-cakes", "en:germany",
                 "c", "400", "10", "1", "", "1790000000"])                     # not our markets
    text = "\n".join("\t".join(r) for r in rows) + "\n"
    return gzip.compress(text.encode())


class FakeSources:
    """Answers like the real services, routed by URL."""

    def __init__(self):
        self.export = export_rows()
        self.calls = []

    def get(self, url, params=None, headers=None, stream=False, timeout=None):
        self.calls.append(url)
        if url.endswith(".csv.gz"):
            return Response(self.export, headers={"ETag": '"fake-1"'})
        if "search.openfoodfacts.org" in url:
            country = params["q"].split('"')[1]
            hits = [{"code": f"52800000000{i}", "countries": [country], "last_modified_t": 1795000000 + i}
                    for i in range(2)] if country == "en:lebanon" else []
            return Response({"hits": hits, "count": len(hits), "page_size": 100}, url=url)
        if "/api/v2/product/" in url:
            code = url.rsplit("/", 1)[1]
            return Response({"code": code, "status": 1, "product": {
                "product_name": "Labneh", "brands": "Taanayel", "countries_tags": ["en:lebanon"],
                "categories_tags": ["en:dairies", "en:fermented-milk-products"], "nutriscore_grade": "b",
                "nutriments": {"sugars_100g": 3.5, "salt_100g": 0.6}, "last_modified_t": 1795000000}}, url=url)
        raise AssertionError(f"unexpected GET {url}")

    def post(self, url, params=None, json=None, headers=None, timeout=None):
        self.calls.append(url)
        key = next(k for k, terms in config.CATEGORIES.items() if json["query"] in terms)
        row = next(r for r in config.load_mapping() if r["category_key"] == key)
        accepted = row["usda_food_categories"].split("|")[0]
        foods = [{"fdcId": abs(hash((json["query"], i))) % 10**8, "gtinUpc": f"0{i:011d}",
                  "description": json["query"].upper(), "brandOwner": "US Brand",
                  "foodCategory": accepted if i else "Ice Cream & Frozen Yogurt",
                  "foodNutrients": [{"nutrientNumber": "269", "value": 5.0 + i},
                                    {"nutrientNumber": "307", "value": 100.0 + 10 * i}]}
                 for i in range(4)]
        return Response({"totalPages": 1, "foods": foods}, url=url)
