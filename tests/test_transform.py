"""Unit tests for barcodes, staging rules and the star schema. No network.

Each test writes small raw files in a temporary data/ folder, then runs the
real staging and load code against a temporary DuckDB file.
"""
import json
from datetime import date

import pandas as pd
import pytest

from src import config
from src.barcode import normalize_barcode
from src.load import warehouse
from src.transform import staging


@pytest.fixture(autouse=True)
def isolated_data(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "data" / "raw")
    monkeypatch.setattr(config, "STAGING_DIR", tmp_path / "data" / "staging")
    monkeypatch.setattr(config, "STATE_DIR", tmp_path / "data" / "state")
    monkeypatch.setattr(config, "WAREHOUSE", tmp_path / "data" / "warehouse" / "test.duckdb")


@pytest.mark.parametrize("raw, expected", [
    ("0032894010308", "0032894010308"),     # export: 13 digits
    ("32894010308", "0032894010308"),       # same product, leading zeros dropped
    ("032894010308", "0032894010308"),      # 12-digit UPC, as USDA writes it
    ("5776879015968.0", "5776879015968"),   # once read as a number
    ("05776879015968", "5776879015968"),    # 14 digits with a leading zero
    ("12345678901234", "12345678901234"),   # a real 14-digit GTIN stays 14
    (" 5281 ", "0000000005281"),
    ("ABC-12", "ABC-12"),                   # not digits: kept as written
    ("0000", None), ("", None), (None, None),
])
def test_normalize_barcode(raw, expected):
    assert normalize_barcode(raw) == expected


def write_json(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(body), encoding="utf-8")


def product(code, t, sugars=None, salt=None, sodium=None, cats="en:biscuits-and-cakes,en:biscuits",
            countries=("en:lebanon",), grade="d"):
    nutriments = {k: v for k, v in [("sugars_100g", sugars), ("salt_100g", salt),
                                    ("sodium_100g", sodium)] if v is not None}
    return {"code": code, "product_name": f"P{code}", "brands": "Brand",
            "categories_tags": cats.split(","), "countries_tags": list(countries),
            "nutriscore_grade": grade, "nutriments": nutriments, "last_modified_t": t}


def write_export(rows):
    """The Parquet that off_export.filter_countries writes, all columns as text."""
    config.STAGING_DIR.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(rows).reindex(columns=config.EXPORT_COLUMNS).astype("string")
    df.to_parquet(config.STAGING_DIR / "off_export_lb_fr.parquet", index=False)


def usda_food(fdc_id, gtin, category, sugars, sodium_mg):
    return {"fdcId": fdc_id, "gtinUpc": gtin, "description": "X", "brandOwner": "B",
            "foodCategory": category, "modifiedDate": "2026-10-01",
            "foodNutrients": [{"nutrientNumber": "269", "value": sugars},
                              {"nutrientNumber": "307", "value": sodium_mg}]}


@pytest.fixture
def built():
    """A small world: the same biscuit in the export (old) and the API (new),
    with two barcode spellings, plus edge cases for every rule."""
    write_export([
        {"code": "0032894010308", "product_name": "Old name", "brands": "Brand",
         "categories_tags": "en:snacks,en:biscuits-and-cakes,en:biscuits", "countries_tags": "en:lebanon,en:france",
         "sugars_100g": "30", "salt_100g": "0.5", "last_modified_t": "100"},
        {"code": "3017620422003", "product_name": "Spread", "categories_tags": "en:spreads,en:cocoa-and-its-products",
         "countries_tags": "en:france", "sugars_100g": "56.3", "salt_100g": "0.1",
         "last_modified_t": "100"},
        {"code": "", "product_name": "No barcode", "countries_tags": "en:france",
         "last_modified_t": "100"},
    ])
    write_json(config.RAW_DIR / "off_api" / "r1" / "lebanon_sal_page001.json", {"hits": [
        product("32894010308", 200, sugars=31, salt=0.5,                  # same product, newer
                countries=("en:lebanon", "en:france")),
        product("5281", 200, sugars=10, sodium=0.4, cats="en:salty-snacks"),  # salt from sodium
        product("5282", 200, sugars=120, salt=1),                          # impossible sugar
        product("5283", 200, sugars=5, salt=1, cats="en:waters"),          # not a mapped category
    ], "count": 4, "page_size": 100})
    write_json(config.RAW_DIR / "usda_fdc" / "r1" / "biscuits-and-cakes__q0_page001.json", {"foods": [
        usda_food(1, "032894010308", "Cookies & Biscuits", 30.0, 200.0),
        usda_food(2, "0000000000002", "Ice Cream & Frozen Yogurt", 20.0, 80.0),
    ]})
    con = staging.connect()
    counts = staging.build(con)
    return con, counts


def test_export_and_api_join_never_duplicates_a_product(built):
    con, _ = built
    dup = con.execute("""SELECT barcode, count(*) FROM staging.off_latest
                         GROUP BY barcode HAVING count(*) > 1""").fetchall()
    assert dup == []
    row = con.execute("""SELECT source, sugars_100g FROM staging.off_latest
                         WHERE barcode = '0032894010308'""").fetchone()
    assert row == ("api", "31")                                  # the newer edit wins


def test_rules_salt_from_sodium_and_quarantine_reasons(built):
    con, _ = built
    salt, derived = con.execute("""SELECT salt_100g, salt_from_sodium FROM staging.nutrition
                                   WHERE product_id = 'OFF:0000000005281'""").fetchone()
    assert salt == pytest.approx(1.0) and derived                # 0.4 g sodium x 2.5
    reasons = dict(con.execute("SELECT reason, count(*) FROM staging.quarantine GROUP BY 1").fetchall())
    assert reasons == {"sugar_out_of_range": 1, "usda_category_not_mapped": 1, "missing_barcode": 1}
    usda_salt = con.execute("SELECT salt_100g FROM staging.nutrition WHERE product_id = 'FDC:1'").fetchone()[0]
    assert usda_salt == pytest.approx(0.5)                       # 200 mg sodium -> 0.5 g salt


def test_star_schema_grain_markets_and_idempotent_reload(built):
    con, _ = built
    first = warehouse.load(con, date(2026, 11, 24))
    again = warehouse.load(con, date(2026, 11, 24))             # same day: replaced, not added
    assert first["fact_this_snapshot"] == again["fact_this_snapshot"]
    rows = con.execute("""SELECT product_key, market_key, category_key FROM mart.fact_nutrition
                          ORDER BY 1, 2""").fetchall()
    assert rows == [("FDC:1", "US", "biscuits-and-cakes"),
                    ("OFF:0000000005281", "LB", "salty-snacks"),
                    ("OFF:0032894010308", "FR", "biscuits-and-cakes"),     # one product, two markets
                    ("OFF:0032894010308", "LB", "biscuits-and-cakes"),
                    ("OFF:3017620422003", "FR", "chocolate-confectionery")]
    warehouse.load(con, date(2026, 11, 25))                      # a new day adds a snapshot
    assert con.execute("SELECT count(DISTINCT snapshot_date_key) FROM mart.fact_nutrition").fetchone()[0] == 2
    orphans = con.execute("""SELECT count(*) FROM mart.fact_nutrition f
                             LEFT JOIN mart.dim_product p USING (product_key)
                             WHERE p.product_key IS NULL""").fetchone()[0]
    assert orphans == 0


def test_mapping_table_is_well_formed():
    rows = config.load_mapping(config.MAPPING_FILE)
    assert len(rows) == 8
    assert len({r["category_key"] for r in rows}) == 8
    assert sorted(int(r["priority"]) for r in rows) == list(range(1, 9))
    for r in rows:
        assert all(tag.startswith("en:") for tag in r["off_tags"].split("|"))
        assert r["usda_queries"] and r["usda_food_categories"]


def test_category_priority_a_chocolate_biscuit_is_a_biscuit():
    write_json(config.RAW_DIR / "off_api" / "r1" / "lebanon_v2_page001.json", {"products": [
        product("6", 1, sugars=30, salt=0.4,
                cats="en:snacks,en:biscuits-and-cakes,en:chocolate-biscuits,en:cocoa-and-its-products")]})
    con = staging.connect()
    staging.build(con)
    assert con.execute("SELECT category_key FROM staging.nutrition").fetchall() == [("biscuits-and-cakes",)]


def test_api_pages_from_both_services_give_the_same_columns():
    write_json(config.RAW_DIR / "off_api" / "r1" / "lebanon_sal_page001.json", {"hits": [
        {"code": "5281", "product_name": {"main": "Labneh", "en": "Labneh"}, "brands": ["Taanayel"],
         "categories": ["en:dairies", "en:yogurts"], "countries": ["en:lebanon"],
         "nutriments": {"sugars_100g": 3.1}, "last_modified_t": 5}]})
    write_json(config.RAW_DIR / "off_api" / "r1" / "lebanon_v2_page001.json", {"products": [
        {"code": "5282", "product_name": "Pita", "brands": "Wooden Bakery",
         "categories": "Breads, Pita",                   # v2: free text, not tags
         "categories_tags": ["en:breads"], "countries_tags": ["en:lebanon"],
         "nutriments": {"salt_100g": 1.0}, "last_modified_t": 6}]})
    df = staging.read_api_pages().set_index("code_raw")
    assert df.loc["5281", ["product_name", "brands", "categories_tags", "countries_tags", "sugars_100g"]].tolist() \
        == ["Labneh", "Taanayel", "en:dairies,en:yogurts", "en:lebanon", "3.1"]
    assert df.loc["5282", ["categories_tags", "countries_tags", "salt_100g"]].tolist() \
        == ["en:breads", "en:lebanon", "1.0"]


def test_newer_record_without_values_does_not_erase_known_values():
    write_export([{"code": "5285000173397", "product_name": "Chili Rice Chips",
                   "categories_tags": "en:salty-snacks", "countries_tags": "en:lebanon",
                   "sugars_100g": "8.3", "salt_100g": "2.5", "nutriscore_grade": "d",
                   "last_modified_t": "100"}])
    write_json(config.RAW_DIR / "off_api" / "r1" / "lebanon_sal_page001.json", {"hits": [
        {"code": "5285000173397", "product_name": "Chili Rice Chips (new name)",
         "brands": ["xx:Ray Light Crisp"], "categories": ["en:salty-snacks"],
         "countries": ["en:lebanon"], "nutriscore_grade": "unknown", "last_modified_t": 200}]})
    con = staging.connect()
    staging.build(con)
    row = con.execute("""SELECT product_name, brands, sugars_100g, salt_100g, nutriscore_grade,
                                source, values_source FROM staging.off_latest""").fetchone()
    assert row == ("Chili Rice Chips (new name)", "Ray Light Crisp", "8.3", "2.5", "d", "api", "export")


def test_product_read_completes_a_search_record_of_the_same_edit():
    write_json(config.RAW_DIR / "off_api" / "r1" / "lebanon_sal_page001.json", {"hits": [
        {"code": "5285000173397", "countries": ["en:lebanon"], "last_modified_t": 200}]})
    write_json(config.RAW_DIR / "off_api" / "r1" / "products" / "5285000173397.json",
               {"code": "5285000173397", "status": 1, "product": {
                   "product_name": "Chili Rice Chips", "categories_tags": ["en:salty-snacks"],
                   "countries_tags": ["en:lebanon"], "last_modified_t": 200,
                   "nutriments": {"sugars_100g": 8.33, "salt_100g": 2.5}}})
    con = staging.connect()
    staging.build(con)
    assert con.execute("""SELECT source, categories_tags, sugars_100g FROM staging.off_latest""").fetchall() \
        == [("api_product", "en:salty-snacks", "8.33")]
    assert con.execute("SELECT category_key FROM staging.nutrition").fetchall() == [("salty-snacks",)]


def test_newer_record_without_categories_keeps_the_product_in_its_category():
    write_export([{"code": "3017620422003", "product_name": "Nutella", "categories_tags": "en:cocoa-and-its-products",
                   "countries_tags": "en:france", "sugars_100g": "56.3", "salt_100g": "0.1",
                   "last_modified_t": "100"}])
    write_json(config.RAW_DIR / "off_api" / "r1" / "france_sal_page001.json", {"hits": [
        {"code": "3017620422003", "product_name": "Nutella 400 g", "countries": ["en:france"],
         "last_modified_t": 300}]})                       # newer, but no categories, no values
    con = staging.connect()
    staging.build(con)
    assert con.execute("""SELECT product_name, category_key, sugars_100g FROM staging.nutrition""").fetchall() \
        == [("Nutella 400 g", "chocolate-confectionery", 56.3)]


def test_edit_time_zero_is_a_missing_date_not_1970():
    write_export([{"code": "5285000000001", "product_name": "Old record",
                   "categories_tags": "en:biscuits-and-cakes", "countries_tags": "en:lebanon",
                   "sugars_100g": "20", "salt_100g": "0.5", "last_modified_t": "0"}])
    con = staging.connect()
    staging.build(con)
    warehouse.load(con, date(2026, 11, 24))
    key = con.execute("""SELECT modified_date_key FROM mart.fact_nutrition
                         WHERE product_key = 'OFF:5285000000001'""").fetchone()[0]
    assert key is None                                            # placeholder -> NULL
    assert con.execute("SELECT count(*) FROM mart.dim_date WHERE year = 1970").fetchone()[0] == 0
