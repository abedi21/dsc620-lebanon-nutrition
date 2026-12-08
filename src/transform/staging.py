"""Staging: raw files -> clean tables in the DuckDB warehouse (schema `staging`).

Nothing here touches data/raw/: staging is rebuilt from it on every run.

Tables, in order:
  staging.off_all        every Open Food Facts row: export (Parquet) + API pages
  staging.off_latest     one row per normalized barcode, the most recent edit
  staging.usda           USDA foods of the latest USDA run, one row per fdc_id
  staging.nutrition      export/API and USDA in one shape, one row per product and market,
                         rules applied, ready for the star schema
  staging.quarantine     rows set aside, each with its reason
"""
import json
import logging
import re

import duckdb
import pandas as pd

from src import config
from src.barcode import normalize_barcode
from src.extract.off_api import products_of

log = logging.getLogger("transform.staging")

OFF_COLUMNS = ["code_raw", "product_name", "brands", "categories_tags", "countries_tags",
               "nutriscore_grade", "nova_group", "energy_kcal_100g", "sugars_100g",
               "salt_100g", "sodium_100g", "last_modified_t", "source", "source_file"]
USDA_COLUMNS = ["fdc_id", "gtin_raw", "description", "brand_owner", "food_category",
                "query_category", "sugars_g", "sodium_mg", "energy_kcal", "modified_date",
                "source_file"]


def text_of(value):
    """Product names and brands come as text, lists or {lang: text} objects."""
    if value is None:
        return None
    if isinstance(value, dict):
        return value.get("main") or next((v for v in value.values() if v), None)
    if isinstance(value, list):                  # Search-a-licious: ["xx:Ray Light Crisp"]
        return ", ".join(re.sub(r"^[a-z]{2}:", "", str(v)) for v in value if v) or None
    return str(value)


def tags_of(value):
    """Tags as one comma-separated string, as in the export."""
    if isinstance(value, list):
        return ",".join(str(v) for v in value)
    return value


def taxonomy(value):
    """Search-a-licious taxonomy fields are lists of tags ("en:lebanon"). In v2,
    "categories" is free text instead, so a plain string is not used as tags."""
    return value if isinstance(value, list) else None


def as_text(value):
    return None if value is None or value == "" else str(value)


def read_api_pages() -> pd.DataFrame:
    """Every API page ever saved (incremental runs add pages; staging dedupes)."""
    rows = []
    for path in sorted((config.RAW_DIR / "off_api").rglob("*.json")):
        body = json.loads(path.read_text(encoding="utf-8"))
        source = "api_product" if path.parent.name == "products" else "api"
        for p in products_of(body):
            n = p.get("nutriments") or {}
            rows.append({
                "code_raw": as_text(p.get("code")),
                "product_name": text_of(p.get("product_name")),
                "brands": text_of(p.get("brands")),
                # v2 sends categories_tags; Search-a-licious sends the same tags as "categories"
                "categories_tags": tags_of(p.get("categories_tags") or taxonomy(p.get("categories"))),
                "countries_tags": tags_of(p.get("countries_tags") or taxonomy(p.get("countries"))),
                "nutriscore_grade": as_text(p.get("nutriscore_grade")),
                "nova_group": as_text(p.get("nova_group")),
                "energy_kcal_100g": as_text(n.get("energy-kcal_100g")),
                "sugars_100g": as_text(n.get("sugars_100g")),
                "salt_100g": as_text(n.get("salt_100g")),
                "sodium_100g": as_text(n.get("sodium_100g")),
                "last_modified_t": as_text(p.get("last_modified_t")),
                "source": source,
                "source_file": str(path.relative_to(config.ROOT)),
            })
    return pd.DataFrame(rows, columns=OFF_COLUMNS, dtype=object)


def latest_run_folder(source):
    base = config.RAW_DIR / source
    folders = sorted(p for p in base.glob("*") if p.is_dir() and any(p.glob("*.json")))
    return folders[-1] if folders else None


def read_usda_pages() -> pd.DataFrame:
    """USDA is extracted in full on every run: only the latest run is staged."""
    rows, folder = [], latest_run_folder("usda_fdc")
    for path in sorted(folder.glob("*.json")) if folder else []:
        query_category = path.stem.split("__")[0].split("_page")[0]   # breads__q0_page001
        for food in json.loads(path.read_text(encoding="utf-8")).get("foods", []):
            by_number = {str(n.get("nutrientNumber")): n.get("value")
                         for n in food.get("foodNutrients", [])}
            rows.append({
                "fdc_id": as_text(food.get("fdcId")),
                "gtin_raw": as_text(food.get("gtinUpc")),
                "description": food.get("description"),
                "brand_owner": food.get("brandOwner") or food.get("brandName"),
                "food_category": food.get("foodCategory"),
                "query_category": query_category,
                "sugars_g": as_text(by_number.get("269")),     # Sugars, total (g)
                "sodium_mg": as_text(by_number.get("307")),    # Sodium (mg)
                "energy_kcal": as_text(by_number.get("208")),  # Energy (kcal)
                "modified_date": food.get("modifiedDate") or food.get("publishedDate"),
                "source_file": str(path.relative_to(config.ROOT)),
            })
    return pd.DataFrame(rows, columns=USDA_COLUMNS, dtype=object)


def connect(path=None):
    path = path or config.WAREHOUSE
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.create_function("normalize_barcode", normalize_barcode, ["VARCHAR"], "VARCHAR",
                        null_handling="special")
    return con


def build(con) -> dict:
    """Rebuild every staging table. Return row counts."""
    con.execute("CREATE SCHEMA IF NOT EXISTS staging")

    mapping = pd.DataFrame(config.load_mapping())
    con.register("mapping_df", mapping)
    con.execute("""CREATE OR REPLACE TABLE staging.category_mapping AS
                   SELECT CAST(priority AS INTEGER) AS priority, category_key, label, off_tags,
                          usda_queries, usda_food_categories, notes FROM mapping_df""")

    # --- Open Food Facts: export (Parquet written by off_export) + API pages
    api = read_api_pages()
    con.register("api_df", api)
    parquet = config.STAGING_DIR / "off_export_lb_fr.parquet"
    export_sql = f"""
        SELECT code AS code_raw, product_name, brands, categories_tags, countries_tags,
               nutriscore_grade, nova_group, "energy-kcal_100g" AS energy_kcal_100g,
               sugars_100g, salt_100g, sodium_100g, last_modified_t,
               'export' AS source, '{parquet.relative_to(config.ROOT).as_posix()}' AS source_file
        FROM read_parquet('{parquet.as_posix()}')""" if parquet.exists() else \
        "SELECT * FROM api_df WHERE false"
    con.execute(f"""
        CREATE OR REPLACE TABLE staging.off_all AS
        SELECT normalize_barcode(code_raw) AS barcode, *,
               -- 0 (1 January 1970) is a placeholder for "not recorded", not a date: NULL
               CASE WHEN TRY_CAST(last_modified_t AS BIGINT) > 0
                    THEN TRY_CAST(last_modified_t AS BIGINT) END AS modified_t,
               -- on equal last_modified_t: a product read (complete) beats a search page,
               -- which beats the export
               CASE source WHEN 'api_product' THEN 0 WHEN 'api' THEN 1 ELSE 2 END AS source_rank
        FROM (SELECT * FROM api_df UNION ALL BY NAME {export_sql})""")

    # One row per barcode, merged from every record of it (export, search pages, product reads):
    # - each descriptive field (name, brand, categories, countries, NOVA) takes its most recent
    #   non-empty value: Search-a-licious records often lack categories, and an empty field in
    #   a newer record must not erase a known one;
    # - the nutrient values all come together from the most recent record that has any, so
    #   values from two different edits are never mixed;
    # - "most recent" = highest last_modified_t; on a tie a product read beats a search page,
    #   which beats the export (order_key below).
    con.execute("""
        CREATE OR REPLACE TABLE staging.off_latest AS
        WITH ranked AS (
            SELECT *,
                   coalesce(modified_t, 0) * 10 + (2 - source_rank) AS order_key,
                   sugars_100g IS NOT NULL OR salt_100g IS NOT NULL
                     OR sodium_100g IS NOT NULL OR energy_kcal_100g IS NOT NULL AS has_values
            FROM staging.off_all WHERE barcode IS NOT NULL
        ),
        fields AS (
            SELECT barcode,
                   arg_max(code_raw, order_key) AS code_raw,
                   arg_max(source, order_key) AS source,
                   arg_max(source_file, order_key) AS source_file,
                   max(modified_t) AS modified_t,
                   arg_max(product_name, order_key) FILTER (WHERE product_name IS NOT NULL) AS product_name,
                   arg_max(brands, order_key) FILTER (WHERE brands IS NOT NULL) AS brands,
                   arg_max(categories_tags, order_key)
                       FILTER (WHERE categories_tags IS NOT NULL AND categories_tags <> '') AS categories_tags,
                   arg_max(countries_tags, order_key)
                       FILTER (WHERE countries_tags IS NOT NULL AND countries_tags <> '') AS countries_tags,
                   arg_max(nova_group, order_key) FILTER (WHERE nova_group IS NOT NULL) AS nova_group,
                   arg_max(nutriscore_grade, order_key)
                       FILTER (WHERE lower(nutriscore_grade) IN ('a','b','c','d','e')) AS nutriscore_grade
            FROM ranked GROUP BY barcode
        ),
        latest_values AS (
            SELECT barcode, sugars_100g, salt_100g, sodium_100g, energy_kcal_100g,
                   source AS values_source, modified_t AS values_modified_t
            FROM ranked WHERE has_values
            QUALIFY row_number() OVER (PARTITION BY barcode ORDER BY order_key DESC) = 1
        )
        SELECT f.*, v.sugars_100g, v.salt_100g, v.sodium_100g, v.energy_kcal_100g,
               v.values_source, v.values_modified_t
        FROM fields f LEFT JOIN latest_values v USING (barcode)""")

    # --- USDA: one row per fdc_id (a food can come back for two queries: keep the first by priority)
    con.register("usda_df", read_usda_pages())
    con.execute("""
        CREATE OR REPLACE TABLE staging.usda AS
        SELECT u.*, normalize_barcode(u.gtin_raw) AS barcode
        FROM usda_df u JOIN staging.category_mapping m ON m.category_key = u.query_category
        QUALIFY row_number() OVER (PARTITION BY fdc_id ORDER BY m.priority) = 1""")

    # --- One shape for both sources, one row per product and market
    markets = " UNION ALL ".join(
        f"SELECT '{tag}' AS tag, '{code}' AS market_code" for tag, code in config.MARKETS.items())
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE unified AS
        WITH off_category AS (            -- first mapped tag by priority
            SELECT o.barcode, m.category_key
            FROM staging.off_latest o
            JOIN staging.category_mapping m
              ON list_has_any(string_split(o.categories_tags, ','), string_split(m.off_tags, '|'))
            QUALIFY row_number() OVER (PARTITION BY o.barcode ORDER BY m.priority) = 1
        )
        SELECT 'OFF:' || o.barcode AS product_id, o.barcode, o.product_name,
               trim(split_part(o.brands, ',', 1)) AS brand, 'open_food_facts' AS source_system,
               mk.market_code, c.category_key,
               TRY_CAST(o.sugars_100g AS DOUBLE) AS sugars_100g,
               TRY_CAST(o.salt_100g AS DOUBLE) AS salt_reported,
               TRY_CAST(o.sodium_100g AS DOUBLE) AS sodium_g,
               TRY_CAST(o.energy_kcal_100g AS DOUBLE) AS energy_kcal_100g,
               lower(o.nutriscore_grade) AS nutriscore_raw,
               TRY_CAST(o.nova_group AS INTEGER) AS nova_group,
               CAST(to_timestamp(o.modified_t) AS DATE) AS last_modified_date,
               o.source_file
        FROM staging.off_latest o
        JOIN ({markets}) mk ON list_contains(string_split(o.countries_tags, ','), mk.tag)
        LEFT JOIN off_category c ON c.barcode = o.barcode
        UNION ALL BY NAME
        SELECT 'FDC:' || u.fdc_id AS product_id, u.barcode, u.description AS product_name,
               u.brand_owner AS brand, 'usda_fdc' AS source_system, 'US' AS market_code,
               CASE WHEN list_contains(string_split(m.usda_food_categories, '|'), u.food_category)
                    THEN m.category_key END AS category_key,
               TRY_CAST(u.sugars_g AS DOUBLE) AS sugars_100g,
               NULL::DOUBLE AS salt_reported,
               TRY_CAST(u.sodium_mg AS DOUBLE) / 1000 AS sodium_g,
               TRY_CAST(u.energy_kcal AS DOUBLE) AS energy_kcal_100g,
               NULL AS nutriscore_raw, NULL::INTEGER AS nova_group,
               TRY_CAST(u.modified_date AS DATE) AS last_modified_date, u.source_file
        FROM staging.usda u JOIN staging.category_mapping m ON m.category_key = u.query_category
    """)

    # --- Rules: salt from sodium; Nutri-Score a-e only; impossible values set aside with a reason
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE ruled AS
        SELECT *,
               coalesce(salt_reported, sodium_g * {config.SALT_PER_SODIUM}) AS salt_100g,
               salt_reported IS NULL AND sodium_g IS NOT NULL AS salt_from_sodium,
               CASE WHEN nutriscore_raw IN ('a','b','c','d','e') THEN nutriscore_raw END AS nutriscore_grade,
               CASE
                 WHEN source_system = 'usda_fdc' AND category_key IS NULL THEN 'usda_category_not_mapped'
                 WHEN sugars_100g < 0 OR sugars_100g > {config.NUTRIENT_MAX_G} THEN 'sugar_out_of_range'
                 WHEN coalesce(salt_reported, sodium_g * {config.SALT_PER_SODIUM}) < 0
                   OR coalesce(salt_reported, sodium_g * {config.SALT_PER_SODIUM}) > {config.NUTRIENT_MAX_G}
                   THEN 'salt_out_of_range'
                 WHEN sugars_100g + coalesce(salt_reported, sodium_g * {config.SALT_PER_SODIUM})
                      > {config.NUTRIENT_MAX_G} THEN 'sugar_plus_salt_above_100g'
                 WHEN energy_kcal_100g < 0 OR energy_kcal_100g > {config.ENERGY_MAX_KCAL}
                   THEN 'energy_out_of_range'
               END AS quarantine_reason
        FROM unified""")

    con.execute("""
        CREATE OR REPLACE TABLE staging.quarantine AS
        SELECT current_date AS found_on, quarantine_reason AS reason, product_id, market_code,
               category_key, sugars_100g, salt_100g, energy_kcal_100g, source_file
        FROM ruled WHERE quarantine_reason IS NOT NULL
        UNION ALL
        SELECT current_date, 'missing_barcode', NULL, NULL, NULL,
               TRY_CAST(sugars_100g AS DOUBLE), TRY_CAST(salt_100g AS DOUBLE),
               TRY_CAST(energy_kcal_100g AS DOUBLE), source_file
        FROM staging.off_all WHERE barcode IS NULL""")

    con.execute("""
        CREATE OR REPLACE TABLE staging.nutrition AS
        SELECT product_id, barcode, product_name, brand, source_system, market_code, category_key,
               sugars_100g, salt_100g, salt_from_sodium, energy_kcal_100g, nutriscore_grade,
               nova_group, last_modified_date, source_file
        FROM ruled WHERE quarantine_reason IS NULL""")

    build_row_counts(con)
    counts = {t: con.execute(f"SELECT count(*) FROM staging.{t}").fetchone()[0]
              for t in ["off_all", "off_latest", "usda", "nutrition", "quarantine"]}
    log.info("staging: %s", counts)
    return counts


def export_rows_read():
    """Rows of the export file, as the chunked read counted them (data/raw/manifest.csv)."""
    manifest = config.RAW_DIR / "manifest.csv"
    if not manifest.exists():
        return None
    rows = pd.read_csv(manifest, dtype=str)
    export = rows[rows["source"] == "off_export"]
    return int(export["records"].iloc[-1]) if len(export) else None


def build_row_counts(con):
    """staging.row_counts: where every row went, from the sources to the fact table.

    Read top to bottom, each line explains the next; the data test row_counts_add_up
    checks the sums (nothing lost, nothing counted twice)."""
    q = lambda sql: con.execute(sql).fetchall()[0][0]                   # noqa: E731
    lines = [
        ("export rows read", export_rows_read(), "every country, read in chunks of 100,000"),
        ("export rows kept", q("SELECT count(*) FROM staging.off_all WHERE source = 'export'"),
         "sold in Lebanon or France"),
        ("API search records", q("SELECT count(*) FROM staging.off_all WHERE source = 'api'"),
         "every search page saved, all runs"),
        ("API product reads", q("SELECT count(*) FROM staging.off_all WHERE source = 'api_product'"),
         "products read by barcode, all runs"),
        ("Open Food Facts records", q("SELECT count(*) FROM staging.off_all"), "export + API"),
        ("  without a barcode", q("SELECT count(*) FROM staging.off_all WHERE barcode IS NULL"),
         "quarantined: missing_barcode"),
        ("  merged away (same barcode)", q("""SELECT count(*) - count(DISTINCT barcode)
                                               FROM staging.off_all WHERE barcode IS NOT NULL"""),
         "older or duplicate records of a product"),
        ("Open Food Facts products", q("SELECT count(*) FROM staging.off_latest"), "one per barcode"),
        ("  product x market rows", q("""SELECT count(*) FROM unified
                                          WHERE source_system = 'open_food_facts'"""),
         "a product sold in both countries counts twice"),
        ("USDA foods extracted", q("SELECT count(*) FROM usda_df"), "latest USDA run, all search terms"),
        ("  USDA foods, one per fdc_id", q("SELECT count(*) FROM staging.usda"),
         "a food found by two search terms counts once"),
        ("rows checked by the rules", q("SELECT count(*) FROM ruled"), "Open Food Facts + USDA"),
        ("  quarantined by a rule", q("SELECT count(*) FROM ruled WHERE quarantine_reason IS NOT NULL"),
         "see staging.quarantine for the reason of each"),
        ("rows staged", q("SELECT count(*) FROM staging.nutrition"), "passed every rule"),
        ("  outside the 8 categories", q("SELECT count(*) FROM staging.nutrition WHERE category_key IS NULL"),
         "kept in staging, not compared"),
        ("rows for the fact table", q("SELECT count(*) FROM staging.nutrition WHERE category_key IS NOT NULL"),
         "loaded as this run's snapshot"),
    ]
    df = pd.DataFrame([(i, s, r, n) for i, (s, r, n) in enumerate(lines, 1)],
                      columns=["line", "step", "rows", "note"])
    con.register("row_counts_df", df)
    con.execute("""CREATE OR REPLACE TABLE staging.row_counts AS
                   SELECT line, step, CAST(rows AS BIGINT) AS rows, note FROM row_counts_df""")
