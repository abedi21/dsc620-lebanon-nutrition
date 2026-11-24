"""Load: staging -> star schema in the DuckDB warehouse (schema `mart`).

Grain of the fact table: the nutrient values per 100 g of one product,
in one market, at one snapshot date.

    mart.fact_nutrition ── snapshot_date_key ──> mart.dim_date
                       ├── modified_date_key ──> mart.dim_date   (same table, second role)
                       ├── product_key ───────> mart.dim_product
                       ├── category_key ──────> mart.dim_category
                       └── market_key ────────> mart.dim_market

Keys are stable text built from the source ids ('OFF:0032894010308',
'FDC:509818', 'LB', 'biscuits'), so they mean the same thing in every snapshot.
Dates use an integer key, YYYYMMDD.

Idempotent: a run replaces the snapshot of its own date and nothing else, so
running twice on the same day gives the same tables. dim_product keeps the
latest attributes of each product (type 1: overwrite).
Only products in a mapped category enter the fact table; the rest stay in staging.
"""
import logging
from datetime import date

from src import config

log = logging.getLogger("load.warehouse")

DDL = """
CREATE SCHEMA IF NOT EXISTS mart;
CREATE TABLE IF NOT EXISTS mart.dim_date (
    date_key INTEGER PRIMARY KEY, date DATE NOT NULL, year INTEGER, quarter INTEGER,
    month INTEGER, month_name VARCHAR, day INTEGER, iso_week INTEGER, weekday VARCHAR);
CREATE TABLE IF NOT EXISTS mart.dim_market (
    market_key VARCHAR PRIMARY KEY, market_name VARCHAR NOT NULL, source_system VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS mart.dim_category (
    category_key VARCHAR PRIMARY KEY, label VARCHAR NOT NULL, off_tags VARCHAR,
    usda_food_categories VARCHAR, priority INTEGER);
CREATE TABLE IF NOT EXISTS mart.dim_product (
    product_key VARCHAR PRIMARY KEY, barcode VARCHAR, product_name VARCHAR, brand VARCHAR,
    source_system VARCHAR NOT NULL);
CREATE TABLE IF NOT EXISTS mart.fact_nutrition (
    snapshot_date_key INTEGER NOT NULL, product_key VARCHAR NOT NULL,
    market_key VARCHAR NOT NULL, category_key VARCHAR NOT NULL, modified_date_key INTEGER,
    sugars_100g DOUBLE, salt_100g DOUBLE, salt_from_sodium BOOLEAN, energy_kcal_100g DOUBLE,
    nutriscore_grade VARCHAR, nova_group INTEGER,
    PRIMARY KEY (snapshot_date_key, product_key, market_key));
CREATE TABLE IF NOT EXISTS mart.run_log (
    run_id VARCHAR, step VARCHAR, started_at TIMESTAMP, finished_at TIMESTAMP,
    status VARCHAR, rows BIGINT, message VARCHAR);
"""

MARKET_NAMES = {"LB": ("Lebanon", "open_food_facts"), "FR": ("France", "open_food_facts"),
                "US": ("United States", "usda_fdc")}


def date_key(day: date) -> int:
    return day.year * 10000 + day.month * 100 + day.day


def load(con, snapshot: date | None = None) -> dict:
    """Load dimensions and this snapshot of the fact table. Return row counts."""
    snapshot = snapshot or date.today()
    snap_key = date_key(snapshot)
    con.execute(DDL)
    columns = [r[0] for r in con.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'mart' AND table_name = 'dim_category'").fetchall()]
    if "off_tag" in columns:                      # warehouse built before 24 Nov 2026
        con.execute("ALTER TABLE mart.dim_category RENAME COLUMN off_tag TO off_tags")

    # dim_date: every day from 2010 to 2030, plus any other date the data holds
    # (a product edited earlier, or a wrong timestamp), so every date key has its row.
    con.execute("""
        INSERT OR IGNORE INTO mart.dim_date
        SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER), CAST(d AS DATE), year(d), quarter(d),
               month(d), monthname(d), day(d), weekofyear(d), dayname(d)
        FROM (SELECT CAST(d AS DATE) AS d
              FROM range(DATE '2010-01-01', DATE '2031-01-01', INTERVAL 1 DAY) t(d)
              UNION
              SELECT DISTINCT last_modified_date FROM staging.nutrition
              WHERE last_modified_date IS NOT NULL
              UNION
              SELECT CAST(? AS DATE))""", [snapshot])

    for key, (name, system) in MARKET_NAMES.items():
        con.execute("INSERT OR REPLACE INTO mart.dim_market VALUES (?, ?, ?)", [key, name, system])

    con.execute("""
        INSERT OR REPLACE INTO mart.dim_category
        SELECT category_key, label, off_tags, usda_food_categories, priority
        FROM staging.category_mapping""")

    # Type 1: the latest name and brand overwrite the old ones.
    con.execute("""
        INSERT OR REPLACE INTO mart.dim_product
        SELECT product_id, any_value(barcode), any_value(product_name), any_value(brand),
               any_value(source_system)
        FROM staging.nutrition WHERE category_key IS NOT NULL
        GROUP BY product_id""")

    # This run's snapshot replaces any earlier load of the same date.
    con.execute("DELETE FROM mart.fact_nutrition WHERE snapshot_date_key = ?", [snap_key])
    con.execute("""
        INSERT INTO mart.fact_nutrition
        SELECT ?, product_id, market_code, category_key,
               CAST(strftime(last_modified_date, '%Y%m%d') AS INTEGER),
               sugars_100g, salt_100g, salt_from_sodium, energy_kcal_100g,
               nutriscore_grade, nova_group
        FROM staging.nutrition WHERE category_key IS NOT NULL""", [snap_key])

    # A category dropped from the mapping leaves dim_category once no snapshot uses it.
    con.execute("""DELETE FROM mart.dim_category
                   WHERE category_key NOT IN (SELECT category_key FROM staging.category_mapping)
                     AND category_key NOT IN (SELECT DISTINCT category_key FROM mart.fact_nutrition)""")

    counts = {t: con.execute(f"SELECT count(*) FROM mart.{t}").fetchone()[0]
              for t in ["dim_date", "dim_market", "dim_category", "dim_product", "fact_nutrition"]}
    counts["fact_this_snapshot"] = con.execute(
        "SELECT count(*) FROM mart.fact_nutrition WHERE snapshot_date_key = ?", [snap_key]).fetchone()[0]
    log.info("warehouse: %s", counts)
    return counts


def log_step(con, run_id, step, started_at, finished_at, status, rows=None, message=None):
    con.execute(DDL)
    con.execute("INSERT INTO mart.run_log VALUES (?, ?, ?, ?, ?, ?, ?)",
                [run_id, step, started_at, finished_at, status, rows, message])
