"""Data tests: checks on the data itself, run after every load.

Each test is a SQL query that returns the rows breaking a rule, and has a severity:

- stop        the run fails: the tables are not trustworthy (duplicates, broken links,
              a quarantined value that reached the fact table...).
- quarantine  rows were set aside in staging.quarantine with a reason; the test
              reports how many, and passes as long as none of them reached the fact table.
- warn        the run goes on; the problem is logged and shown in the dashboard
              (a category below the minimum sample, data getting old...).

Every run writes one line per test to mart.data_test_results: status, number of
rows concerned, and up to 5 examples.
"""
import json
import logging
from dataclasses import dataclass

from src import config

log = logging.getLogger("quality.data_tests")

LATEST = "(SELECT max(snapshot_date_key) FROM mart.fact_nutrition)"


@dataclass(frozen=True)
class DataTest:
    name: str
    severity: str          # stop | quarantine | warn
    rule: str              # one sentence, shown in the dashboard and the report
    sql: str               # returns the rows that break the rule


def tests() -> list[DataTest]:
    m = config.MIN_SAMPLE
    return [
        # ------------------------------------------------------------------ stop
        DataTest("fact_grain_is_unique", "stop",
                 "One fact row per snapshot date, product and market.",
                 """SELECT snapshot_date_key, product_key, market_key, count(*) AS n
                    FROM mart.fact_nutrition GROUP BY ALL HAVING count(*) > 1"""),
        DataTest("fact_keys_not_null", "stop",
                 "No fact row lacks its snapshot date, product, market or category.",
                 """SELECT * FROM mart.fact_nutrition
                    WHERE snapshot_date_key IS NULL OR product_key IS NULL
                       OR market_key IS NULL OR category_key IS NULL"""),
        DataTest("fact_relationships", "stop",
                 "Every fact row points to an existing product, market, category and date.",
                 """SELECT f.snapshot_date_key, f.product_key, f.market_key, f.category_key,
                           CASE WHEN p.product_key IS NULL THEN 'product'
                                WHEN mk.market_key IS NULL THEN 'market'
                                WHEN c.category_key IS NULL THEN 'category'
                                WHEN d.date_key IS NULL THEN 'snapshot date'
                                ELSE 'modified date' END AS missing
                    FROM mart.fact_nutrition f
                    LEFT JOIN mart.dim_product p USING (product_key)
                    LEFT JOIN mart.dim_market mk USING (market_key)
                    LEFT JOIN mart.dim_category c USING (category_key)
                    LEFT JOIN mart.dim_date d ON d.date_key = f.snapshot_date_key
                    LEFT JOIN mart.dim_date dm ON dm.date_key = f.modified_date_key
                    WHERE p.product_key IS NULL OR mk.market_key IS NULL OR c.category_key IS NULL
                       OR d.date_key IS NULL
                       OR (f.modified_date_key IS NOT NULL AND dm.date_key IS NULL)"""),
        DataTest("barcodes_normalized", "stop",
                 "Every barcode is already in its normal form (text, no extra leading zeros, "
                 "at least 13 digits); longer store codes are kept as they are.",
                 """SELECT product_key, barcode FROM mart.dim_product
                    WHERE barcode IS NOT NULL
                      AND barcode IS DISTINCT FROM normalize_barcode(barcode)"""),
        DataTest("export_api_join_no_duplicates", "stop",
                 "Merging the export and the API leaves one row per barcode.",
                 """SELECT barcode, count(*) AS n FROM staging.off_latest
                    GROUP BY barcode HAVING count(*) > 1"""),
        DataTest("mapping_exists_on_both_sides", "stop",
                 "Every mapped category has Open Food Facts products and USDA foods in the latest snapshot.",
                 f"""SELECT m.category_key,
                            count(*) FILTER (WHERE f.market_key IN ('LB', 'FR')) AS open_food_facts,
                            count(*) FILTER (WHERE f.market_key = 'US') AS usda
                     FROM staging.category_mapping m
                     LEFT JOIN mart.fact_nutrition f
                       ON f.category_key = m.category_key AND f.snapshot_date_key = {LATEST}
                     GROUP BY m.category_key
                     HAVING open_food_facts = 0 OR usda = 0"""),
        DataTest("row_counts_add_up", "stop",
                 "Every row is accounted for: records = without barcode + merged + products; "
                 "rows checked = quarantined + staged; staged = outside categories + fact snapshot.",
                 f"""WITH c AS (SELECT step, rows FROM staging.row_counts)
                     SELECT * FROM (
                       SELECT 'records' AS identity,
                              (SELECT rows FROM c WHERE step = 'Open Food Facts records') AS total,
                              (SELECT sum(rows) FROM c WHERE step IN ('  without a barcode',
                                   '  merged away (same barcode)', 'Open Food Facts products')) AS parts
                       UNION ALL
                       SELECT 'rules',
                              (SELECT rows FROM c WHERE step = 'rows checked by the rules'),
                              (SELECT sum(rows) FROM c WHERE step IN ('  quarantined by a rule', 'rows staged'))
                       UNION ALL
                       SELECT 'staged',
                              (SELECT rows FROM c WHERE step = 'rows staged'),
                              (SELECT rows FROM c WHERE step = '  outside the 8 categories')
                              + (SELECT count(*) FROM mart.fact_nutrition WHERE snapshot_date_key = {LATEST}))
                     WHERE total IS DISTINCT FROM parts"""),
        DataTest("no_quarantined_value_in_fact", "stop",
                 f"No fact value is outside 0-{config.NUTRIENT_MAX_G:g} g (sugar, salt) "
                 f"or 0-{config.ENERGY_MAX_KCAL:g} kcal.",
                 f"""SELECT product_key, market_key, sugars_100g, salt_100g, energy_kcal_100g
                     FROM mart.fact_nutrition
                     WHERE sugars_100g NOT BETWEEN 0 AND {config.NUTRIENT_MAX_G}
                        OR salt_100g NOT BETWEEN 0 AND {config.NUTRIENT_MAX_G}
                        OR sugars_100g + salt_100g > {config.NUTRIENT_MAX_G}
                        OR energy_kcal_100g NOT BETWEEN 0 AND {config.ENERGY_MAX_KCAL}"""),
        # ------------------------------------------------------------ quarantine
        DataTest("impossible_values_quarantined", "quarantine",
                 "Sugar or salt outside 0-100 g, sugar + salt above 100 g, or energy outside "
                 "0-900 kcal: set aside with the reason.",
                 """SELECT reason, product_id, market_code, sugars_100g, salt_100g, energy_kcal_100g
                    FROM staging.quarantine
                    WHERE reason IN ('sugar_out_of_range', 'salt_out_of_range',
                                     'sugar_plus_salt_above_100g', 'energy_out_of_range')"""),
        DataTest("usda_outside_mapping_quarantined", "quarantine",
                 "USDA foods whose USDA category is not in the mapping (e.g. ice cream returned "
                 "by 'cookies'): set aside.",
                 """SELECT reason, product_id, source_file FROM staging.quarantine
                    WHERE reason = 'usda_category_not_mapped'"""),
        DataTest("missing_barcode_quarantined", "quarantine",
                 "Open Food Facts records without a usable barcode: set aside.",
                 """SELECT reason, source_file FROM staging.quarantine
                    WHERE reason = 'missing_barcode'"""),
        # ------------------------------------------------------------------ warn
        DataTest("minimum_sample_per_market_category", "warn",
                 f"Each market and category has at least {m} products with sugar and salt; "
                 "below that it is shown as too few, not compared.",
                 f"""SELECT f.market_key, f.category_key,
                            count(*) FILTER (WHERE sugars_100g IS NOT NULL AND salt_100g IS NOT NULL) AS with_values
                     FROM staging.category_mapping m
                     CROSS JOIN mart.dim_market mk
                     LEFT JOIN mart.fact_nutrition f
                       ON f.category_key = m.category_key AND f.market_key = mk.market_key
                      AND f.snapshot_date_key = {LATEST}
                     GROUP BY ALL HAVING with_values < {m}"""),
        DataTest("implausible_salt_outside_condiments", "warn",
                 "Salt above 10 g per 100 g outside condiments and sauces is possible but suspicious "
                 "(often sodium typed as salt): kept, flagged.",
                 f"""SELECT f.product_key, p.product_name, f.market_key, f.category_key, f.salt_100g
                     FROM mart.fact_nutrition f JOIN mart.dim_product p USING (product_key)
                     WHERE f.snapshot_date_key = {LATEST} AND f.salt_100g > 10
                       AND f.category_key <> 'condiments-sauces'
                     ORDER BY f.salt_100g DESC"""),
        DataTest("lebanon_data_is_recent", "warn",
                 "The newest edit of a Lebanese product is less than 14 days older than the snapshot.",
                 f"""SELECT max(dm.date) AS newest_edit, max(ds.date) AS snapshot
                     FROM mart.fact_nutrition f
                     JOIN mart.dim_date ds ON ds.date_key = f.snapshot_date_key
                     JOIN mart.dim_date dm ON dm.date_key = f.modified_date_key
                     WHERE f.market_key = 'LB' AND f.snapshot_date_key = {LATEST}
                     HAVING max(ds.date) - max(dm.date) > 14"""),
        DataTest("snapshot_size_stable", "warn",
                 "The latest snapshot has at least 80% of the rows of the previous one.",
                 """WITH sizes AS (SELECT snapshot_date_key AS d, count(*) AS n
                                   FROM mart.fact_nutrition GROUP BY 1 ORDER BY 1 DESC LIMIT 2)
                    SELECT max(n) FILTER (WHERE d = (SELECT max(d) FROM sizes)) AS latest,
                           max(n) FILTER (WHERE d = (SELECT min(d) FROM sizes)) AS previous
                    FROM sizes
                    HAVING count(*) = 2 AND latest < 0.8 * previous"""),
    ]


RESULTS_DDL = """
CREATE TABLE IF NOT EXISTS mart.data_test_results (
    run_id VARCHAR, checked_at TIMESTAMP, test VARCHAR, severity VARCHAR, rule VARCHAR,
    status VARCHAR, rows BIGINT, examples VARCHAR)"""


class DataTestFailure(RuntimeError):
    pass


def run(con, run_id="manual") -> dict:
    """Run every test, store the results, raise DataTestFailure if a stop test fails."""
    con.execute(RESULTS_DDL)
    con.execute("DELETE FROM mart.data_test_results WHERE run_id = ?", [run_id])
    summary, failed_stop = {}, []
    for t in tests():
        rows = con.execute(f"SELECT count(*) FROM ({t.sql})").fetchone()[0]
        examples = con.execute(f"SELECT * FROM ({t.sql}) LIMIT 5").df()
        if rows == 0:
            status = "pass"
        elif t.severity == "stop":
            status = "FAIL"
            failed_stop.append(t.name)
        elif t.severity == "quarantine":
            status = "quarantined"
        else:
            status = "warn"
        con.execute("INSERT INTO mart.data_test_results VALUES (?, current_timestamp, ?, ?, ?, ?, ?, ?)",
                    [run_id, t.name, t.severity, t.rule, status, rows,
                     json.dumps(examples.astype(str).to_dict("records"))])
        level = logging.ERROR if status == "FAIL" else logging.WARNING if status == "warn" else logging.INFO
        log.log(level, "%-36s %-10s %-11s %d rows", t.name, t.severity, status, rows)
        summary[t.name] = status
    if failed_stop:
        raise DataTestFailure(f"stop tests failed: {', '.join(failed_stop)}")
    return summary
