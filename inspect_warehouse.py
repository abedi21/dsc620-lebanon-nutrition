"""Print what the warehouse holds, to check a run at a glance.

    python inspect_warehouse.py

Reads data/warehouse/nutrition.duckdb (read-only) and prints: products per
market and category in the latest snapshot, how many have sugar and salt
values, whether that reaches the minimum sample (config.MIN_SAMPLE), medians,
the quarantine reasons, where the Lebanese values come from, and the last run.
"""
import json

import duckdb
import pandas as pd

from src import config

pd.set_option("display.width", 200)
pd.set_option("display.max_rows", 100)


def main():
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    print(con.execute(f"""
        WITH latest AS (SELECT * FROM mart.fact_nutrition
                        WHERE snapshot_date_key = (SELECT max(snapshot_date_key) FROM mart.fact_nutrition))
        SELECT market_key AS market, category_key AS category, count(*) AS products,
               count(sugars_100g) AS with_sugar, count(salt_100g) AS with_salt,
               count(*) FILTER (WHERE sugars_100g IS NOT NULL AND salt_100g IS NOT NULL) AS with_both,
               count(nutriscore_grade) AS with_nutriscore,
               CASE WHEN count(*) FILTER (WHERE sugars_100g IS NOT NULL AND salt_100g IS NOT NULL)
                         >= {config.MIN_SAMPLE} THEN 'yes' ELSE 'TOO FEW' END AS enough,
               round(median(sugars_100g), 1) AS median_sugar_g, round(median(salt_100g), 2) AS median_salt_g
        FROM latest GROUP BY ALL ORDER BY market, category""").df().to_string(index=False))

    print("\nWhere the rows went (latest run):")
    print(con.execute("SELECT step, rows, note FROM staging.row_counts ORDER BY line").df().to_string(index=False))

    print("\nQuarantine:")
    print(con.execute("""SELECT reason, count(*) AS rows FROM staging.quarantine
                         GROUP BY 1 ORDER BY 2 DESC""").df().to_string(index=False))

    print("\nLebanese products by where their name and values come from:")
    print(con.execute("""SELECT source AS record_from, coalesce(values_source, '(no values)') AS values_from,
                                count(*) AS products
                         FROM staging.off_latest
                         WHERE list_contains(string_split(countries_tags, ','), 'en:lebanon')
                         GROUP BY ALL ORDER BY 3 DESC""").df().to_string(index=False))

    print("\nData tests of the last run:")
    print(con.execute("""SELECT test, severity, status, rows FROM mart.data_test_results
                         WHERE run_id = (SELECT max(run_id) FROM mart.data_test_results)
                         ORDER BY CASE severity WHEN 'stop' THEN 1 WHEN 'quarantine' THEN 2 ELSE 3 END, test
                      """).df().to_string(index=False))

    print("\nLast run:")
    print(con.execute("""SELECT step, status, rows, round(epoch(finished_at - started_at)) AS seconds
                         FROM mart.run_log WHERE run_id = (SELECT max(run_id) FROM mart.run_log)
                         ORDER BY started_at""").df().to_string(index=False))

    state_file = config.STATE_DIR / "watermarks.json"
    if state_file.exists():
        state = json.loads(state_file.read_text())
        queued = {c: len(q) for c, q in state.get("off_api_pending", {}).items()}
        print(f"\nProducts still queued for a read by barcode: {queued}")


if __name__ == "__main__":
    main()
