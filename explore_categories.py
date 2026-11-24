"""Which categories do Lebanese products with nutrient values actually carry?

    python explore_categories.py

Reads the warehouse (read-only). Used once, to choose the categories of
mappings/category_mapping.csv from the data instead of guessing:
1. how many Lebanese products have values, and how many of those have categories;
2. the 60 Open Food Facts category tags most used by Lebanese products with
   sugar and salt values, with the same count for France;
3. the USDA food categories our searches returned, with counts.
"""
import duckdb
import pandas as pd

from src import config

pd.set_option("display.width", 200)
pd.set_option("display.max_rows", 200)


def main():
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    con.execute("""
        CREATE TEMP TABLE products AS
        SELECT barcode, categories_tags,
               list_contains(string_split(countries_tags, ','), 'en:lebanon') AS lb,
               list_contains(string_split(countries_tags, ','), 'en:france') AS fr,
               TRY_CAST(sugars_100g AS DOUBLE) IS NOT NULL
                 AND (TRY_CAST(salt_100g AS DOUBLE) IS NOT NULL
                      OR TRY_CAST(sodium_100g AS DOUBLE) IS NOT NULL) AS with_values,
               coalesce(categories_tags, '') <> '' AS with_categories
        FROM staging.off_latest""")

    print(con.execute("""
        SELECT count(*) AS lebanese_products,
               count(*) FILTER (WHERE with_values) AS with_sugar_and_salt,
               count(*) FILTER (WHERE with_values AND with_categories) AS with_values_and_categories
        FROM products WHERE lb""").df().to_string(index=False))

    print("\nCategory tags of Lebanese products with sugar and salt (top 60), and France for comparison:")
    print(con.execute("""
        WITH tags AS (
            SELECT unnest(string_split(categories_tags, ',')) AS tag, lb, fr
            FROM products WHERE with_values AND with_categories
        )
        SELECT tag, count(*) FILTER (WHERE lb) AS lebanon, count(*) FILTER (WHERE fr) AS france
        FROM tags GROUP BY tag HAVING count(*) FILTER (WHERE lb) > 0
        ORDER BY lebanon DESC, france DESC LIMIT 60""").df().to_string(index=False))

    print("\nUSDA food categories returned by our searches (all, before mapping):")
    print(con.execute("""
        SELECT query_category AS our_search, food_category AS usda_category, count(*) AS foods
        FROM staging.usda GROUP BY ALL ORDER BY our_search, foods DESC""").df().to_string(index=False))


if __name__ == "__main__":
    main()
