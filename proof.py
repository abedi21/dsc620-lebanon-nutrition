"""Proposal proof: pull every source with code and show 50 real records from each.

    python proof.py           quick: streams only the first 100,000 rows of the export
    python proof.py --full    downloads the whole export (about 0.9 GB) first

Prints, for each source, how many records were pulled and 50 of them. The same
tables are saved in docs/proof/ to print or screenshot for the proposal.
"""
import json
import logging
import sys
from datetime import datetime, timezone

import pandas as pd

from src import config
from src.extract import off_api, off_export, usda_fdc
from src.extract.common import make_session, new_run_id
from src.transform.staging import text_of

PROOF_DIR = config.ROOT / "docs" / "proof"
pd.set_option("display.width", 220)
pd.set_option("display.max_columns", 20)
pd.set_option("display.max_colwidth", 32)


def country_of(tags) -> str:
    tags = str(tags)
    return "/".join(name for name, tag in config.COUNTRIES.items() if tag in tags)


def as_date(stamp) -> str:
    try:
        return datetime.fromtimestamp(int(float(stamp)), timezone.utc).strftime("%Y-%m-%d")
    except (TypeError, ValueError):
        return ""


def show_export(df, rows_read):
    df = df.assign(country=df["countries_tags"].map(country_of),
                   modified=df["last_modified_t"].map(as_date))
    df = df.sort_values("country", key=lambda s: s != "lebanon", kind="stable")   # Lebanon first
    cols = ["code", "product_name", "brands", "country", "nutriscore_grade",
            "sugars_100g", "salt_100g", "modified"]
    by_country = df["country"].value_counts().to_dict()
    return show("Open Food Facts export (large file)",
                f"{rows_read:,} rows read in chunks, {len(df):,} sold in Lebanon or France {by_country}",
                df[cols])


def show_api(folder):
    rows = []
    for path in sorted(folder.glob("*.json")):
        country, service = path.stem.split("_")[:2]          # lebanon_sal_page001
        for p in off_api.products_of(json.loads(path.read_text(encoding="utf-8"))):
            n = p.get("nutriments") or {}
            rows.append({"code": p.get("code"), "product_name": text_of(p.get("product_name")),
                         "brands": text_of(p.get("brands")), "country": country,
                         "service": service, "nutriscore_grade": p.get("nutriscore_grade"),
                         "sugars_100g": n.get("sugars_100g"), "salt_100g": n.get("salt_100g"),
                         "modified": as_date(p.get("last_modified_t")),
                         "has_nutriments": "nutriments" in p})
    df = pd.DataFrame(rows)
    if df.empty:
        print("\n=== Open Food Facts API: no products (every search service failed; see the log) ===")
        return 0
    df = df.sort_values("country", key=lambda s: s != "lebanon", kind="stable")   # Lebanon first
    services = df.groupby("country")["service"].first().to_dict()
    with_nutriments = int(df.pop("has_nutriments").sum())
    return show("Open Food Facts API",
                f"{len(df):,} products pulled, newest edits first, via {services}, "
                f"{with_nutriments} with a nutriments block", df)


def show_fdc(folder):
    rows = []
    for path in sorted(folder.glob("*.json")):
        category = path.stem.split("__")[0].split("_page")[0]
        for food in json.loads(path.read_text(encoding="utf-8")).get("foods", []):
            nutrients = {n.get("nutrientNumber"): n.get("value") for n in food.get("foodNutrients", [])}
            rows.append({"fdcId": food.get("fdcId"), "description": food.get("description"),
                         "brandOwner": food.get("brandOwner"), "gtinUpc": food.get("gtinUpc"),
                         "our_category": category, "fdc_category": food.get("foodCategory"),
                         "sugars_g": nutrients.get("269"), "sodium_mg": nutrients.get("307")})
    df = pd.DataFrame(rows)
    return show("USDA FoodData Central API", f"{len(df):,} branded foods pulled, per 100 g", df)


def show(name, summary, df):
    header = f"=== {name}: {summary} ==="
    table = df.head(50).to_string(index=False)
    print(f"\n{header}\n{table}")
    PROOF_DIR.mkdir(parents=True, exist_ok=True)
    file_name = name.split(" (")[0].lower().replace(" ", "_") + "_50_records.txt"
    (PROOF_DIR / file_name).write_text(f"{header}\n{table}\n", encoding="utf-8")
    return len(df)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    session, run_id = make_session(), new_run_id()

    if "--full" in sys.argv:
        read, _, parquet = off_export.extract(session, run_id, force=True)
        export_df = pd.read_parquet(parquet)
    else:
        read, export_df = off_export.sample_from_stream(session)

    counts = {
        "OFF export (large file)": show_export(export_df, read),
        "OFF search API": show_api(off_api.extract(session, run_id, max_pages=1, full=True, max_reads=20,
                                                     keep_state=False)),
    }
    try:
        counts["USDA FoodData Central API"] = show_fdc(usda_fdc.extract(session, run_id, max_pages=1))
    except Exception as error:                 # e.g. no internet: report it, keep the other results
        print(f"\n=== USDA FoodData Central API: failed: {error.__class__.__name__}: {error} ===")
        counts["USDA FoodData Central API"] = 0
    print(f"\nRun {run_id}: raw files in data/raw/, manifest in data/raw/manifest.csv")
    for source, n in counts.items():
        print(f"  {source:28s} {n:>8,} records  {'OK' if n >= 50 else 'FEWER THAN 50'}")


if __name__ == "__main__":
    main()
