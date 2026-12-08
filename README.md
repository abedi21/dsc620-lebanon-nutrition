# Nutrition of packaged foods sold in Lebanon

DSC 620 Data Engineering, course project (pair), topic T7.
Abdelhafiz Itani (202502340) · Omar Terjman (202203023)

**Question.** For the most common packaged-food categories, how do median sugar
and salt per 100 g differ between products sold in Lebanon and products sold in
France, and how do both compare with US branded foods in the same categories?

## Sources

| # | Source | Type | Access | Key |
|---|--------|------|--------|-----|
| 1 | [Open Food Facts full export](https://world.openfoodfacts.org/data) | Large file (CSV.gz, ~0.9 GB) | Streamed download, read in 100,000-row chunks, Lebanon and France kept as Parquet | No |
| 2 | Open Food Facts search: [Search-a-licious](https://search.openfoodfacts.org), then [API v2](https://openfoodfacts.github.io/openfoodfacts-server/api/) | API (JSON, paginated) | By country, newest edits first, 10 searches a minute | No |
| 3 | [USDA FoodData Central](https://fdc.nal.usda.gov/api-guide) | API (JSON, paginated) | `POST /fdc/v1/foods/search`, branded foods | Yes, free |

## Run it (Python 3.11 or later)

```bash
python -m venv .venv
.venv\Scripts\activate             # Mac/Linux: source .venv/bin/activate
pip install -r requirements.txt
copy .env.example .env             # Mac/Linux: cp; then fill CONTACT_EMAIL and FDC_API_KEY
python run_pipeline.py             # extract -> stage -> load (first run downloads ~0.9 GB)
python run_pipeline.py --skip-extract   # rebuild staging and the warehouse from data/raw/ only
python run_pipeline.py --full-api  # ignore the search watermarks once (full re-pull)
python run_pipeline.py --skip-extract --snapshot-date 2026-11-24   # rebuild an earlier day's snapshot
python inspect_warehouse.py        # what the warehouse holds: counts per market and category
python dashboard/app.py            # the dashboard, at http://127.0.0.1:8050
python run_pipeline.py --tests-only     # re-run the data tests on the current warehouse
python -m pytest                   # unit tests, no network needed
python proof.py                    # proposal proof: 50 records of each source (saves no watermark)
python probe_search.py             # diagnose the search services (what they accept, what they return)
python update_from_zip.py <zip>    # install a new version: overwrites files, never deletes, keeps .env/data
```

## How data flows

```
data/raw/            untouched: export .csv.gz, every API page, every USDA page + manifest.csv
data/staging/        off_export_lb_fr.parquet (Lebanon and France rows of the export)
data/warehouse/nutrition.duckdb
   staging.*         off_all -> off_latest (one row per barcode) ; usda ; nutrition ; quarantine
   mart.*            the star schema below, and run_log (one line per step and run)
```

**Extraction.** The export is downloaded again only when its ETag changes. The
search runs incrementally: a watermark on `last_modified_t` per country, with a
two-day overlap. The new watermarks are written only after the load succeeds
(step `commit_watermarks`), so a failed staging or load step never skips data.
Search-a-licious is tried first, the v2 API second; if both
fail, the run goes on with the export. Search-a-licious has no nutrient values
(checked 24 Nov 2026), so Lebanese products it returns without values are read
by barcode from the product API, unless the export already holds them at the same
edit; at most 600 reads per run, the rest queued for the next run. The service used is saved in
`data/state/watermarks.json` and in the name of each raw page
(`lebanon_sal_page001.json`, `lebanon_v2_page001.json`).

**Staging rules** (`src/transform/staging.py`):
- A last-edit time of 0 (1 January 1970) is a placeholder for "not recorded" and becomes NULL.
- Barcodes are text, in one normal form (`src/barcode.py`): leading zeros removed, then padded to 13 digits.
  `0032894010308`, `32894010308` and `032894010308` are the same product.
- One row per barcode, merged from all its records: each descriptive field takes its most
  recent non-empty value; the nutrient values come together from the most recent record that
  has any (a newer record without values never erases known ones).
- Category: the first tag of `mappings/category_mapping.csv` by priority.
- Salt = sodium × 2.5 when only sodium is given (USDA gives sodium in mg).
- Nutri-Score kept only as a to e.
- Set aside in `staging.quarantine`, with the reason: sugar or salt outside 0–100 g,
  sugar + salt above 100 g, energy outside 0–900 kcal, missing barcode, and USDA foods
  whose USDA category is not mapped (searching "cookies" also returns ice cream).

## Star schema

Grain of `mart.fact_nutrition`: **the nutrient values per 100 g of one product,
in one market, at one snapshot date.**

```
                      mart.dim_date (date_key YYYYMMDD)
                         ^ snapshot_date_key   ^ modified_date_key
mart.dim_product <── mart.fact_nutrition ──> mart.dim_market   (LB, FR, US)
 (OFF:<barcode> |        │                    
  FDC:<fdcId>)           └──> mart.dim_category  (from mappings/category_mapping.csv)
```

Measures: `sugars_100g`, `salt_100g`, `salt_from_sodium`, `energy_kcal_100g`,
`nutriscore_grade`, `nova_group`. A run replaces the snapshot of its own date,
so re-running the same day changes nothing. `dim_product` keeps the latest name
and brand (type 1). Only products in a mapped category enter the fact table.

## Dashboard

`python dashboard/app.py`, then open http://127.0.0.1:8050. It reads the latest
snapshot once at start-up (restart it after a pipeline run).

- **Chart 1** - median sugar or salt per 100 g, by category and market. A market and
  category with fewer than 30 products is hatched and labelled "too few (n=...)".
- **Chart 2** - every product of one category; Lebanon drawn one dot per product
  (hover for name and brand).
- **Chart 3** - Nutri-Score mix (A to E) in that category, Lebanon and France.
- Below: the Lebanese products with the most sugar or salt, the sample sizes,
  the data-test results and the last run.

Callbacks: (1) nutrient, markets and "only solid categories" redraw chart 1;
(2) clicking a bar of chart 1 selects its category; (3) category, nutrient and
markets redraw charts 2 and 3 and the product table.

## Extensions (pair)

**Scheduling.** `scripts\schedule_windows.bat` (run once) registers a Windows
scheduled task that runs `scripts\run_daily.bat` every day at 07:15; output goes
to `logs\pipeline.log`, and every run writes its steps to `mart.run_log`
(start, end, rows, status). The computer must be on at that time. On macOS/Linux,
the same with cron: `15 7 * * * cd /path/to/project && .venv/bin/python run_pipeline.py >> logs/pipeline.log 2>&1`.
It runs locally rather than on GitHub because the incremental state (watermarks,
1 GB export, warehouse) lives in `data/`, which a GitHub runner would lose after each run.

**Continuous integration.** `.github/workflows/ci.yml`: on every push, GitHub
installs the project on a clean machine and runs `pytest`: the unit tests and
`tests/test_end_to_end.py`, which runs the whole pipeline twice and builds the
dashboard on fake sources (`tests/fake_sources.py`), with no network and no key.

## Data tests

`src/quality/data_tests.py`, run after every load; results in `mart.data_test_results`
(status, rows concerned, 5 examples). A failed **stop** test fails the run.

| Test | Severity | Rule |
|---|---|---|
| fact_grain_is_unique | stop | One fact row per snapshot date, product and market |
| fact_keys_not_null | stop | No fact row lacks a key |
| fact_relationships | stop | Every fact row points to an existing product, market, category and date |
| barcodes_normalized | stop | Digit barcodes have 13 or 14 digits |
| export_api_join_no_duplicates | stop | Merging export and API leaves one row per barcode |
| mapping_exists_on_both_sides | stop | Every mapped category has Open Food Facts products and USDA foods |
| no_quarantined_value_in_fact | stop | No impossible value reaches the fact table |
| impossible_values_quarantined | quarantine | Sugar/salt outside 0–100 g, sum above 100 g, energy outside 0–900 kcal: set aside |
| usda_outside_mapping_quarantined | quarantine | USDA foods in unmapped USDA categories: set aside |
| missing_barcode_quarantined | quarantine | Records without a usable barcode: set aside |
| minimum_sample_per_market_category | warn | At least 30 products with sugar and salt per market and category |
| implausible_salt_outside_condiments | warn | Salt above 10 g outside condiments: kept, flagged |
| lebanon_data_is_recent | warn | Newest Lebanese edit less than 14 days before the snapshot |
| snapshot_size_stable | warn | Latest snapshot at least 80% the size of the previous one |

## Layout

```
mappings/category_mapping.csv   Open Food Facts <-> USDA categories (documented in mappings/README.md)
src/config.py                   settings and business-rule constants
src/barcode.py                  barcode normal form
src/extract/                    off_export.py, off_api.py, usda_fdc.py, common.py
src/transform/staging.py        raw -> staging, rules, quarantine
src/load/warehouse.py           staging -> star schema, run log
src/quality/data_tests.py       14 data tests with severities (stop, quarantine, warn)
dashboard/app.py                the Dash dashboard (3 charts, 3 callbacks)
scripts/                        daily schedule (Windows Task Scheduler)
.github/workflows/ci.yml        tests on every push
run_pipeline.py                 the whole run
proof.py                        proposal proof (50 records per source)
tests/                          pytest: unit tests + end-to-end run on fake sources
```

Data: Open Food Facts (ODbL, openfoodfacts.org); USDA FoodData Central (CC0).
