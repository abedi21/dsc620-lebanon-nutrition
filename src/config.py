"""Settings shared by every part of the pipeline.

Everything that could change between runs (paths, countries, categories,
page sizes, pauses) lives here, so the extractors stay generic.
"""
import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"          # untouched downloads, one folder per run
STAGING_DIR = ROOT / "data" / "staging"  # our own files, rebuilt from raw
STATE_DIR = ROOT / "data" / "state"      # watermarks for incremental extraction
WAREHOUSE = ROOT / "data" / "warehouse" / "nutrition.duckdb"
MAPPING_FILE = ROOT / "mappings" / "category_mapping.csv"
TIMEOUT_SECONDS = 60

# The two markets we compare, as Open Food Facts country tags, with our market codes
COUNTRIES = {"lebanon": "en:lebanon", "france": "en:france"}
MARKETS = {"en:lebanon": "LB", "en:france": "FR"}      # USDA rows get "US"


def load_mapping(path=MAPPING_FILE) -> list[dict]:
    """The category mapping table (mappings/category_mapping.csv), by priority."""
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    return sorted(rows, key=lambda r: int(r["priority"]))


# category_key -> the words searched in USDA for it, in priority order
CATEGORIES = {row["category_key"]: row["usda_queries"].split("|") for row in load_mapping()}

# Business rules
MIN_SAMPLE = 30              # products with values per market and category before we compare
SALT_PER_SODIUM = 2.5        # salt (g) = sodium (g) x 2.5
NUTRIENT_MAX_G = 100.0       # no nutrient can exceed 100 g per 100 g
ENERGY_MAX_KCAL = 900.0      # pure fat is about 900 kcal per 100 g

# --- Source 1 (large file): Open Food Facts full CSV export
OFF_EXPORT_URL = "https://static.openfoodfacts.org/data/en.openfoodfacts.org.products.csv.gz"
EXPORT_COLUMNS = [
    "code", "product_name", "brands", "brands_tags", "categories_tags", "countries_tags",
    "nutriscore_grade", "nova_group", "energy-kcal_100g", "sugars_100g", "salt_100g",
    "sodium_100g", "quantity", "last_modified_t",
]
CHUNK_ROWS = 100_000          # rows held in memory at once while reading the export

# --- Source 2 (API): Open Food Facts search, two services tried in this order:
# Search-a-licious (the newer search service), then the classic v2 search API.
# If both fail, the export is the fallback for that run.
OFF_SAL_URL = "https://search.openfoodfacts.org/search"
OFF_SEARCH_URL = "https://world.openfoodfacts.org/api/v2/search"
OFF_BACKENDS = ["sal", "v2"]
OFF_FIELDS = [
    "code", "product_name", "brands", "categories_tags", "countries_tags",
    "nutriscore_grade", "nova_group", "nutriments", "quantity", "last_modified_t",
]
# Search-a-licious names some fields differently: taxonomy fields drop the "_tags"
OFF_SAL_FIELDS = [
    "code", "product_name", "brands", "categories", "countries",
    "nutriscore_grade", "nova_group", "nutriments", "quantity", "last_modified_t",
]
OFF_SAL_COUNTRY_FIELD = "countries"   # 'countries_tags' is refused: "not found in index config"
OFF_PAGE_SIZE = 100
OFF_SEARCH_PAUSE = 6.5        # Open Food Facts allows 10 searches a minute
OFF_MAX_PAGES = {"lebanon": 50, "france": 20}   # per run: Lebanon in full (4,222 products, 43 pages),
                                                # France newest edits only (the export has the rest)
OFF_OVERLAP_SECONDS = 2 * 24 * 3600   # re-read two days before the watermark

# Search-a-licious has no nutrient values (checked 24 Nov 2026: no "nutriments" field),
# so products that come back without values are read one by one from the product API.
OFF_PRODUCT_URL = "https://world.openfoodfacts.org/api/v2/product/{code}"
OFF_PRODUCT_PAUSE = 0.7              # Open Food Facts allows 100 product reads a minute
OFF_PRODUCT_READS_MAX = 600          # per run (~7 min); the rest wait in a queue for the next run
OFF_ENRICH_COUNTRIES = ["lebanon"]   # France gets its values from the export

# --- Source 3 (API, key): USDA FoodData Central, branded foods sold in the US
FDC_SEARCH_URL = "https://api.nal.usda.gov/fdc/v1/foods/search"
FDC_PAGE_SIZE = 200           # the largest page the API returns
FDC_MAX_PAGES = 3             # per search term and run: 600 foods per term at most
FDC_PAUSE = 1.0
