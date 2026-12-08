"""Unit tests for the extractors. No network: a fake session replays canned responses."""
import gzip
import io
import json

import pandas as pd
import pytest

from src import config
from src.extract import off_api, off_export, usda_fdc
from src.extract.common import redact


class FakeResponse:
    def __init__(self, body, status=200, url="https://example.test", headers=None):
        self.content = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.status_code = status
        self.url = url
        self.headers = headers or {}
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


class FakeSession:
    """Returns the queued responses in order and remembers every request."""
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, headers=None, **kwargs):
        self.calls.append(("GET", url, params, headers))
        return self.responses.pop(0)

    def post(self, url, params=None, json=None, headers=None, **kwargs):
        self.calls.append(("POST", url, params, json, headers))
        return self.responses.pop(0)


@pytest.fixture(autouse=True)
def isolated_data(tmp_path, monkeypatch):
    """Every test writes to its own temporary data folder, never to data/."""
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "data" / "raw")
    monkeypatch.setattr(config, "STAGING_DIR", tmp_path / "data" / "staging")
    monkeypatch.setattr(config, "STATE_DIR", tmp_path / "data" / "state")
    monkeypatch.setattr(config, "OFF_SEARCH_PAUSE", 0)
    monkeypatch.setattr(config, "FDC_PAUSE", 0)


def gz_export(rows):
    """A tiny export in the real format: gzipped, tab-separated, one lone quote in a name."""
    header = "\t".join(["code", "product_name", "countries_tags", "sugars_100g", "unused"])
    lines = [header] + ["\t".join(r) for r in rows]
    return gzip.compress(("\n".join(lines) + "\n").encode())


EXPORT = gz_export([
    ["5281", 'Ka"ak', "en:lebanon", "12", "x"],
    ["3017", "Nutella", "en:france,en:lebanon", "56.3", "x"],
    ["0001", "Peanut butter", "en:united-states", "9", "x"],
])


def test_export_keeps_lebanon_and_france_and_survives_lone_quote():
    chunks = list(off_export.read_chunks(io.BytesIO(EXPORT), chunk_rows=2))
    assert len(chunks) == 2                                  # read in chunks, not at once
    kept = pd.concat(off_export.keep_our_countries(c) for c in chunks)
    assert list(kept["code"]) == ["5281", "3017"]
    assert kept.iloc[0]["product_name"] == 'Ka"ak'
    assert "unused" not in kept.columns


def test_export_line_with_an_extra_field_is_kept_and_nothing_is_dropped_silently():
    longer = gz_export([
        ["5281", "Ka'ak", "en:lebanon", "12", "x"],
        ["9999", "Longer", "en:lebanon", "1", "x", "extra"],     # one field more than the header
        ["3017", "Nutella", "en:france", "56.3", "x"],
    ])
    stats = {}
    rows = pd.concat(off_export.read_chunks(io.BytesIO(longer), chunk_rows=100, stats=stats))
    assert list(rows["code"]) == ["5281", "9999", "3017"]         # usecols reads its columns
    assert rows.iloc[1]["sugars_100g"] == "1"                    # values not shifted
    assert stats["bad_lines"] == 0                                # any line pandas skipped is counted


def test_export_download_then_parquet_then_304_skips():
    first = FakeSession([FakeResponse(EXPORT, headers={"ETag": '"v1"'})])
    read, kept, parquet = off_export.extract(first, "run1")
    assert (read, kept) == (3, 2)
    assert list(pd.read_parquet(parquet).columns) == config.EXPORT_COLUMNS
    second = FakeSession([FakeResponse(b"", status=304)])
    assert off_export.extract(second, "run2") is None
    assert second.calls[0][3] == {"If-None-Match": '"v1"'}


def test_off_api_total_pages_uses_count_not_page_count():
    assert off_api.total_pages({"count": 250, "page_size": 100, "page_count": 100}) == 3
    assert off_api.total_pages({"count": 0, "page_size": 100}) == 0
    # Search-a-licious without a count: page_count is the number of pages there
    assert off_api.total_pages({"page_size": 100, "page_count": 7}) == 7


def test_off_api_falls_back_to_v2_then_gives_up_without_crashing():
    sal_down = FakeResponse(b"<html>unusually high demand</html>", status=503)
    v2_page = FakeResponse({"count": 1, "page_size": 100,
                            "products": [{"code": "5281", "last_modified_t": 10}]})
    folder = config.RAW_DIR / "api"
    folder.mkdir(parents=True)
    session = FakeSession([sal_down, v2_page])
    backend, n, _ = off_api.fetch_with_fallback(session, "lebanon", "en:lebanon", None,
                                                folder, "run1", 5, ["sal", "v2"])
    assert (backend, n) == ("v2", 1)
    assert (folder / "lebanon_v2_page001.json").exists()
    html = FakeResponse(b"<html>unusually high demand</html>")   # 200, but not JSON
    session = FakeSession([html, html])
    assert off_api.fetch_with_fallback(session, "lebanon", "en:lebanon", 42, folder, "run2",
                                       5, ["sal", "v2"]) == (None, 0, 42)


def test_off_api_stops_once_a_page_reaches_the_watermark():
    day = 24 * 3600
    watermark = 100 * day
    def page(stamps):
        return FakeResponse({"count": 1000, "page_size": 100,
                             "products": [{"code": str(s), "last_modified_t": s} for s in stamps]})
    session = FakeSession([page([110 * day, 105 * day]),       # all newer: keep going
                           page([101 * day, 97 * day])])       # 97 < 100 - 2: stop here
    config.RAW_DIR.mkdir(parents=True)
    n, newest = off_api.fetch_country(session, "lebanon", "en:lebanon", watermark,
                                      config.RAW_DIR, "run1", max_pages=10, backend="v2")
    assert (n, newest) == (4, 110 * day)
    assert len(session.calls) == 2                            # pages 3 to 10 never requested


def test_fdc_follows_pages_and_never_writes_the_key(monkeypatch):
    monkeypatch.setenv("FDC_API_KEY", "SECRET123")
    url = "https://api.nal.usda.gov/fdc/v1/foods/search"
    pages = [FakeResponse({"totalPages": 2, "foods": [{"fdcId": i}] * 200}, url=url) for i in (1, 2)]
    session = FakeSession(pages)
    folder = config.RAW_DIR / "fdc"
    folder.mkdir(parents=True)
    assert usda_fdc.fetch_category(session, "beverages", "soda", folder, "run1", 5,
                                   usda_fdc.api_key(), term=0) == 400
    assert (folder / "beverages__q0_page002.json").exists()
    assert [call[3]["pageNumber"] for call in session.calls] == [1, 2]
    assert "SECRET123" not in (config.RAW_DIR / "manifest.csv").read_text()
    assert all(call[2] is None and call[4] == {"X-Api-Key": "SECRET123"} for call in session.calls)


def test_redact_hides_only_the_key():
    assert redact("https://x/search?api_key=abc&page=2") == "https://x/search?api_key=***&page=2"


def test_off_api_next_country_starts_with_the_service_that_worked():
    down = FakeResponse(b"busy", status=503)
    def page(country):
        return FakeResponse({"count": 1, "page_size": 100,
                             "products": [{"code": "1", "countries_tags": [f"en:{country}"],
                                           "last_modified_t": 5}]})
    session = FakeSession([down, page("lebanon"), page("france")])
    off_api.extract(session, "run1", max_pages=1, max_reads=0)
    hosts = [call[1].split("/")[2] for call in session.calls]
    assert hosts == ["search.openfoodfacts.org", "world.openfoodfacts.org", "world.openfoodfacts.org"]
    state = json.loads((config.STATE_DIR / "watermarks.json").read_text())
    assert state["off_api_last_run"]["france"]["backend"] == "v2"



def test_products_without_values_are_read_by_barcode_and_the_rest_stay_queued():
    hits = [{"code": c, "last_modified_t": t} for c, t in [("111", 30), ("222", 20), ("333", 10)]]
    sal_lebanon = FakeResponse({"count": 3, "page_size": 100, "hits": hits})
    sal_france = FakeResponse({"count": 0, "page_size": 100, "hits": []})
    product = FakeResponse({"code": "111", "status": 1,
                            "product": {"nutriments": {"sugars_100g": 8.3}, "last_modified_t": 30}})
    not_found = FakeResponse({"status": 0}, status=404)
    session = FakeSession([sal_lebanon, sal_france, product, not_found])
    folder = off_api.extract(session, "run1", max_pages=1, max_reads=2)
    reads = [call[1] for call in session.calls[2:]]
    assert reads == ["https://world.openfoodfacts.org/api/v2/product/111",     # newest first
                     "https://world.openfoodfacts.org/api/v2/product/222"]
    assert (folder / "products" / "111.json").exists()
    state = json.loads((config.STATE_DIR / "watermarks.json").read_text())
    assert state["off_api_pending"]["lebanon"] == {"333": 10}                  # read next run
    assert state["off_api_last_run"]["lebanon"]["product_reads"] == 1


def test_proof_pulls_leave_the_pipeline_watermarks_alone():
    page = FakeResponse({"count": 1, "page_size": 100,
                         "hits": [{"code": "1", "nutriments": {"sugars_100g": 1}, "last_modified_t": 99}]})
    off_api.extract(FakeSession([page, page]), "proof", max_pages=1, keep_state=False)
    assert not (config.STATE_DIR / "watermarks.json").exists()


def test_products_already_current_in_the_export_are_not_read():
    import pandas as pd
    config.STAGING_DIR.mkdir(parents=True)
    pd.DataFrame({"code": ["0000000000111", "222"], "last_modified_t": ["30", "5"]}) \
        .to_parquet(config.STAGING_DIR / "off_export_lb_fr.parquet")
    # 111 in the export at the same edit -> covered; 222 edited since -> needs a read; 333 unknown
    assert off_api.covered_by_export({"111": 30, "222": 20, "333": 10}) == {"111"}


def test_watermark_moves_only_after_the_load_commits_it():
    page = FakeResponse({"count": 1, "page_size": 100,
                         "hits": [{"code": "1", "last_modified_t": 50}]})
    empty = FakeResponse({"count": 0, "page_size": 100, "hits": []})
    off_api.extract(FakeSession([page, empty]), "run1", max_pages=1, max_reads=0)
    state = json.loads((config.STATE_DIR / "watermarks.json").read_text())
    assert "off_api" not in state                                 # not yet: the load hasn't run
    assert state["off_api_next"]["lebanon"] == 50
    assert off_api.commit_watermarks() == {"countries": 1}       # called by run_pipeline after the load
    state = json.loads((config.STATE_DIR / "watermarks.json").read_text())
    assert state["off_api"]["lebanon"] == 50 and "off_api_next" not in state
