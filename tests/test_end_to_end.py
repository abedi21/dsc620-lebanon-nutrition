"""End-to-end: the whole pipeline on fake sources, then the dashboard. No network.

This is the "small end-to-end run" of the CI: one command runs every step, a
second run gives the same tables, every stop test passes, and the dashboard
builds its charts from the warehouse.
"""
from datetime import date

import duckdb
import pytest

import run_pipeline
from src import config
from tests.fake_sources import FakeSources


@pytest.fixture
def world(tmp_path, monkeypatch):
    for name, sub in [("ROOT", ""), ("RAW_DIR", "data/raw"), ("STAGING_DIR", "data/staging"),
                      ("STATE_DIR", "data/state")]:
        monkeypatch.setattr(config, name, tmp_path / sub if sub else tmp_path)
    monkeypatch.setattr(config, "WAREHOUSE", tmp_path / "data" / "warehouse" / "nutrition.duckdb")
    for pause in ["OFF_SEARCH_PAUSE", "OFF_PRODUCT_PAUSE", "FDC_PAUSE"]:
        monkeypatch.setattr(config, pause, 0)
    sources = FakeSources()
    monkeypatch.setattr(run_pipeline, "make_session", lambda: sources)
    return sources


def tables(path):
    con = duckdb.connect(str(path), read_only=True)
    try:
        return {
            "fact": con.execute("SELECT count(*) FROM mart.fact_nutrition").fetchone()[0],
            "steps": con.execute("""SELECT step, status FROM mart.run_log
                                    WHERE run_id = (SELECT max(run_id) FROM mart.run_log)
                                    ORDER BY started_at""").fetchall(),
            "failed": con.execute("""SELECT test FROM mart.data_test_results
                                     WHERE status = 'FAIL'""").fetchall(),
            "markets": dict(con.execute("""SELECT market_key, count(*) FROM mart.fact_nutrition
                                           GROUP BY 1""").fetchall()),
        }
    finally:
        con.close()


def test_whole_pipeline_twice_then_dashboard(world):
    run_pipeline.main([])
    first = tables(config.WAREHOUSE)
    assert [s for s, _ in first["steps"]] == ["extract_off_export", "extract_off_api", "extract_usda",
                                              "stage", "load", "commit_watermarks", "data_tests"]
    assert all(status == "ok" for _, status in first["steps"])
    assert first["failed"] == []
    # 8 categories x 4 Lebanese in the export, plus 2 that exist only in the API
    assert first["markets"]["LB"] == 8 * 4 + 2
    assert first["markets"]["FR"] == 8 * 6                      # the 150 g sugar product is quarantined
    assert first["markets"]["US"] > 0

    run_pipeline.main(["--skip-extract"])                       # running twice: same result
    assert tables(config.WAREHOUSE)["fact"] == first["fact"]

    run_pipeline.main(["--skip-extract", "--snapshot-date", "2026-11-20"])   # an earlier day
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    snapshots = con.execute("""SELECT snapshot_date_key, count(*) FROM mart.fact_nutrition
                               GROUP BY 1 ORDER BY 1""").fetchall()
    con.close()
    assert snapshots[0] == (20261120, first["fact"]) and len(snapshots) == 2

    from dashboard import app as dash_app
    data = dash_app.load_data(config.WAREHOUSE)
    app = dash_app.create_app(data)
    assert app.layout is not None
    facts = data["facts"]
    overview = dash_app.overview_figure(facts, "salt_100g", ["LB", "FR", "US"], hide_small=False)
    assert len(overview.data) == 3                              # one bar trace per market
    assert any("too few" in t for t in overview.data[0].text)   # 4 Lebanese per category < 30
    assert dash_app.overview_figure(facts, "salt_100g", ["LB"], hide_small=True).data[0].y.size == 0
    first_category = facts.sort_values("priority")["category_key"].iloc[0]
    assert len(dash_app.distribution_figure(facts, first_category).data) == 3
    assert len(dash_app.nutriscore_figure(facts, first_category).data) == 5   # grades A-E
    assert len(dash_app.top_products(facts, first_category)) == 4
