"""Unit tests for the data tests: each severity behaves as documented."""
import json
from datetime import date

import pytest

from src.load import warehouse
from src.quality import data_tests
from tests.test_transform import built, isolated_data   # noqa: F401  (pytest fixtures)


def results(con):
    return dict(con.execute("""SELECT test, status FROM mart.data_test_results""").fetchall())


def loaded(con):
    warehouse.load(con, date(2026, 11, 24))
    return con


def test_there_are_at_least_eight_tests_with_every_severity():
    all_tests = data_tests.tests()
    assert len(all_tests) >= 8
    assert {t.severity for t in all_tests} == {"stop", "quarantine", "warn"}
    assert len({t.name for t in all_tests}) == len(all_tests)


def test_clean_load_passes_every_stop_test_except_the_missing_categories(built):
    con = loaded(built[0])
    # the small fixture only has 3 of the 8 categories: the mapping test must catch it
    with pytest.raises(data_tests.DataTestFailure, match="^stop tests failed: mapping_exists_on_both_sides$"):
        data_tests.run(con, "r1")
    status = results(con)
    assert status["fact_relationships"] == "pass"
    assert status["fact_grain_is_unique"] == "pass"
    assert status["export_api_join_no_duplicates"] == "pass"
    assert status["impossible_values_quarantined"] == "quarantined"     # the 120 g sugar product
    assert status["usda_outside_mapping_quarantined"] == "quarantined"  # the ice cream
    assert status["minimum_sample_per_market_category"] == "warn"       # tiny fixture


def test_fact_row_pointing_to_a_missing_product_stops_the_run(built):
    con = loaded(built[0])
    con.execute("DELETE FROM mart.dim_product WHERE product_key = 'FDC:1'")
    with pytest.raises(data_tests.DataTestFailure) as error:
        data_tests.run(con, "r2")
    assert "fact_relationships" in str(error.value)
    examples = json.loads(con.execute("""SELECT examples FROM mart.data_test_results
                                         WHERE test = 'fact_relationships'""").fetchone()[0])
    assert examples[0]["missing"] == "product"


def test_quarantined_value_that_reaches_the_fact_table_stops_the_run(built):
    con = loaded(built[0])
    con.execute("UPDATE mart.fact_nutrition SET sugars_100g = 150 WHERE product_key = 'FDC:1'")
    with pytest.raises(data_tests.DataTestFailure, match="no_quarantined_value_in_fact"):
        data_tests.run(con, "r3")


def test_long_store_codes_are_normal_but_a_padded_short_code_is_not(built):
    con = loaded(built[0])
    con.execute("""INSERT INTO mart.dim_product VALUES
                   ('OFF:200123456789012345', '200123456789012345', 'Store code', 'X', 'open_food_facts')""")
    with pytest.raises(data_tests.DataTestFailure):          # the small fixture also lacks categories
        data_tests.run(con, "r4")
    assert results(con)["barcodes_normalized"] == "pass"
    con.execute("""INSERT INTO mart.dim_product VALUES
                   ('OFF:05281', '05281', 'Bad', 'X', 'open_food_facts')""")
    with pytest.raises(data_tests.DataTestFailure, match="barcodes_normalized"):
        data_tests.run(con, "r5")


def test_row_counts_add_up_and_a_lost_row_is_caught(built):
    con = loaded(built[0])
    counts = dict(con.execute("SELECT step, rows FROM staging.row_counts").fetchall())
    assert counts["rows checked by the rules"] == counts["  quarantined by a rule"] + counts["rows staged"]
    with pytest.raises(data_tests.DataTestFailure):            # the fixture lacks categories
        data_tests.run(con, "r6")
    assert results(con)["row_counts_add_up"] == "pass"
    con.execute("DELETE FROM mart.fact_nutrition WHERE product_key = 'FDC:1'")    # a row goes missing
    with pytest.raises(data_tests.DataTestFailure, match="row_counts_add_up"):
        data_tests.run(con, "r7")
