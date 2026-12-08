"""Run the whole pipeline: extract -> stage -> load -> data tests, one line per step in mart.run_log.

    python run_pipeline.py                  everything (export downloaded only if it changed)
    python run_pipeline.py --skip-extract   rebuild staging and the warehouse from data/raw/
    python run_pipeline.py --tests-only     only run the data tests on the current warehouse
    python run_pipeline.py --api-pages 5    cap the search pages per country (default in config)
    python run_pipeline.py --product-reads 3000   read more products by barcode this run
    python run_pipeline.py --full-api       ignore the search watermarks once (full re-pull)
    python run_pipeline.py --skip-extract --snapshot-date 2026-11-24
                                            rebuild the snapshot of an earlier day (default: today)

The API watermarks are written only after the load succeeds (step commit_watermarks),
so a failed staging or load step never skips data on the next run.
A step that fails is logged with its error and stops the run. One exception:
when every search service fails, the run goes on with the export (see off_api).
A data test of severity "stop" that fails makes the run fail (exit code 1);
results of every test are in mart.data_test_results.
"""
import argparse
import csv
import logging
from datetime import date, datetime, timezone

from src import config
from src.extract import off_api, off_export, usda_fdc
from src.extract.common import make_session, new_run_id
from src.load import warehouse
from src.quality import data_tests
from src.transform import staging

log = logging.getLogger("pipeline")


def records_extracted(run_id, step):
    """Records an extract step saved in this run, from data/raw/manifest.csv."""
    source = {"extract_off_export": "off_export", "extract_off_api": "off_api",
              "extract_usda": "usda_fdc"}.get(step)
    manifest = config.RAW_DIR / "manifest.csv"
    if not source or not manifest.exists():
        return None
    with open(manifest, newline="", encoding="utf-8") as f:
        return sum(int(r["records"] or 0) for r in csv.DictReader(f)
                   if r["run_id"] == run_id and r["source"] == source)


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--skip-extract", action="store_true")
    parser.add_argument("--tests-only", action="store_true",
                        help="only run the data tests on the current warehouse")
    parser.add_argument("--api-pages", type=int, default=None)
    parser.add_argument("--full-api", action="store_true",
                        help="ignore the watermarks: pull every search page again (once, or after a problem)")
    parser.add_argument("--product-reads", type=int, default=None,
                        help="products read by barcode this run (default config.OFF_PRODUCT_READS_MAX)")
    parser.add_argument("--snapshot-date", type=date.fromisoformat, default=None,
                        help="YYYY-MM-DD: the day this run loads as its snapshot (default: today)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    run_id = new_run_id()
    steps = []
    if args.tests_only:
        steps = [("data_tests", lambda con: data_tests.run(con, run_id))]
    elif not args.skip_extract:
        session = make_session()
        steps += [
            ("extract_off_export", lambda con: off_export.extract(session, run_id)),
            ("extract_off_api", lambda con: off_api.extract(session, run_id, max_pages=args.api_pages,
                                                           max_reads=args.product_reads,
                                                           full=args.full_api)),
            ("extract_usda", lambda con: usda_fdc.extract(session, run_id)),
        ]
    if not args.tests_only:
        steps += [("stage", staging.build),
                  ("load", lambda con: warehouse.load(con, args.snapshot_date))]
        if not args.skip_extract:          # watermarks move only once the load has succeeded
            steps += [("commit_watermarks", lambda con: off_api.commit_watermarks())]
        steps += [("data_tests", lambda con: data_tests.run(con, run_id))]

    con = staging.connect()
    try:
        for name, step in steps:
            started = now()
            try:
                result = step(con)
            except Exception as error:
                warehouse.log_step(con, run_id, name, started, now(), "failed", message=repr(error))
                log.exception("step %s failed", name)
                raise
            numbers = [v for v in result.values() if isinstance(v, int)] if isinstance(result, dict) else []
            rows = sum(numbers) if numbers else records_extracted(run_id, name)
            warehouse.log_step(con, run_id, name, started, now(), "ok", rows,
                               message=str(result)[:500] if result is not None else None)
        log.info("run %s finished", run_id)
    finally:
        con.close()


if __name__ == "__main__":
    main()
