"""Source 1 (large file): the Open Food Facts full export, a tab-separated CSV.

The file is about 0.9 GB compressed and 9 GB uncompressed: far too big for
memory. Two steps:

1. download(): stream it to disk in 1 MB blocks and keep it untouched in the
   raw layer. The server's ETag is saved, so the next run asks "has it changed?"
   (If-None-Match) and skips the download when it has not (HTTP 304).
2. filter_countries(): read it back in chunks of CHUNK_ROWS rows, keep only the
   columns we need and the products sold in Lebanon or France, and append each
   chunk to one Parquet file in staging.

The CSV is not quoted the usual way: a field may contain a lone quote, so we
read it with quoting off (QUOTE_NONE) and skip the rare malformed line.
"""
import csv
import warnings
import gzip
import logging

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src import config
from src.extract.common import (load_state, make_session, new_run_id, raw_folder,
                                record_manifest, save_state, sha256_of_file)

log = logging.getLogger("extract.off_export")
SOURCE = "off_export"
FILE_NAME = "en.openfoodfacts.org.products.csv.gz"


def read_chunks(binary_file, chunk_rows=None, stats=None):
    """Yield DataFrames of chunk_rows rows from a gzipped export (file or stream).

    Malformed lines (more fields than the header) are skipped, but never silently:
    pandas warns for each one, and the count goes into stats["bad_lines"] so the
    run can log it and write it to the manifest.
    """
    wanted = set(config.EXPORT_COLUMNS)
    text = gzip.open(binary_file, mode="rt", encoding="utf-8", errors="replace")
    reader = pd.read_csv(
        text, sep="\t", dtype=str, quoting=csv.QUOTE_NONE, on_bad_lines="warn",
        usecols=lambda column: column in wanted,
        chunksize=chunk_rows or config.CHUNK_ROWS,
    )
    while True:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", pd.errors.ParserWarning)
            try:
                chunk = next(reader)
            except StopIteration:
                break
        bad = sum(str(w.message).count("Skipping line") for w in caught
                  if issubclass(w.category, pd.errors.ParserWarning))
        if stats is not None:
            stats["bad_lines"] = stats.get("bad_lines", 0) + bad
        yield chunk


def keep_our_countries(chunk: pd.DataFrame) -> pd.DataFrame:
    """Rows whose countries_tags contain en:lebanon or en:france."""
    pattern = "|".join(config.COUNTRIES.values())
    return chunk[chunk["countries_tags"].str.contains(pattern, na=False)]


def download(session=None, run_id=None, force=False):
    """Stream the export to the raw layer. Return its path, or None if unchanged."""
    session = session or make_session()
    run_id = run_id or new_run_id()
    state = load_state().get(SOURCE, {})
    headers = {} if force or "etag" not in state else {"If-None-Match": state["etag"]}

    with session.get(config.OFF_EXPORT_URL, headers=headers, stream=True,
                     timeout=config.TIMEOUT_SECONDS) as response:
        if response.status_code == 304:
            log.info("%s: unchanged since the last download (ETag %s)", SOURCE, state["etag"])
            return None
        response.raise_for_status()
        path = raw_folder(SOURCE, run_id) / FILE_NAME
        partial = path.with_suffix(".part")
        done = 0
        with open(partial, "wb") as f:
            for block in response.iter_content(chunk_size=1 << 20):
                f.write(block)
                done += len(block)
                if done % (100 << 20) < (1 << 20):
                    log.info("%s: %d MB downloaded", SOURCE, done >> 20)
        partial.rename(path)          # a half-finished download never looks complete
        etag = response.headers.get("ETag")

    full_state = load_state()
    full_state[SOURCE] = {"etag": etag, "run_id": run_id, "file": str(path)}
    save_state(full_state)
    return path


def filter_countries(raw_path, run_id):
    """Chunked pass over the raw export: write Lebanon and France rows to Parquet.

    Returns (rows read, rows kept, parquet path). Malformed lines skipped are
    counted, logged and saved in watermarks.json under off_export.bad_lines. The manifest line for the raw
    file is written here, because only this pass knows how many rows it holds.
    """
    out = config.STAGING_DIR / "off_export_lb_fr.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([(c, pa.string()) for c in config.EXPORT_COLUMNS])
    read = kept = 0
    stats = {"bad_lines": 0}
    with open(raw_path, "rb") as f, pq.ParquetWriter(out, schema) as writer:
        for chunk in read_chunks(f, stats=stats):
            read += len(chunk)
            # reindex adds any column missing from this export version, empty;
            # "string" makes every column text, with <NA> for missing values
            ours = keep_our_countries(chunk).reindex(columns=config.EXPORT_COLUMNS).astype("string")
            kept += len(ours)
            if len(ours):
                writer.write_table(pa.Table.from_pandas(ours, schema=schema, preserve_index=False))
            log.info("%s: %d rows read, %d kept", SOURCE, read, kept)
    record_manifest(run_id, SOURCE, config.OFF_EXPORT_URL, raw_path, read, sha256_of_file(raw_path))
    if stats["bad_lines"]:
        log.warning("%s: %d malformed lines skipped", SOURCE, stats["bad_lines"])
    state = load_state()                       # kept next to the ETag of this export
    state.setdefault(SOURCE, {})["bad_lines"] = stats["bad_lines"]
    save_state(state)
    return read, kept, out


def extract(session=None, run_id=None, force=False):
    run_id = run_id or new_run_id()
    raw_path = download(session, run_id, force)
    if raw_path is None:
        return None
    return filter_countries(raw_path, run_id)


def sample_from_stream(session=None, chunks=1):
    """Proposal proof without the 0.9 GB download: stream the export and read
    only its first chunks. Nothing is saved; the real pipeline uses extract()."""
    session = session or make_session()
    with session.get(config.OFF_EXPORT_URL, stream=True, timeout=config.TIMEOUT_SECONDS) as response:
        response.raise_for_status()
        response.raw.decode_content = False        # we gunzip ourselves
        read, frames = 0, []
        for i, chunk in enumerate(read_chunks(response.raw)):
            read += len(chunk)
            frames.append(keep_our_countries(chunk))
            if i + 1 >= chunks:
                break
    return read, pd.concat(frames).reindex(columns=config.EXPORT_COLUMNS)
