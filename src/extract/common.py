"""Helpers every extractor uses: an HTTP session, the raw layer, the manifest, the state."""
import csv
import hashlib
import json
import logging
import os
import re
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src import config

load_dotenv(config.ROOT / ".env")
log = logging.getLogger("extract")

MANIFEST_FIELDS = ["run_id", "source", "url", "extracted_at_utc", "records", "file", "sha256"]


def make_session() -> requests.Session:
    """A session with an honest User-Agent and automatic retries.

    Retries cover rate limits (429) and server errors (5xx), with exponential
    backoff (2 s, 4 s, 8 s...) and respect for the server's Retry-After header.
    POST is retried too: the USDA search is a read, so repeating it is safe.
    """
    contact = os.getenv("CONTACT_EMAIL", "not-set")
    session = requests.Session()
    session.headers["User-Agent"] = (
        f"DSC620-LAU-student-pipeline/0.1 (course project; contact: {contact})"
    )
    retry = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "HEAD", "POST"],
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def redact(url: str) -> str:
    """Hide the API key before a URL is written anywhere (manifest, logs)."""
    return re.sub(r"(api_key=)[^&]+", r"\1***", url)


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def raw_folder(source: str, run_id: str):
    """data/raw/<source>/<run_id>/ : each run writes its own folder and never edits an old one."""
    folder = config.RAW_DIR / source / run_id
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def save_raw(path, content: bytes) -> str:
    """Write the response bytes exactly as received; return their SHA-256."""
    path.write_bytes(content)
    return hashlib.sha256(content).hexdigest()


def sha256_of_file(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def record_manifest(run_id, source, url, path, records, sha256) -> None:
    """Append one line per raw file to data/raw/manifest.csv."""
    manifest = config.RAW_DIR / "manifest.csv"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    is_new = not manifest.exists()
    with manifest.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=MANIFEST_FIELDS)
        if is_new:
            writer.writeheader()
        writer.writerow({
            "run_id": run_id,
            "source": source,
            "url": redact(url),
            "extracted_at_utc": utc_now_iso(),
            "records": records,
            "file": str(path.relative_to(config.ROOT)),
            "sha256": sha256,
        })
    log.info("%s: saved %s (%s records)", source, path.name, records)


def load_state() -> dict:
    path = config.STATE_DIR / "watermarks.json"
    return json.loads(path.read_text()) if path.exists() else {}


def save_state(state: dict) -> None:
    config.STATE_DIR.mkdir(parents=True, exist_ok=True)
    (config.STATE_DIR / "watermarks.json").write_text(json.dumps(state, indent=2))
