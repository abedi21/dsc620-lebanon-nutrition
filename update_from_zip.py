"""Install a new version of the project from a zip, safely.

    python update_from_zip.py "C:\\path\\to\\nutrition_FULL_project.zip"

Writes every file of the zip into this folder, overwriting files with the same
name. It never deletes anything and never touches .env, .venv or data/, so your
key, your environment and your downloads stay. Prints each file it writes.
"""
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROTECTED = {".env", ".venv", "data"}


def main(zip_path):
    written = 0
    with zipfile.ZipFile(zip_path) as archive:
        for info in archive.infolist():
            if info.is_dir():
                continue
            parts = Path(info.filename).parts
            if parts and parts[0] == HERE.name:          # the zip holds a top folder: drop it
                parts = parts[1:]
            if not parts or parts[0] in PROTECTED or ".." in parts:
                continue
            target = HERE.joinpath(*parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(archive.read(info))
            print("updated", target.relative_to(HERE))
            written += 1
    print(f"\n{written} files written. Nothing deleted; .env, .venv and data/ untouched.")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
