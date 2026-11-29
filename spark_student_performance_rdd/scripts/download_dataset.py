#!/usr/bin/env python3
"""Download the original UCI Student Performance CSV files (no generated rows)."""
from pathlib import Path
from urllib.request import urlretrieve
import zipfile, tempfile, shutil

OUT = Path("data/raw")
OUT.mkdir(parents=True, exist_ok=True)
UCI_ZIP = "https://archive.ics.uci.edu/static/public/320/student+performance.zip"
MIRROR = "https://raw.githubusercontent.com/MakroMB/student-performance-analysis/main/data/"

def download(url, dest):
    print("Downloading:", url)
    urlretrieve(url, dest)

def main():
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        archive = tmp / "student-performance.zip"
        try:
            download(UCI_ZIP, archive)
            with zipfile.ZipFile(archive) as z:
                # UCI distributes an outer archive containing student.zip.
                names = z.namelist()
                inner = next((n for n in names if n.lower().endswith("student.zip")), None)
                if inner:
                    nested = tmp / "student.zip"
                    nested.write_bytes(z.read(inner))
                    with zipfile.ZipFile(nested) as zi:
                        for name in ("student-mat.csv", "student-por.csv"):
                            member = next(n for n in zi.namelist() if n.endswith(name))
                            (OUT / name).write_bytes(zi.read(member))
                else:
                    for name in ("student-mat.csv", "student-por.csv"):
                        member = next(n for n in names if n.endswith(name))
                        (OUT / name).write_bytes(z.read(member))
        except Exception as exc:
            print("Official archive download failed:", exc)
            print("Trying an unchanged convenience mirror of the UCI files.")
            for name in ("student-mat.csv", "student-por.csv"):
                download(MIRROR + name, OUT / name)

    expected = {"student-mat.csv": 395, "student-por.csv": 649}
    for name, rows in expected.items():
        p = OUT / name
        if not p.exists():
            raise SystemExit(f"Missing {p}")
        actual = sum(1 for _ in p.open(encoding="utf-8")) - 1
        if actual != rows:
            raise SystemExit(f"{name}: expected {rows} data rows, found {actual}")
        print(f"Verified {name}: {actual} original data rows")
    print("Dataset files ready in", OUT)

if __name__ == "__main__":
    main()
