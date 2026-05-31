#!/usr/bin/env python3
"""Create a smaller TSV edge file from the full Twitter MPI-SWS graph.

The MPI-SWS source is a large gzipped ASCII file where each line has two user IDs.
By default this script assumes: first_user follows second_user.
"""
from __future__ import annotations

import argparse
import gzip
import io
import re
import zipfile
from pathlib import Path
from typing import Iterator, TextIO

EDGE_RE = re.compile(r"^\s*(\d+)\s+(\d+)\s*$")


def open_text(path: Path) -> TextIO:
    suffix = path.suffix.lower()
    if suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", errors="ignore")
    if suffix == ".zip":
        archive = zipfile.ZipFile(path)
        members = [m for m in archive.namelist() if not m.endswith("/")]
        if not members:
            raise ValueError(f"No files found inside {path}")
        return io.TextIOWrapper(archive.open(members[0]), encoding="utf-8", errors="ignore")
    return path.open("r", encoding="utf-8", errors="ignore")


def main() -> int:
    parser = argparse.ArgumentParser(description="Sample first N valid graph edges from a large edge-list file.")
    parser.add_argument("--input", required=True, help="Raw .gz, .zip, or plain text edge file.")
    parser.add_argument("--output", default="data/twitter_edges_sample.tsv")
    parser.add_argument("--limit", type=int, default=100000, help="Number of valid edges to keep.")
    parser.add_argument("--reverse", action="store_true", help="Use if raw format is followed_user<TAB>follower_user.")
    args = parser.parse_args()

    input_path = Path(args.input)
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    kept = 0
    with open_text(input_path) as fh, output_path.open("w", encoding="utf-8") as out:
      out.write("# follower_id<TAB>followed_id\n")
      for line in fh:
          stripped = line.strip()
          if not stripped or stripped.startswith("#") or stripped.startswith("%"):
              continue
          match = EDGE_RE.match(stripped.replace(",", "\t"))
          if not match:
              continue
          a, b = match.group(1), match.group(2)
          if a == b:
              continue
          src, dst = (b, a) if args.reverse else (a, b)
          out.write(f"{src}\t{dst}\n")
          kept += 1
          if kept >= args.limit:
              break

    print(f"Wrote {kept} clean edges to {output_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
