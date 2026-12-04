# Owner: Pradyumna
# Status: starter file; implementation pending.
# Extract only the competition inputs the team uses.
# Input: The two competition ZIP paths supplied by the operator.
# Output: data/raw/walmart/, data/raw/favorita/ and data/source_manifest.json.
# TODO: Unpack nested Favorita .7z files. Record source filenames, sizes and dates. Validate required CSV headers and leave existing raw files intact on retries.

from __future__ import annotations

from pathlib import Path
from typing import Sequence


def extract_walmart(archive: Path, destination: Path) -> list[Path]:
    """Extract and validate the M5 sales and calendar CSVs; return their paths."""
    raise NotImplementedError("extract_walmart is a project starter.")


def extract_favorita(archive: Path, destination: Path) -> list[Path]:
    """Unpack the inner train.csv.7z, validate item-level sales headers and return the
    extracted paths."""
    raise NotImplementedError("extract_favorita is a project starter.")


def write_manifest(archives: Sequence[Path], files: Sequence[Path], destination: Path) -> None:
    """Record source names, extracted file sizes and extraction dates after successful
    validation."""
    raise NotImplementedError("write_manifest is a project starter.")


def main() -> None:
    """Read archive paths from the CLI and extract both retailers into the configured raw
    data directory."""
    raise NotImplementedError("main is a project starter.")


if __name__ == "__main__":
    main()
