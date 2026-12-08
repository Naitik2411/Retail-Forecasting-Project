"""Extract only required official competition CSVs; never overwrite different inputs."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shutil
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Sequence

REQUIRED = {
    "sales_train_evaluation.csv": {"store_id", "item_id", "d_1"},
    "calendar.csv": {"d", "date"},
    "train.csv": {"store_nbr", "item_nbr", "date", "unit_sales"},
    "transactions.csv": {"store_nbr", "date", "transactions"},
}


def validate_header(path: Path, expected: set[str]) -> None:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        header = next(csv.reader(stream), [])
    if not expected.issubset(header) or len(header) != len(set(header)):
        raise ValueError(f"{path}: missing {sorted(expected - set(header))} or duplicate headers")


def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def _install(staged: Path, destination: Path, filename: str) -> Path:
    validate_header(staged, REQUIRED[filename])
    destination.mkdir(parents=True, exist_ok=True)
    target = destination / filename
    if target.exists():
        if target.is_symlink() or not target.is_file() or target.stat().st_size != staged.stat().st_size or digest(target) != digest(staged):
            raise FileExistsError(f"Existing input differs; move it aside explicitly: {target}")
    else:
        # Same filesystem (temporary staging is under destination); exclusive open
        # protects an existing input even if two extraction processes race.
        try:
            with target.open("xb") as out:
                try:
                    with staged.open("rb") as source:
                        shutil.copyfileobj(source, out, 1024 * 1024)
                except BaseException:
                    out.close()
                    target.unlink(missing_ok=True)
                    raise
        except FileExistsError:
            raise
    return target


def _find(names: list[str], filename: str, required: bool = True) -> str | None:
    matches = [name for name in names if PurePosixPath(name).name == filename and not name.endswith("/")]
    if len(matches) > 1:
        raise ValueError(f"Ambiguous archive member: {filename}")
    if not matches:
        if required:
            raise FileNotFoundError(filename)
        return None
    return matches[0]


def _zip_copy(archive: zipfile.ZipFile, member: str, output: Path) -> None:
    with archive.open(member) as source, output.open("xb") as out:
        shutil.copyfileobj(source, out, 1024 * 1024)


def _seven_zip(archive: Path, filename: str, folder: Path) -> Path:
    try:
        import py7zr
    except ImportError as exc:
        raise RuntimeError("Install py7zr>=1,<2 to extract Favorita nested archives") from exc
    folder.mkdir()
    with py7zr.SevenZipFile(archive, "r") as source:
        member = _find(source.getnames(), filename)
        path = PurePosixPath(member)
        if path.is_absolute() or ".." in path.parts or chr(92) in member or ":" in member:
            raise ValueError(f"Unsafe archive member: {member}")
        source.extract(path=folder, targets=[member])
    result = folder.joinpath(*path.parts)
    if not result.resolve().is_relative_to(folder.resolve()) or result.is_symlink() or not result.is_file():
        raise ValueError(f"Invalid extracted file: {member}")
    return result


def extract_walmart(archive: Path, destination: Path) -> list[Path]:
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination) as tmp, zipfile.ZipFile(archive) as source:
        staged = []
        for filename in ("sales_train_evaluation.csv", "calendar.csv"):
            path = Path(tmp) / filename
            _zip_copy(source, _find(source.namelist(), filename), path)
            validate_header(path, REQUIRED[filename])
            staged.append((path, filename))
        return [_install(path, destination, name) for path, name in staged]


def extract_favorita(archive: Path, destination: Path) -> list[Path]:
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination) as tmp:
        folder = Path(tmp)
        if archive.suffix.lower() == ".7z":
            return [_install(_seven_zip(archive, "train.csv", folder / "train"), destination, "train.csv")]
        with zipfile.ZipFile(archive) as source:
            result = []
            for name in ("train.csv", "transactions.csv"):
                plain = _find(source.namelist(), name, required=False)
                nested = _find(source.namelist(), name + ".7z", required=False)
                if plain and nested:
                    raise ValueError(f"Ambiguous input: both CSV and nested archive for {name}")
                if plain:
                    path = folder / name
                    _zip_copy(source, plain, path)
                elif nested:
                    packed = folder / (name + ".7z")
                    _zip_copy(source, nested, packed)
                    path = _seven_zip(packed, name, folder / (name + ".unpacked"))
                elif name == "transactions.csv":
                    continue
                else:
                    raise FileNotFoundError(name)
                result.append(_install(path, destination, name))
            return result


def write_manifest(archives: Sequence[Path], files: Sequence[Path], destination: Path) -> None:
    def describe(path: Path, hashed: bool) -> dict:
        stat = path.stat()
        result = {"name": path.name, "bytes": stat.st_size,
                  "modified_utc": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()}
        if hashed:
            result["sha256"] = digest(path)
        return result
    manifest = {"created_utc": datetime.now(timezone.utc).isoformat(),
                "archives": [describe(p, False) for p in archives],
                "files": [dict(describe(p, True), retailer=p.parent.name) for p in files]}
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=destination.parent, delete=False) as out:
        tmp = Path(out.name)
        json.dump(manifest, out, indent=2)
        out.write("\n")
    try:
        tmp.replace(destination)
    finally:
        tmp.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--walmart", type=Path, required=True)
    parser.add_argument("--favorita", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()
    files = extract_walmart(args.walmart, args.data_dir / "raw/walmart")
    files += extract_favorita(args.favorita, args.data_dir / "raw/favorita")
    write_manifest([args.walmart, args.favorita], files, args.data_dir / "source_manifest.json")
    print("Validated:", *(str(p) for p in files), sep="\n")


if __name__ == "__main__":
    main()
