"""Prepare the first 150 variant-9 vacancies from the HW6 Silver Iceberg table."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from datetime import date, datetime
from pathlib import Path


ROOT = Path(__file__).absolute().parent
FIELDS = ["source", "vacancy_id", "published_at", "name", "description", "role", "vid"]
MOBILE_TITLE = re.compile(
    r"(^|[^a-zа-яё])(android|ios|flutter|mobile|мобильн[а-яё]*)([^a-zа-яё]|$)"
    r"|react\s+native|kotlin\s+multiplatform",
    re.IGNORECASE,
)
ROLE = "Программист, разработчик"
SOURCE_LIMIT = 150


def json_default(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(f"Unsupported JSON value: {type(value).__name__}")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def discover_lake(path: Path | None) -> Path:
    if path is None and os.getenv("ICEBERG_LAKE_DIR", "").strip():
        path = Path(os.environ["ICEBERG_LAKE_DIR"])
    if path:
        lake = path if (path / "catalog.db").is_file() else path / "lake"
        if not (lake / "catalog.db").is_file():
            raise FileNotFoundError(f"Iceberg catalog.db not found below {path}")
        return lake

    candidates = sorted(ROOT.glob("runs/*/lake/catalog.db"))
    if len(candidates) != 1:
        raise RuntimeError(
            "Set --lake to the restored HW6 lake directory; expected exactly one "
            f"catalog under {ROOT / 'runs'}, found {len(candidates)}."
        )
    return candidates[0].parent


def read_from_iceberg(lake: Path):
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog(
        "local",
        type="sql",
        uri=f"sqlite:///{(lake / 'catalog.db').as_posix()}",
        warehouse=(lake / "warehouse").as_uri(),
    )
    table = catalog.load_table("silver.vacancies")
    snapshot = table.current_snapshot()
    rows = table.scan(selected_fields=FIELDS).to_arrow().to_pylist()
    return rows, snapshot.snapshot_id if snapshot else None


def read_from_parquet(parquet_dir: Path):
    import pyarrow.dataset as ds

    dataset = ds.dataset(parquet_dir, format="parquet", partitioning="hive")
    schema_names = set(dataset.schema.names)
    selected = [name for name in FIELDS if name in schema_names]
    metadata_dir = parquet_dir.parent / "metadata"
    metadata_files = list(metadata_dir.glob("*.metadata.json"))
    snapshot_id = None
    if metadata_files:
        latest = max(
            metadata_files,
            key=lambda path: int(path.name.split("-", 1)[0]),
        )
        snapshot_id = json.loads(latest.read_text(encoding="utf-8"))["current-snapshot-id"]
    return dataset.to_table(columns=selected).to_pylist(), snapshot_id


def is_variant_vacancy(row: dict) -> bool:
    if row.get("role") != ROLE:
        return False
    return bool(MOBILE_TITLE.search(row.get("name") or ""))


def sort_key(row: dict):
    published = row.get("published_at")
    if isinstance(published, datetime):
        published = published.date()
    if isinstance(published, str):
        published = date.fromisoformat(published[:10])
    if published is None:
        published = date.min
    return published, int(row["vacancy_id"])


def prepare(rows: list[dict], snapshot_id, archive: Path | None):
    variant_rows = [row for row in rows if is_variant_vacancy(row)]
    variant_rows.sort(key=sort_key, reverse=True)

    seen_descriptions: set[str] = set()
    deduplicated = []
    duplicate_count = 0
    for row in variant_rows:
        description = row.get("description") or ""
        if description in seen_descriptions:
            duplicate_count += 1
            continue
        seen_descriptions.add(description)
        deduplicated.append(row)

    selected = deduplicated[:SOURCE_LIMIT]
    if len(selected) < SOURCE_LIMIT:
        raise ValueError(f"Only {len(selected)} unique variant vacancies are available.")

    if len({int(row["vacancy_id"]) for row in selected}) != SOURCE_LIMIT:
        raise ValueError("Selected vacancies contain repeated vacancy_id values.")

    output = []
    for row in selected:
        output.append(
            {
                "source": row.get("source") or "unknown",
                "vacancy_id": int(row["vacancy_id"]),
                "vid": row.get("vid") or f"{row.get('source', 'unknown')}:{row['vacancy_id']}",
                "published_at": row["published_at"].isoformat()
                if hasattr(row["published_at"], "isoformat")
                else str(row["published_at"])[:10],
                "name": row["name"] or "",
                "description": row.get("description") or "",
            }
        )

    report = {
        "source_table": "silver.vacancies",
        "variant": "9 - мобильные разработчики (ДЗ №6)",
        "source_rows_scanned": len(rows),
        "variant_rows_before_description_deduplication": len(variant_rows),
        "duplicate_descriptions_removed": duplicate_count,
        "unique_variant_rows": len(deduplicated),
        "selected_rows": len(output),
        "selection_order": [
            "published_at DESC",
            "numeric vacancy_id DESC for equal publication dates",
            "keep the first exact description occurrence",
            "take the first 150 rows",
        ],
        "selected_date_range": {
            "newest": output[0]["published_at"],
            "oldest": output[-1]["published_at"],
        },
        "selected_ids_unique": len({item["vacancy_id"] for item in output}) == len(output),
        "selected_descriptions_unique": len(
            {item["description"] for item in output}
        )
        == len(output),
        "silver_snapshot_id": snapshot_id,
        "source_archive": archive.name if archive else None,
        "source_archive_sha256": sha256(archive) if archive else None,
        "decision_backend": "regex fallback; long-description comparison is waived by assignment",
    }
    return output, report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", type=Path, help="Restored HW6 lake directory")
    parser.add_argument(
        "--silver-parquet",
        type=Path,
        help="Direct Silver Parquet directory (used when preparing from an archive extract)",
    )
    parser.add_argument("--source-archive", type=Path, help="Optional archive for provenance hash")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "data")
    args = parser.parse_args()

    if args.lake and args.silver_parquet:
        parser.error("Use only one source option.")
    if args.silver_parquet:
        rows, snapshot_id = read_from_parquet(args.silver_parquet)
    else:
        rows, snapshot_id = read_from_iceberg(discover_lake(args.lake))

    output, report = prepare(rows, snapshot_id, args.source_archive)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    with (args.output_dir / "source_vacancies.jsonl").open("w", encoding="utf-8") as stream:
        for row in output:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")
    (args.output_dir / "source_selection.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=json_default) + "\n",
        encoding="utf-8",
    )
    print(json.dumps(report, ensure_ascii=False, indent=2, default=json_default))


if __name__ == "__main__":
    main()
