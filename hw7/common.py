"""Shared configuration and Iceberg helpers for the HW7 streaming services."""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import load_catalog

ROOT = Path(__file__).absolute().parent
RESULTS = ROOT / "results"
RESULTS.mkdir(parents=True, exist_ok=True)

VACANCIES_TOPIC = os.getenv("VACANCIES_TOPIC", "vacancies")
ANSWERS_TOPIC = os.getenv("ANSWERS_TOPIC", "answers")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
EXPECTED_MESSAGES = int(os.getenv("EXPECTED_MESSAGES", "150"))
GROUP_ID = os.getenv("DECISION_GROUP_ID", "hw7-decision-v1")
SINK_GROUP_ID = os.getenv("SINK_GROUP_ID", "hw7-iceberg-sink-v1")

ANSWER_SCHEMA = pa.schema(
    [
        pa.field("vacancy_id", pa.int64(), nullable=False),
        pa.field("grade", pa.string(), nullable=False),
        pa.field("work_format", pa.string(), nullable=False),
        pa.field("model", pa.string(), nullable=False),
        pa.field("answered_at", pa.string(), nullable=False),
    ]
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def display_path(path: Path | str) -> str:
    candidate = Path(path)
    try:
        return candidate.resolve().relative_to(ROOT.resolve()).as_posix()
    except ValueError:
        return str(path)


def write_event(filename: str, **event) -> None:
    event = {"timestamp": utc_now(), **event}
    path = RESULTS / filename
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(event, ensure_ascii=False) + "\n")
        stream.flush()


def locate_lake() -> Path:
    configured = os.getenv("ICEBERG_LAKE_DIR", "").strip()
    if configured:
        path = Path(configured)
        lake = path if (path / "catalog.db").is_file() else path / "lake"
        if not (lake / "catalog.db").is_file():
            raise FileNotFoundError(f"Iceberg catalog.db not found below {path}")
        return lake

    candidates = sorted(ROOT.glob("runs/*/lake/catalog.db"))
    if len(candidates) != 1:
        raise RuntimeError(
            "Set ICEBERG_LAKE_DIR or restore one HW6 archive below runs/<run-id>/lake; "
            f"found {len(candidates)} catalogs."
        )
    return candidates[0].parent


def load_hw6_catalog():
    lake = locate_lake()
    catalog = load_catalog(
        "local",
        type="sql",
        uri=f"sqlite:///{(lake / 'catalog.db').as_posix()}",
        warehouse=(lake / "warehouse").as_uri(),
    )
    return catalog, lake


def get_answers_table():
    from pyiceberg.exceptions import NoSuchTableError

    catalog, lake = load_hw6_catalog()
    catalog.create_namespace_if_not_exists("hw7")
    try:
        table = catalog.load_table("hw7.answers")
    except NoSuchTableError:
        table = catalog.create_table("hw7.answers", schema=ANSWER_SCHEMA)
    return table, lake
