"""Send the prepared vacancy batch to Kafka, one JSON message at a time."""
from __future__ import annotations

import json
import os
from pathlib import Path

from kafka import KafkaProducer

from validation import validate_message
from common import EXPECTED_MESSAGES, KAFKA_BOOTSTRAP, VACANCIES_TOPIC, display_path, utc_now, write_event

ROOT = Path(__file__).absolute().parent
SOURCE = Path(os.getenv("SOURCE_FILE", ROOT / "data" / "source_vacancies.jsonl"))


def main():
    rows = [json.loads(line) for line in SOURCE.read_text(encoding="utf-8").splitlines() if line.strip()]
    if len(rows) != EXPECTED_MESSAGES:
        raise ValueError(f"Expected {EXPECTED_MESSAGES} vacancies in {SOURCE}")
    if len({row["vacancy_id"] for row in rows}) != len(rows):
        raise ValueError("Source file contains duplicate vacancy_id values.")

    write_event(
        "producer_events.jsonl",
        event="producer_started",
        count=len(rows),
        source=display_path(SOURCE),
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        acks="all",
        retries=5,
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
    )
    try:
        for index, row in enumerate(rows, start=1):
            message = {
                "vacancy_id": int(row["vacancy_id"]),
                "name": row["name"],
                "description": row["description"],
                "sent_at": utc_now(),
            }
            validate_message(message, "vacancies")
            metadata = producer.send(
                VACANCIES_TOPIC,
                key=message["vacancy_id"],
                value=message,
            ).get(timeout=30)
            write_event(
                "producer_events.jsonl",
                event="sent",
                index=index,
                vacancy_id=message["vacancy_id"],
                topic=metadata.topic,
                partition=metadata.partition,
                offset=metadata.offset,
                sent_at=message["sent_at"],
            )
        producer.flush(timeout=30)
    finally:
        producer.close(timeout=30)

    write_event("producer_events.jsonl", event="producer_complete", count=len(rows))
    print(f"Отправлено в Kafka: {len(rows)} вакансий, topic={VACANCIES_TOPIC}")


if __name__ == "__main__":
    main()
