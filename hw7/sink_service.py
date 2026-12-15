"""Consume answers from Kafka and append them idempotently to Iceberg."""
from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
from kafka import KafkaConsumer

from validation import validate_message
from common import (
    ANSWERS_TOPIC,
    ANSWER_SCHEMA,
    EXPECTED_MESSAGES,
    KAFKA_BOOTSTRAP,
    SINK_GROUP_ID,
    display_path,
    get_answers_table,
    write_event,
)


def existing_ids(table) -> set[int]:
    arrow = table.scan(selected_fields=["vacancy_id"]).to_arrow()
    return {int(value) for value in arrow.column("vacancy_id").to_pylist()}


def main():
    table, lake = get_answers_table()
    known_ids = existing_ids(table)
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        group_id=SINK_GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=50,
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        client_id="hw7-iceberg-sink",
    )
    consumer.subscribe([ANSWERS_TOPIC])
    source_path = Path(__file__).resolve().parent / "data/source_vacancies.jsonl"
    source_ids = {json.loads(line)["vacancy_id"] for line in source_path.read_text(encoding="utf-8").splitlines() if line.strip()}
    if len(source_ids) != EXPECTED_MESSAGES or not known_ids <= source_ids:
        raise ValueError("Unexpected source or existing Iceberg IDs")
    consumed = 0
    written = 0
    write_event(
        "sink_events.jsonl",
        event="sink_started",
        consumer_group=SINK_GROUP_ID,
        expected_messages=EXPECTED_MESSAGES,
        existing_iceberg_rows=len(known_ids),
        iceberg_table="hw7.answers",
        iceberg_lake=display_path(lake),
    )
    print(
        f"Приёмник запущен. table=hw7.answers, existing_rows={len(known_ids)}",
        flush=True,
    )

    try:
        while len(known_ids) < EXPECTED_MESSAGES:
            batches = consumer.poll(timeout_ms=1000, max_records=50)
            if not batches:
                continue

            messages = [
                (tp, message)
                for tp, values in batches.items()
                for message in values
            ]
            to_append = []
            skipped_duplicates = 0
            for tp, message in messages:
                answer = validate_message(message.value, "answers")
                if answer["vacancy_id"] not in source_ids:
                    raise ValueError("Answer ID not in source")
                row = {
                    "vacancy_id": int(answer["vacancy_id"]),
                    "grade": str(answer["grade"]),
                    "work_format": str(answer["work_format"]),
                    "model": str(answer["model"]),
                    "answered_at": str(answer["answered_at"]),
                }
                if row["vacancy_id"] in known_ids:
                    skipped_duplicates += 1
                else:
                    to_append.append(row)
                    known_ids.add(row["vacancy_id"])

            # Iceberg append completes before Kafka offsets are committed. If this
            # process stops between those operations, replayed IDs are skipped.
            if to_append:
                arrow = pa.Table.from_pylist(to_append, schema=ANSWER_SCHEMA)
                table.append(arrow)
                written += len(to_append)
            consumer.commit()
            consumed += len(messages)
            for tp, message in messages:
                write_event("sink_events.jsonl", event="answer_committed", partition=tp.partition, offset=message.offset, **message.value)

            for tp in {partition for partition, _ in messages}:
                latest_offset = max(message.offset for partition, message in messages if partition == tp)
                end_offset = consumer.end_offsets([tp])[tp]
                lag = max(0, end_offset - (latest_offset + 1))
                write_event(
                    "sink_events.jsonl",
                    event="batch_written",
                    consumer_group=SINK_GROUP_ID,
                    topic=tp.topic,
                    partition=tp.partition,
                    last_offset=latest_offset,
                    committed_next_offset=latest_offset + 1,
                    lag_after_commit=lag,
                    messages_in_batch=sum(1 for partition, _ in messages if partition == tp),
                    iceberg_rows_appended=len(to_append),
                    duplicates_skipped=skipped_duplicates,
                    consumed_total=consumed,
                )
                print(
                    f"SINK_BATCH consumed={consumed}/{EXPECTED_MESSAGES} "
                    f"added={len(to_append)} duplicates={skipped_duplicates} lag={lag}",
                    flush=True,
                )

        write_event(
            "sink_events.jsonl",
            event="sink_complete",
            consumed_messages=consumed,
            appended_rows=written,
            unique_iceberg_rows=len(known_ids),
        )
        print(
            f"SINK_COMPLETE consumed={consumed} appended={written} "
            f"unique_rows={len(known_ids)}",
            flush=True,
        )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
