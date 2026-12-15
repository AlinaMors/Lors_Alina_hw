"""Kafka consumer using the assignment-approved regex fallback backend."""
from __future__ import annotations

import json
import os
import time
import uuid

from kafka import KafkaConsumer, KafkaProducer

from common import (
    ANSWERS_TOPIC,
    EXPECTED_MESSAGES,
    GROUP_ID,
    KAFKA_BOOTSTRAP,
    VACANCIES_TOPIC,
    utc_now,
    write_event,
)

from classification import MODEL_NAME, DELAY_SECONDS, classify_grade, classify_work_format
from validation import validate_message

PAUSE_AFTER = int(os.getenv("PAUSE_AFTER", "0"))


def analyze(vacancy: dict) -> dict:
    return {
        "vacancy_id": int(vacancy["vacancy_id"]),
        "grade": classify_grade(vacancy.get("name", ""), vacancy.get("description", "")),
        "work_format": classify_work_format(vacancy.get("description", "")),
        "model": MODEL_NAME,
        "answered_at": utc_now(),
    }


def main():
    session_id = str(uuid.uuid4())
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=1,
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        client_id=f"hw7-decision-{session_id[:8]}",
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        acks="all",
        retries=5,
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
    )
    consumer.subscribe([VACANCIES_TOPIC])
    processed_in_session = 0
    write_event(
        "decision_events.jsonl",
        event="session_started",
        session_id=session_id,
        consumer_group=GROUP_ID,
        pause_after=PAUSE_AFTER,
        artificial_delay_seconds=DELAY_SECONDS,
        expected_messages=EXPECTED_MESSAGES,
    )
    print(f"Сервис модели запущен. group={GROUP_ID}, session={session_id}", flush=True)

    try:
        while True:
            batches = consumer.poll(timeout_ms=1000, max_records=1)
            if not batches:
                # The producer sends the full source batch before this service starts.
                if processed_in_session == 0:
                    continue
                continue

            for tp, messages in batches.items():
                for message in messages:
                    started = time.perf_counter()
                    time.sleep(DELAY_SECONDS)
                    validate_message(message.value, "vacancies")
                    answer = analyze(message.value)
                    validate_message(answer, "answers")
                    producer.send(
                        ANSWERS_TOPIC,
                        key=answer["vacancy_id"],
                        value=answer,
                    ).get(timeout=30)
                    # Commit only after Kafka acknowledged the answer. A retry after
                    # a crash is safe because the Iceberg sink deduplicates vacancy_id.
                    consumer.commit()
                    processed_in_session += 1
                    end_offset = consumer.end_offsets([tp])[tp]
                    lag = max(0, end_offset - (message.offset + 1))
                    elapsed = time.perf_counter() - started
                    event = {
                        "event": "processed",
                        "session_id": session_id,
                        "consumer_group": GROUP_ID,
                        "vacancy_id": answer["vacancy_id"],
                        "input_partition": message.partition,
                        "input_offset": message.offset,
                        "committed_next_offset": message.offset + 1,
                        "input_end_offset": end_offset,
                        "lag_after_commit": lag,
                        "elapsed_seconds": round(elapsed, 6),
                        "grade": answer["grade"],
                        "work_format": answer["work_format"],
                        "model": answer["model"],
                        "answered_at": answer["answered_at"],
                    }
                    write_event("decision_events.jsonl", **event)
                    print(
                        f"PROCESSED count={processed_in_session} offset={message.offset} "
                        f"vacancy_id={answer['vacancy_id']} lag={lag}",
                        flush=True,
                    )

                    if PAUSE_AFTER and processed_in_session == PAUSE_AFTER:
                        write_event(
                            "decision_events.jsonl",
                            event="failure_test_pause",
                            session_id=session_id,
                            after_messages=processed_in_session,
                            next_offset=message.offset + 1,
                        )
                        print(
                            f"FAILURE_TEST_PAUSE processed={processed_in_session}; "
                            "force-stop this service now",
                            flush=True,
                        )
                        while True:
                            time.sleep(1)

                    if message.offset + 1 >= end_offset and processed_in_session > 0:
                        write_event(
                            "decision_events.jsonl",
                            event="session_reached_current_end",
                            session_id=session_id,
                            end_offset=end_offset,
                        )
                        # The complete batch is already in Kafka. Exit after the last
                        # offset so Compose records the successful final run.
                        write_event(
                            "decision_events.jsonl",
                            event="run_complete",
                            session_id=session_id,
                            last_offset=message.offset,
                            total_input_end_offset=end_offset,
                        )
                        print(f"RUN_COMPLETE end_offset={end_offset}", flush=True)
                        return
    finally:
        consumer.close()
        producer.close(timeout=30)


if __name__ == "__main__":
    main()
