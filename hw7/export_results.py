"""Export the actual Iceberg table and verify its schema and source coverage."""
from __future__ import annotations

import csv
import json
from collections import Counter
from pathlib import Path

from common import EXPECTED_MESSAGES, RESULTS, display_path, load_hw6_catalog, write_event
from validation import schema_for, validate_message

ROOT = Path(__file__).absolute().parent
SOURCE = ROOT / 'data/source_vacancies.jsonl'


def main():
    catalog, lake = load_hw6_catalog()
    table = catalog.load_table('hw7.answers')  # Do not silently create an empty table.
    arrow = table.scan().to_arrow()
    rows = sorted(arrow.to_pylist(), key=lambda row: row['vacancy_id'])
    source_list = [json.loads(line)['vacancy_id'] for line in SOURCE.read_text(encoding='utf-8').splitlines() if line.strip()]
    source_ids = set(source_list)
    answer_counts = Counter(row['vacancy_id'] for row in rows)
    answer_ids = set(answer_counts)
    schema = schema_for('answers')
    columns = schema['required']
    fields = table.schema().fields
    schema_ok = (list(arrow.column_names) == columns and [field.name for field in fields] == columns
                 and all(field.required and str(field.field_type) == ('long' if field.name == 'vacancy_id' else 'string') for field in fields))
    invalid = []
    for row in rows:
        try:
            validate_message(row, 'answers')
        except (ValueError, TypeError) as exc:
            invalid.append({'vacancy_id': row.get('vacancy_id'), 'error': str(exc)})
    integrity = {
        'source_count': len(source_list), 'iceberg_row_count': len(rows),
        'unique_vacancy_id_count': len(answer_ids),
        'duplicate_vacancy_ids': sorted(i for i, count in answer_counts.items() if count > 1),
        'missing_source_ids': sorted(source_ids - answer_ids), 'unexpected_ids': sorted(answer_ids - source_ids),
        'all_source_vacancies_present': len(source_list) == len(source_ids) == EXPECTED_MESSAGES and source_ids <= answer_ids,
        'no_duplicate_vacancies': len(rows) == len(answer_ids),
        'answers_columns_match_message_schema': schema_ok,
        'actual_iceberg_columns': list(arrow.column_names), 'invalid_answers': invalid,
        'iceberg_table': 'hw7.answers', 'iceberg_lake': display_path(lake),
        'snapshot_id': table.current_snapshot().snapshot_id if table.current_snapshot() else None,
    }
    integrity['passed'] = (integrity['all_source_vacancies_present'] and integrity['no_duplicate_vacancies']
                           and not integrity['unexpected_ids'] and schema_ok and not invalid and len(rows) == EXPECTED_MESSAGES)
    (RESULTS / 'integrity.json').write_text(json.dumps(integrity, ensure_ascii=False, indent=2)+'\n', encoding='utf-8')
    print(json.dumps(integrity, ensure_ascii=False, indent=2))
    if not integrity['passed']:
        raise SystemExit('Iceberg answer integrity check failed.')
    csv_path = RESULTS / 'answers.csv'
    with csv_path.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    write_event('export_events.jsonl', event='export_complete', csv_path=display_path(csv_path), iceberg_rows=len(rows), integrity_passed=True)


if __name__ == '__main__':
    main()
