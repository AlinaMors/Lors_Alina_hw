"""Validate the actual payloads against the repository's two JSON schemas."""
import json
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def schema_for(topic):
    return json.loads((ROOT / 'schemas' / f'{topic}.schema.json').read_text(encoding='utf-8'))


def validate_message(row, topic):
    schema = schema_for(topic)
    if not isinstance(row, dict) or set(row) != set(schema['required']):
        raise ValueError(f'{topic}: invalid fields')
    for name, spec in schema['properties'].items():
        val = row[name]
        if spec['type'] == 'integer' and type(val) is not int:
            raise ValueError(f'{topic}: {name} must be integer')
        if spec['type'] == 'string' and not isinstance(val, str):
            raise ValueError(f'{topic}: {name} must be string')
        if 'enum' in spec and val not in spec['enum']:
            raise ValueError(f'{topic}: invalid {name}: {val}')
        if spec.get('format') == 'date-time':
            dt = datetime.fromisoformat(val.replace('Z', '+00:00'))
            if dt.tzinfo is None or 'T' not in val:
                raise ValueError(f'{topic}: timestamp must be ISO 8601 with timezone')
    if topic == 'answers' and not row['model'].strip():
        raise ValueError('Empty model name')
    return row
