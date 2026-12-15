import unittest
from datetime import date, timedelta
from pathlib import Path
import json
from classification import classify_grade, classify_work_format
from prepare_source import prepare
from validation import validate_message


class DecisionRulesTests(unittest.TestCase):
    def test_title_wins(self):
        self.assertEqual(classify_grade('Старший Android-разработчик', 'Нужен junior-разработчик'), 'senior')

    def test_grade_cases(self):
        for title, body, expected in [
            ('', 'Ищем ведущего мобильного разработчика', 'lead'),
            ('Android-разработчик', 'Опыт от трех лет', 'unknown'),
            ('', 'Компания — лидер рынка', 'unknown'),
            ('', 'Взаимодействие с ведущим разработчиком', 'unknown'),
            ('', 'Грейд: middle', 'middle'),
            ('Junior Android developer', '', 'junior'),
            ('Senior/Middle Android developer', '', 'unknown'),
        ]:
            with self.subTest(body=body, title=title):
                self.assertEqual(classify_grade(title, body), expected)

    def test_work_format_cases(self):
        for body, expected in [
            ('Гибридный график: работа в офисе и удалённо', 'гибрид'),
            ('Можно работать из дома', 'удалённо'),
            ('Удалённая работа не предусмотрена', 'не указано'),
            ('Удалённый формат невозможен', 'не указано'),
            ('Удалённая работа не предусмотрена. Работа в офисе.', 'офис'),
            ('Разработка гибридных приложений. Офис в 5 минутах от метро.', 'офис'),
            ('Разработка гибридных приложений', 'не указано'),
            ('Условия: удалённо', 'удалённо'),
            ('Формат работы: гибрид', 'гибрид'),
            ('Доступ к удалённым серверам', 'не указано'),
        ]:
            with self.subTest(body=body):
                self.assertEqual(classify_work_format(body), expected)

    def test_real_vacancy(self):
        source = Path(__file__).resolve().parents[1] / 'data/source_vacancies.jsonl'
        row = next(r for r in map(json.loads, source.read_text(encoding='utf-8').splitlines()) if r['vacancy_id'] == 107130952)
        self.assertEqual(classify_work_format(row['description']), 'офис')


class SourcePreparationTests(unittest.TestCase):
    def test_sorting_and_deduplication(self):
        latest = date(2024, 9, 10)
        def vacancy(i, d, description):
            return dict(source='hh', vacancy_id=str(i), published_at=d, name='Android developer', description=description, role='Программист, разработчик')
        rows = [vacancy(i, latest-timedelta(days=150-i), f'description {i}') for i in range(1,150)]
        rows += [vacancy(150, latest, 'same text'), vacancy(151, latest, 'same text')]
        wrong = vacancy(152, latest, 'wrong role'); wrong['role'] = None; rows.append(wrong)
        out, report = prepare(rows, 123, None)
        self.assertEqual(len(out), 150)
        self.assertEqual(out[0]['vacancy_id'], 151)
        self.assertNotIn(150, [r['vacancy_id'] for r in out])
        self.assertNotIn(152, [r['vacancy_id'] for r in out])
        self.assertEqual(report['duplicate_descriptions_removed'], 1)

    def test_prepared_source(self):
        source = Path(__file__).resolve().parents[1] / 'data/source_vacancies.jsonl'
        rows = list(map(json.loads, source.read_text(encoding='utf-8').splitlines()))
        self.assertEqual(len(rows), 150)
        self.assertEqual(len({r['vacancy_id'] for r in rows}), 150)
        self.assertEqual(len({r['description'] for r in rows}), 150)
        keys = [(r['published_at'], r['vacancy_id']) for r in rows]
        self.assertEqual(keys, sorted(keys, reverse=True))


class SchemaTests(unittest.TestCase):
    def test_valid_and_invalid_answer(self):
        row = dict(vacancy_id=1, grade='unknown', work_format='офис', model='regex-morph-v2', answered_at='2026-12-13T08:00:00Z')
        self.assertEqual(validate_message(row, 'answers'), row)
        for change in [dict(grade='expert'), dict(work_format='remote'), dict(vacancy_id=True), dict(answered_at='bad'), dict(extra=1)]:
            with self.assertRaises((ValueError, TypeError)):
                validate_message({**row, **change}, 'answers')


if __name__ == '__main__':
    unittest.main()
